package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Config holds the operator configuration
type Config struct {
	DigestIntervalMinutes int
	LookbackMinutes       int
	LlamafileEndpoint     string
	MaxEventsPerDigest    int
	Namespace             string
}

// EventSummary represents a deduplicated event with its context
type EventSummary struct {
	Event     *corev1.Event
	Context   string
	FirstSeen time.Time
	Count     int32
}

// ChatMessage represents a message in the OpenAI chat format
type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// ChatCompletionRequest represents the request to llamafile
type ChatCompletionRequest struct {
	Model       string        `json:"model"`
	Messages    []ChatMessage `json:"messages"`
	Temperature float64       `json:"temperature"`
	MaxTokens   int           `json:"max_tokens"`
}

// ChatCompletionResponse represents the response from llamafile
type ChatCompletionResponse struct {
	Choices []struct {
		Message ChatMessage `json:"message"`
	} `json:"choices"`
}

func main() {
	log.Println("Starting Kubernetes Event Digest Operator")

	config := loadConfig()
	log.Printf("Configuration: Interval=%dm, Lookback=%dm, MaxEvents=%d, Namespace=%s",
		config.DigestIntervalMinutes, config.LookbackMinutes, config.MaxEventsPerDigest, config.Namespace)

	// Create Kubernetes client using in-cluster config
	k8sConfig, err := rest.InClusterConfig()
	if err != nil {
		log.Fatalf("Failed to create in-cluster config: %v", err)
	}

	clientset, err := kubernetes.NewForConfig(k8sConfig)
	if err != nil {
		log.Fatalf("Failed to create Kubernetes client: %v", err)
	}

	// Run digest cycles periodically
	ticker := time.NewTicker(time.Duration(config.DigestIntervalMinutes) * time.Minute)
	defer ticker.Stop()

	// Run first digest immediately
	runDigestCycle(clientset, config)

	// Then run on schedule
	for range ticker.C {
		runDigestCycle(clientset, config)
	}
}

func loadConfig() Config {
	return Config{
		DigestIntervalMinutes: getEnvInt("DIGEST_INTERVAL_MINUTES", 30),
		LookbackMinutes:       getEnvInt("LOOKBACK_MINUTES", 30),
		LlamafileEndpoint:     getEnv("LLAMAFILE_ENDPOINT", "http://localhost:8080/v1/chat/completions"),
		MaxEventsPerDigest:    getEnvInt("MAX_EVENTS_PER_DIGEST", 50),
		Namespace:             getEnv("NAMESPACE", ""),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func runDigestCycle(clientset *kubernetes.Clientset, config Config) {
	ctx := context.Background()
	startTime := time.Now()

	log.Printf("========================================")
	log.Printf("Starting digest cycle at %s", startTime.Format(time.RFC3339))

	// Collect events from the lookback window
	events, err := collectEvents(ctx, clientset, config)
	if err != nil {
		log.Printf("ERROR: Failed to collect events: %v", err)
		return
	}

	if len(events) == 0 {
		log.Printf("No Warning/Error events found in the last %d minutes", config.LookbackMinutes)
		log.Printf("========================================")
		return
	}

	log.Printf("Collected %d events", len(events))

	// Deduplicate and gather context
	summaries := deduplicateAndEnrich(ctx, clientset, events)
	log.Printf("Deduplicated to %d unique events", len(summaries))

	// Limit to max events
	if len(summaries) > config.MaxEventsPerDigest {
		summaries = summaries[:config.MaxEventsPerDigest]
		log.Printf("Limited to %d events for analysis", config.MaxEventsPerDigest)
	}

	// Build prompt and call LLM
	analysis, err := analyzeWithLLM(summaries, config)
	if err != nil {
		log.Printf("ERROR: Failed to analyze with LLM: %v", err)
		return
	}

	// Print the digest
	printDigest(startTime, config.LookbackMinutes, len(events), analysis)
}

func collectEvents(ctx context.Context, clientset *kubernetes.Clientset, config Config) ([]corev1.Event, error) {
	// Calculate time window
	now := time.Now()
	lookbackTime := now.Add(-time.Duration(config.LookbackMinutes) * time.Minute)

	// List events from all namespaces or specific namespace
	eventList, err := clientset.CoreV1().Events(config.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to list events: %w", err)
	}

	// Filter for Warning/Error events within time window
	var filtered []corev1.Event
	for _, event := range eventList.Items {
		// Check event type
		if event.Type != corev1.EventTypeWarning && event.Type != "Error" {
			continue
		}

		// Check if event is within lookback window
		eventTime := event.LastTimestamp.Time
		if eventTime.IsZero() {
			eventTime = event.EventTime.Time
		}
		if eventTime.Before(lookbackTime) {
			continue
		}

		filtered = append(filtered, event)
	}

	// Sort by timestamp (oldest first)
	sort.Slice(filtered, func(i, j int) bool {
		timeI := filtered[i].LastTimestamp.Time
		if timeI.IsZero() {
			timeI = filtered[i].EventTime.Time
		}
		timeJ := filtered[j].LastTimestamp.Time
		if timeJ.IsZero() {
			timeJ = filtered[j].EventTime.Time
		}
		return timeI.Before(timeJ)
	})

	return filtered, nil
}

func deduplicateAndEnrich(ctx context.Context, clientset *kubernetes.Clientset, events []corev1.Event) []EventSummary {
	// Use a map to deduplicate: key = namespace/name/kind/reason/message
	seen := make(map[string]*EventSummary)

	for i := range events {
		event := &events[i]
		key := fmt.Sprintf("%s/%s/%s/%s/%s",
			event.InvolvedObject.Namespace,
			event.InvolvedObject.Name,
			event.InvolvedObject.Kind,
			event.Reason,
			event.Message)

		eventTime := event.LastTimestamp.Time
		if eventTime.IsZero() {
			eventTime = event.EventTime.Time
		}

		if existing, exists := seen[key]; exists {
			// Update count and keep earliest timestamp
			existing.Count += event.Count
			if eventTime.Before(existing.FirstSeen) {
				existing.FirstSeen = eventTime
			}
		} else {
			// New unique event - gather context
			context := gatherContext(ctx, clientset, event)
			seen[key] = &EventSummary{
				Event:     event,
				Context:   context,
				FirstSeen: eventTime,
				Count:     event.Count,
			}
		}
	}

	// Convert map to slice and sort by first seen time
	summaries := make([]EventSummary, 0, len(seen))
	for _, summary := range seen {
		summaries = append(summaries, *summary)
	}

	sort.Slice(summaries, func(i, j int) bool {
		return summaries[i].FirstSeen.Before(summaries[j].FirstSeen)
	})

	return summaries
}

func gatherContext(ctx context.Context, clientset *kubernetes.Clientset, event *corev1.Event) string {
	obj := event.InvolvedObject
	var contextInfo bytes.Buffer

	// Get resource-specific context
	switch obj.Kind {
	case "Pod":
		pod, err := clientset.CoreV1().Pods(obj.Namespace).Get(ctx, obj.Name, metav1.GetOptions{})
		if err != nil {
			contextInfo.WriteString(fmt.Sprintf("(Failed to get pod details: %v)", err))
			return contextInfo.String()
		}

		contextInfo.WriteString(fmt.Sprintf("Pod Status: %s, ", pod.Status.Phase))
		contextInfo.WriteString(fmt.Sprintf("Restarts: %d, ", getTotalRestarts(pod)))

		// Check if pod has an owner
		if len(pod.OwnerReferences) > 0 {
			owner := pod.OwnerReferences[0]
			contextInfo.WriteString(fmt.Sprintf("Owner: %s/%s, ", owner.Kind, owner.Name))
		}

		// Get container statuses
		if len(pod.Status.ContainerStatuses) > 0 {
			contextInfo.WriteString("Containers: ")
			for _, cs := range pod.Status.ContainerStatuses {
				contextInfo.WriteString(fmt.Sprintf("%s(ready=%t) ", cs.Name, cs.Ready))
			}
		}

	case "Node":
		node, err := clientset.CoreV1().Nodes().Get(ctx, obj.Name, metav1.GetOptions{})
		if err != nil {
			contextInfo.WriteString(fmt.Sprintf("(Failed to get node details: %v)", err))
			return contextInfo.String()
		}

		for _, condition := range node.Status.Conditions {
			if condition.Status != corev1.ConditionTrue && condition.Type != corev1.NodeReady {
				contextInfo.WriteString(fmt.Sprintf("%s=%s, ", condition.Type, condition.Status))
			}
		}

	case "PersistentVolumeClaim":
		pvc, err := clientset.CoreV1().PersistentVolumeClaims(obj.Namespace).Get(ctx, obj.Name, metav1.GetOptions{})
		if err != nil {
			contextInfo.WriteString(fmt.Sprintf("(Failed to get PVC details: %v)", err))
			return contextInfo.String()
		}
		contextInfo.WriteString(fmt.Sprintf("PVC Status: %s", pvc.Status.Phase))
	}

	return contextInfo.String()
}

func getTotalRestarts(pod *corev1.Pod) int32 {
	var restarts int32
	for _, cs := range pod.Status.ContainerStatuses {
		restarts += cs.RestartCount
	}
	return restarts
}

func analyzeWithLLM(summaries []EventSummary, config Config) (string, error) {
	// Build the prompt
	systemMessage := `You are a Kubernetes diagnostic assistant. Analyze the following cluster events and provide a concise report for developers who may not be deeply familiar with Kubernetes. Identify patterns, correlate related issues, explain likely root causes in plain English, and suggest what areas to investigate.`

	var userMessage bytes.Buffer
	userMessage.WriteString(fmt.Sprintf("Analysis of Kubernetes events from the last %d minutes:\n\n", config.LookbackMinutes))

	for i, summary := range summaries {
		event := summary.Event
		userMessage.WriteString(fmt.Sprintf("%d. [%s] %s/%s (%s)\n",
			i+1,
			event.Type,
			event.InvolvedObject.Kind,
			event.InvolvedObject.Name,
			event.InvolvedObject.Namespace))
		userMessage.WriteString(fmt.Sprintf("   Reason: %s\n", event.Reason))
		userMessage.WriteString(fmt.Sprintf("   Message: %s\n", event.Message))
		if summary.Count > 1 {
			userMessage.WriteString(fmt.Sprintf("   Occurred: %d times\n", summary.Count))
		}
		if summary.Context != "" {
			userMessage.WriteString(fmt.Sprintf("   Context: %s\n", summary.Context))
		}
		userMessage.WriteString("\n")
	}

	userMessage.WriteString("Please provide:\n")
	userMessage.WriteString("1. A summary of the main issues\n")
	userMessage.WriteString("2. Any patterns or correlations you notice\n")
	userMessage.WriteString("3. Likely root causes in plain English\n")
	userMessage.WriteString("4. Recommended areas to investigate\n")

	// Build request
	request := ChatCompletionRequest{
		Model: "local-model",
		Messages: []ChatMessage{
			{Role: "system", Content: systemMessage},
			{Role: "user", Content: userMessage.String()},
		},
		Temperature: 0.7,
		MaxTokens:   1000,
	}

	requestBody, err := json.Marshal(request)
	if err != nil {
		return "", fmt.Errorf("failed to marshal request: %w", err)
	}

	// Make HTTP request to llamafile
	resp, err := http.Post(config.LlamafileEndpoint, "application/json", bytes.NewBuffer(requestBody))
	if err != nil {
		return "", fmt.Errorf("failed to call llamafile: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("llamafile returned status %d", resp.StatusCode)
	}

	// Parse response
	var chatResp ChatCompletionResponse
	if err := json.NewDecoder(resp.Body).Decode(&chatResp); err != nil {
		return "", fmt.Errorf("failed to decode response: %w", err)
	}

	if len(chatResp.Choices) == 0 {
		return "", fmt.Errorf("no choices in response")
	}

	return chatResp.Choices[0].Message.Content, nil
}

func printDigest(startTime time.Time, lookbackMinutes int, eventCount int, analysis string) {
	fmt.Println()
	fmt.Println("========================================")
	fmt.Println("Kubernetes Event Digest")
	fmt.Printf("Time: %s\n", startTime.Format(time.RFC3339))
	fmt.Printf("Period: Last %d minutes\n", lookbackMinutes)
	fmt.Printf("Events Analyzed: %d\n", eventCount)
	fmt.Println("========================================")
	fmt.Println()
	fmt.Println(analysis)
	fmt.Println()
	fmt.Println("========================================")
	fmt.Println()
}
