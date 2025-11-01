# Exegete - Kubernetes Event Digest Operator

# Show available recipes
default:
    @just --list

# Build the operator container image
build:
    docker build -t exegete:latest .

# Build the llamafile container image
build-llamafile:
    docker build -f Dockerfile.llamafile -t exegete-llamafile:latest .

# Build both container images
build-all: build build-llamafile

# Load images into k3d
load-k3d:
    k3d image import exegete:latest
    k3d image import exegete-llamafile:latest

# Deploy to Kubernetes
deploy:
    kubectl apply -f manifests/rbac.yaml
    kubectl apply -f manifests/deployment.yaml

# Remove from Kubernetes
undeploy:
    kubectl delete -f manifests/deployment.yaml --ignore-not-found=true
    kubectl delete -f manifests/rbac.yaml --ignore-not-found=true

# Restart the deployment
restart:
    kubectl rollout restart deployment/exegete

# Follow operator logs
logs:
    kubectl logs -f deployment/exegete -c operator

# Follow llamafile logs
logs-llm:
    kubectl logs -f deployment/exegete -c llamafile

# Show deployment status
status:
    kubectl get pods -l app=exegete
    kubectl describe deployment exegete

# Create a test event (invalid pod)
test-event:
    kubectl run test-failure-$(date +%s) --image=invalid/image:nonexistent || true

# Clean up local build artifacts
clean:
    rm -f exegete
    go clean

# Build, load to k3d, deploy, and restart
dev: build-all load-k3d deploy restart
