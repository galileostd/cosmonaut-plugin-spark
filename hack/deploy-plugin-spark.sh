#!/bin/bash
set -e

echo "🚀 Deploying Spark plugin..."
# 1. Build
echo "📦 Building image..."
docker buildx build --platform linux/amd64 -t cosmonaut-plugin-spark:dev .

# 2. Load no Minikube
echo "📤 Loading image into Minikube..."
minikube ssh --profile=cosmonaut-dev -- docker rmi -f docker.io/library/cosmonaut-plugin-spark:dev 2>/dev/null || true
minikube image load cosmonaut-plugin-spark:dev --profile=cosmonaut-dev

# 3. Restart
echo "🔄 Restarting deployment..."
kubectl rollout restart deployment/cosmonaut-plugin-spark -n cosmonaut
kubectl rollout status deployment/cosmonaut-plugin-spark -n cosmonaut

# 4. Test
echo "✅ Done. Testing API..."
sleep 3
curl -s http://localhost:8080/api/v1/jobs | jq '.jobs[] | {job_id, job_name, state}' | head -20