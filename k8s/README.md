# Deploiement Kubernetes (k3s / minikube)

Couvre la couche **serving** (Redis, API de scoring, agent, chatbot).
Kafka, Spark et MinIO se deploient normalement avec leurs operateurs / charts Helm
(Strimzi, Spark Operator, MinIO Operator) : non inclus ici, voir "Limites" du README racine.

```bash
# minikube : construire les images dans le daemon du cluster
eval $(minikube docker-env)
docker build -t fraud-api:latest     -f api/Dockerfile .
docker build -t fraud-agent:latest   -f agent/Dockerfile .
docker build -t fraud-chatbot:latest chatbot/

kubectl apply -f k8s/00-namespace.yaml
kubectl -n fraud create secret generic fraud-secrets \
  --from-literal=minio-user=minioadmin --from-literal=minio-password=change-me
kubectl apply -f k8s/
kubectl -n fraud get pods
minikube service -n fraud chatbot --url
```
