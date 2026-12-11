#!/usr/bin/env bash
# Ingestion: run the Kubernetes Job that downloads the raw dataset from its source
# and uploads it to s3://<bucket>/football/raw/
set -eo pipefail
source "$(dirname "$0")/env.sh"

kubectl create configmap s3-config \
  --from-literal=AWS_ENDPOINT_URL="https://$AWS_S3_ENDPOINT" \
  --from-literal=AWS_DEFAULT_REGION="$(aws configure get region)" \
  --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME" \
  --dry-run=client -o yaml | kubectl apply -f -

S3_ENV=$(mktemp)
aws configure export-credentials --profile default --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > "$S3_ENV"
kubectl create secret generic s3-credentials --from-env-file="$S3_ENV" \
  --dry-run=client -o yaml | kubectl apply -f -
rm -f "$S3_ENV"

# the memory quota of the namespace is full while Trino runs: stop it during the Job
kubectl scale deployment/trino-coordinator --replicas=0
kubectl delete job ingest-raw --ignore-not-found
kubectl apply -f "$(dirname "$0")/../k8s/job-ingest-raw.yaml"
kubectl wait --for=condition=complete job/ingest-raw --timeout=300s
kubectl logs job/ingest-raw -c upload
kubectl scale deployment/trino-coordinator --replicas=1
kubectl rollout status deployment/trino-coordinator --timeout=300s
