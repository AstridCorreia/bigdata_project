#!/usr/bin/env bash
# Restart method: give the new Onyxia S3 keys to Polaris and Trino.
# Run it after pasting the script of "My account > Storage" (the keys are temporary).
set -eo pipefail
source "$(dirname "$0")/env.sh"

kubectl create secret generic polaris-s3 \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN" \
  --dry-run=client -o yaml | kubectl apply -f -

# scale to 0 then 1: the namespace quota is too small for a rolling restart
for d in polaris trino-coordinator; do
  kubectl scale deployment/$d --replicas=0
  kubectl scale deployment/$d --replicas=1
  kubectl rollout status deployment/$d --timeout=300s
done
