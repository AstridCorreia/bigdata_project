# Source this file in the Onyxia terminal: source src/env.sh
# No secret in this file: the S3 credentials come from the aws "default" profile
# and the Polaris credentials from the file saved during the Polaris deployment (see README).
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
export POLARIS_URI="http://polaris:8181"
export POLARIS_CATALOG="$LAB_BUCKET_NAME"
export TRINO_HOST=trino
export TRINO_PORT=8080
export TRINO_USER="$KUBERNETES_NAMESPACE"

# S3: export the credentials of the default profile (refresh the profile first if they expired)
eval "$(aws configure export-credentials --profile default --format env)"

# Polaris principals (dev, analyst)
for f in /home/onyxia/work/polaris-credentials.env /home/onyxia/.polaris-credentials.env; do
  if [ -f "$f" ]; then set -a; . "$f"; set +a; break; fi
done

echo "namespace/bucket: $LAB_BUCKET_NAME"
echo "S3 key: ${AWS_ACCESS_KEY_ID:0:6}..."
echo "Polaris dev credential: $([ -n "$POLARIS_DEV_CREDENTIAL" ] && echo found || echo MISSING)"
