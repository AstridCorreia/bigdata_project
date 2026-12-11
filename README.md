# Home advantage in international football

## Authors
CORREIA Astrid, ENGLENDER Lorenzo

## Prerequisites
- Onyxia service `vscode-pyspark` (Spark 4.1.1, Python 3.13), limits 2000m CPU / 2000Mi memory, namespace quota 4Gi
- Polaris and Trino deployed in the namespace with the Helm charts of `k8s/polaris` and `k8s/trino` (course modules 9 and 10), Trino catalog `lakehouse`
- `kubectl`, `helm`, `aws` CLI (profile `default`), `uv`

## Dataset
- Name: International football results from 1872 to 2026 (Mart Jürisoo)
- URL: https://github.com/martj42/international_results (pinned commit `ca84241`)
- License: CC0 1.0 (public domain)
- Download date: 2026-12-09
- Size: 3.81 MB (`results.csv` 50,093 matches, `shootouts.csv` 734 shootouts, `former_names.csv` 36 renamed countries)

## Problem statement
Do national teams still get more points at home than away, and has this home advantage decreased since the 1950s?
Each team is compared with itself at home and away (3 points for a win, 1 for a draw), by decade and by type of competition.

## S3 paths (bucket `user-a-correia-ece` = Onyxia namespace)
- Raw: `s3://user-a-correia-ece/football/raw/`
- Silver (Iceberg, Polaris namespace `football_silver`): `s3://user-a-correia-ece/warehouse/football_silver/{matches,team_matches,shootouts}/`
- Gold (Iceberg, Polaris namespace `football_gold`): `s3://user-a-correia-ece/warehouse/football_gold/` (3 tables)

## Reproduction
Run everything from the repository root in the `vscode-pyspark` terminal. Every step can be run again (the Job is recreated, the tables are replaced).
```bash
git clone https://github.com/AstridCorreia/bigdata_project.git && cd bigdata_project && uv sync
# 0. Onyxia S3 credentials are temporary: paste the script of "My account > Storage" first, then
source src/env.sh   # bucket, Polaris and Trino variables (Polaris credentials from ~/work/polaris-credentials.env)
# Restart method: give the new keys to Polaris and Trino (needed after each credential refresh)
kubectl create secret generic polaris-s3 --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN" \
  --dry-run=client -o yaml | kubectl apply -f -
for d in polaris trino-coordinator; do kubectl scale deployment/$d --replicas=0; kubectl scale deployment/$d --replicas=1; kubectl rollout status deployment/$d; done
# 1. Ingestion (Kubernetes Job): source -> s3://<bucket>/football/raw/
kubectl create configmap s3-config --from-literal=AWS_ENDPOINT_URL="https://$AWS_S3_ENDPOINT" \
  --from-literal=AWS_DEFAULT_REGION="$(aws configure get region)" --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME" --dry-run=client -o yaml | kubectl apply -f -
aws configure export-credentials --profile default --format env-no-export | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > s3.env
kubectl create secret generic s3-credentials --from-env-file=s3.env --dry-run=client -o yaml | kubectl apply -f - && rm s3.env
kubectl scale deployment/trino-coordinator --replicas=0   # the memory quota is full with Trino running
kubectl delete job ingest-raw --ignore-not-found && kubectl apply -f k8s/job-ingest-raw.yaml
kubectl wait --for=condition=complete job/ingest-raw --timeout=180s && kubectl logs job/ingest-raw -c upload
kubectl scale deployment/trino-coordinator --replicas=1 && kubectl rollout status deployment/trino-coordinator
# 2. Silver with Spark (system Python, not the uv venv: deactivate it if active), about 2 min
python3 src/spark/silver.py
# 3. Gold with Trino, 4. independent verification with DuckDB, 5. measurements
uv run python src/trino/run_gold.py
uv run python src/verify/verify_gold.py    # must print VERIFICATION PASSED
uv run python src/bench/benchmark.py
```
If Spark is killed (`Answer from Java side is empty`), the pod ran out of memory: close the VS Code extensions (`pkill -f type=extensionHost`) and run again. Execution traces are in `evidence/`.

## Results
- Home advantage is still there and stable: +0.71 to +0.78 point per match at home vs away since the 1960s (0.775 in the 2000s, 0.721 in the 2020s). The 95% intervals (±0.06) overlap, so we can't say it really decreased.
- It is the largest for host countries in major tournaments (+1.11) and the smallest in the Nations League (+0.43).
- Shooting first in a penalty shootout wins 52.6% of the time (268 known cases), not different from 50%.
- Checked independently with DuckDB on the raw CSV: same values for the 16 decades (`evidence/05_verification.png`).
