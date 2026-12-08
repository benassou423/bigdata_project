#!/usr/bin/env bash
# Runs the whole pipeline on Onyxia, step by step, and keeps one log per step in evidence/logs/:
#   ingest -> 01_ingest.log   Kubernetes Job downloads the SNCF CSV files into s3://<bucket>/project/bronze
#   silver -> 02_silver.log   Spark: typed, validated Parquet tables (+ quarantine and DQ summary)
#   gold   -> 03_gold.log     Spark SQL: analytical tables
#   verify -> 04_verify.log   DuckDB recomputes the results from the raw CSV and compares them with gold
# Usage: ./src/run_pipeline.sh [step ...]      e.g. ./src/run_pipeline.sh silver gold   (default: all steps)
# Every step overwrites its outputs, so the script can be run again at any time.
# Needs AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN exported in the shell (temporary credentials).
set -euo pipefail

cd "$(dirname "$0")/.."
LOG_DIR=evidence/logs
mkdir -p "$LOG_DIR"

spark_submit() {
  # The vscode pod is limited to 2000Mi and code-server itself uses about 1 GB, so a 1g driver heap gets the
  # process killed (measured on 2026-12-08). 512m is enough for 3 MB of data; override with DRIVER_MEMORY=...
  spark-submit --driver-memory "${DRIVER_MEMORY:-512m}" --master local[2] \
    --conf spark.sql.session.timeZone=UTC --conf spark.ui.showConsoleProgress=false "$@"
}

step_ingest() {
  # The Secret is rebuilt at every run because the S3 credentials are temporary. kubectl does not print its content.
  kubectl create secret generic project-s3 \
    --from-literal=AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:?not set}" \
    --from-literal=AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:?not set}" \
    --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl delete job ingest-bronze --ignore-not-found
  kubectl apply -f k8s/configmap-project.yaml -f k8s/job-ingest-bronze.yaml
  if ! kubectl wait --for=condition=complete job/ingest-bronze --timeout=300s; then
    kubectl logs job/ingest-bronze || true
    echo "ingest job did not complete"; return 1
  fi
  kubectl logs job/ingest-bronze
}
step_silver() { spark_submit src/spark/silver.py; }
step_gold()   { spark_submit src/spark/gold.py; }
step_verify() { src/verify/run_verify.sh; }

run_step() {  # run_step NN name
  local log="$LOG_DIR/$1_$2.log"
  {
    echo "=== step $1 $2 | $(date -u '+%Y-%m-%d %H:%M:%S UTC') | namespace: ${KUBERNETES_NAMESPACE:-unknown}"
    "step_$2"
    echo "=== step $1 $2 finished | $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
  } 2>&1 | tee "$log"
}

STEPS=("$@")
[ ${#STEPS[@]} -eq 0 ] && STEPS=(ingest silver gold verify)
for s in "${STEPS[@]}"; do
  case "$s" in
    ingest) run_step 01 ingest ;;
    silver) run_step 02 silver ;;
    gold)   run_step 03 gold ;;
    verify) run_step 04 verify ;;
    *) echo "unknown step: $s (choose among ingest silver gold verify)"; exit 2 ;;
  esac
done
