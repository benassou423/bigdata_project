#!/usr/bin/env bash
# Runs the whole pipeline on Onyxia, step by step, and keeps one log per step in evidence/logs/:
#   ingest -> 01_ingest.log   Kubernetes Job downloads the SNCF CSV files into s3://<bucket>/project/bronze
#   silver -> 02_silver.log   Spark Job: typed, validated Parquet tables (+ quarantine and DQ summary)
#   gold   -> 03_gold.log     Spark Job (Spark SQL): analytical tables
#   verify -> 04_verify.log   DuckDB recomputes the results from the raw CSV and compares them with gold
#   bench  -> 05_bench.log    benchmarks (formats, engines, schema inference); NOT part of the default steps
#   facts  -> 07_facts.log    DuckDB recomputes the report figures that no other log shows; NOT part of the default steps
#   snapshot -> 01_snapshot.log  uploads the raw files committed in data/snapshot/ to bronze instead of downloading them
#                             (use it instead of ingest when the live SNCF export has changed); NOT part of the default steps
# Usage: ./src/run_pipeline.sh [step ...]      e.g. ./src/run_pipeline.sh silver gold   (default: ingest silver gold verify)
# Every step overwrites its outputs, so the script can be run again at any time.
# Needs AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN exported in the shell (temporary credentials).
# The Spark steps run as Kubernetes Jobs (the vscode pod is too small for Spark) on the commit you pushed to GitHub.
# SPARK_MODE=local runs spark-submit in the current shell instead (DRIVER_MEMORY=512m by default).
set -euo pipefail

cd "$(dirname "$0")/.."
source src/jobs.sh   # also sets BUCKET (single source of truth) and exports S3_BUCKET, S3_PREFIX, AWS_S3_ENDPOINT
LOG_DIR=evidence/logs
mkdir -p "$LOG_DIR"

step_ingest() {
  apply_config
  kubectl delete job ingest-bronze --ignore-not-found
  kubectl apply -f k8s/job-ingest-bronze.yaml
  run_job ingest-bronze 300
}

step_snapshot() { src/ingest_snapshot.sh; }
step_silver() { spark_step silver src/spark/silver.py; }
step_gold()   { spark_step gold src/spark/gold.py; }
step_verify() { src/verify/run_verify.sh; }
step_facts()  { src/verify/run_facts.sh; }
step_bench() {
  src/bench/bench_formats.sh
  src/bench/bench_engines.sh
  spark_step bench-schema src/bench/bench_schema.py
}

run_step() {  # run_step NN name
  local log="$LOG_DIR/$1_$2.log"
  {
    echo "=== step $1 $2 | $(date -u '+%Y-%m-%d %H:%M:%S UTC') | bucket: $BUCKET | commit: $(git rev-parse --short HEAD)"
    "step_$2"
    echo "=== step $1 $2 finished | $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
  } 2>&1 | tee "$log"
}

STEPS=("$@")
[ ${#STEPS[@]} -eq 0 ] && STEPS=(ingest silver gold verify)
for s in "${STEPS[@]}"; do
  case "$s" in
    ingest) run_step 01 ingest ;;
    snapshot) run_step 01 snapshot ;;
    silver) run_step 02 silver ;;
    gold)   run_step 03 gold ;;
    verify) run_step 04 verify ;;
    bench)  run_step 05 bench ;;
    facts)  run_step 07 facts ;;
    *) echo "unknown step: $s (choose among ingest snapshot silver gold verify bench facts)"; exit 2 ;;
  esac
done
