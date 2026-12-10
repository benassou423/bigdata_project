#!/usr/bin/env bash
# Runs the whole pipeline on Onyxia, step by step, and keeps one log per step in evidence/logs/:
#   ingest -> 01_ingest.log   Kubernetes Job downloads the SNCF CSV files into s3://<bucket>/project/bronze
#   silver -> 02_silver.log   Spark Job: typed, validated Parquet tables (+ quarantine and DQ summary)
#   gold   -> 03_gold.log     Spark Job (Spark SQL): analytical tables
#   verify -> 04_verify.log   DuckDB recomputes the results from the raw CSV and compares them with gold
#   bench  -> 05_bench.log    benchmarks (formats, engines, schema inference, small files); NOT part of the default steps
#                             (the engine benchmark works in s3://<bucket>/bench, never in project/)
#   facts  -> 07_facts.log    DuckDB recomputes the report figures that no other log shows; NOT part of the default steps
#   sensitivity -> 08_sensitivity.log  DuckDB: route ranking at 500 / 1,000 / 3,000 trains, checked against gold; NOT part of the default steps
#   iceberg -> 09_iceberg.log  Spark Job: the 4 gold tables as Iceberg tables (course modules 8-10), then DuckDB reads one of them;
#                             NOT part of the default steps (needs the Iceberg jar from Maven Central)
#   scale  -> 10_scale.log    scale test x1, x10 and x100: the REAL silver and gold Jobs on a scaled copy of bronze (s3://<bucket>/scale_xN/,
#                             arrival station suffixed ' #k' per copy so that silver keeps every row), timed, peak memory and OOMKilled,
#                             DuckDB checks of the gold tables (exactly N times the project totals), a timed recomputation of the yearly table and the
#                             full verification (run_verify.sh, timed, peak memory) from the raw file; a summary table, then bronze, silver and quarantine of the copies are deleted (gold kept). Exits 1 if a
#                             Job fails (e.g. OOM at x100) after printing the earlier results. Needs silver and gold of the current commit first.
#                             NOT part of the default steps (uploads about 3, 30 then 296 MB, runs 6 Spark Jobs, about 20 to 35 minutes)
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
LOG_DIR="${LOG_DIR:-evidence/logs}"
mkdir -p "$LOG_DIR"

step_ingest() {
  check_pushed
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
step_sensitivity() { src/verify/run_sensitivity.sh; }
step_iceberg() {
  # the Iceberg runtime jar (Spark 4.1, Scala 2.13) is given to this step only, as in lab 8
  SPARK_PACKAGES=org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 spark_step iceberg src/spark/iceberg_gold.py
  src/verify/run_iceberg_check.sh
}
step_scale() { src/scale/run_scale.sh; }
step_bench() {
  src/bench/bench_formats.sh
  src/bench/bench_engines.sh
  spark_step bench-schema src/bench/bench_schema.py
  src/bench/bench_small_files.sh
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
    sensitivity) run_step 08 sensitivity ;;
    iceberg) run_step 09 iceberg ;;
    scale)  run_step 10 scale ;;
    *) echo "unknown step: $s (choose among ingest snapshot silver gold verify bench facts sensitivity iceberg scale)"; exit 2 ;;
  esac
done
