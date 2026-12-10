#!/usr/bin/env bash
# Engine benchmark: Spark pipeline (silver + gold) against DuckDB. Each command runs 3 times, the median is printed.
# A failed run fails the whole benchmark.
# Everything is written under s3://<bucket>/bench/, never under project/ (the deliverable): bronze is copied there
# first (aws s3 sync, server side), and the Spark Jobs run with S3_PREFIX=bench (apply_config puts it in the ConfigMap,
# common.py reads it), so silver and gold of the run land in bench/. The ConfigMap is set back to project at the end.
# Two Spark times are reported:
#   spark-submit : wall time of spark-submit alone inside the Job (JVM start included), printed by the Job
#   job total    : wall time seen from here: Job creation, scheduling, git clone, spark-submit and log download
# DuckDB runs here, in the vscode pod, so its time has no such overhead. Two DuckDB measurements:
#   yearly table only : one query on the raw CSV, writes one Parquet table (does less than Spark: NOT like for like)
#   full verification : run_verify.sh = sha256 of the two bronze files + recomputation of all 4 gold tables, the station
#                       matching and the row counts from the raw CSV, compared with the Spark output of this run
#                       (the closest comparison with Spark silver+gold: all checks, no output written, plus the manifest check)
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/jobs.sh
RUNS=3
LOG="$(mktemp)"
SOURCE_BASE="$BASE"                      # s3://<bucket>/project: read only here
export S3_PREFIX=bench                   # the Jobs started below (spark_step) write to s3://<bucket>/bench
BENCH_BASE="s3://$BUCKET/bench"
trap 'rm -f "$LOG"; S3_PREFIX=project apply_config >/dev/null 2>&1 || true' EXIT

echo "$(date -u +%FT%TZ) bucket=$BUCKET, copy $SOURCE_BASE/bronze -> $BENCH_BASE/bronze"
aws --endpoint-url "https://$AWS_S3_ENDPOINT" s3 sync "$SOURCE_BASE/bronze" "$BENCH_BASE/bronze" --delete --only-show-errors

# timeit CMD... -> prints the wall time in seconds; the output of the command goes to $LOG, shown if it fails
timeit() {
  local start end
  start=$(date +%s.%N)
  if ! "$@" > "$LOG" 2>&1; then cat "$LOG" >&2; echo "FAILED: $*" >&2; return 1; fi
  end=$(date +%s.%N)
  awk -v s="$start" -v e="$end" 'BEGIN {printf "%.2f\n", e - s}'
}
median() { sort -n | awk '{v[NR]=$1} END {print v[int((NR+1)/2)]}'; }

spark_job() { spark_step silver src/spark/silver.py && spark_step gold src/spark/gold.py; }
duckdb_job() { { duckdb_secret_sql; sed "s#__BASE__#${BENCH_BASE}#" src/bench/duckdb_pipeline.sql; } | duckdb -init /dev/null -bail; }
verify_job() { PROJECT_BASE_S3="$BENCH_BASE" src/verify/run_verify.sh; }  # fails if a check fails

total_times=(); submit_times=(); duck_times=(); verify_times=()
for i in $(seq "$RUNS"); do
  t=$(timeit spark_job); total_times+=("$t")
  # sum of the two SPARK_SUBMIT_SECONDS lines (silver, gold) of this run
  s=$(awk -F= '/^SPARK_SUBMIT_SECONDS=/ {sum += $2} END {printf "%.2f", sum}' "$LOG"); submit_times+=("$s")
  echo "run $i spark  silver+gold: spark-submit ${s}s, job total ${t}s"
  t=$(timeit duckdb_job); duck_times+=("$t"); echo "run $i duckdb yearly table only: ${t}s"
  t=$(timeit verify_job); verify_times+=("$t"); echo "run $i duckdb full verification (4 gold tables + checks): ${t}s"
done
echo "median spark  spark-submit (silver + gold, 9 outputs): $(printf '%s\n' "${submit_times[@]}" | median)s"
echo "median spark  job total (silver + gold)              : $(printf '%s\n' "${total_times[@]}" | median)s"
echo "median duckdb (yearly table only, NOT like for like)   : $(printf '%s\n' "${duck_times[@]}" | median)s"
echo "median duckdb (full verification, all checks, no output written): $(printf '%s\n' "${verify_times[@]}" | median)s"
