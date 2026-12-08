#!/usr/bin/env bash
# Engine benchmark: Spark pipeline (silver + gold) against a DuckDB-only script that computes the yearly table
# from the raw CSV. Each command runs 3 times, the median is printed. A failed run fails the whole benchmark.
# Two Spark times are reported:
#   spark-submit : wall time of spark-submit alone inside the Job (JVM start included), printed by the Job
#   job total    : wall time seen from here: Job creation, scheduling, git clone, spark-submit and log download
# DuckDB runs here, in the vscode pod, so its time has no such overhead.
# The comparison is not like for like: Spark writes silver, quarantine and 4 gold tables, DuckDB writes one table.
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/jobs.sh
RUNS=3
LOG="$(mktemp)"
trap 'rm -f "$LOG"' EXIT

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
duckdb_job() { { duckdb_secret_sql; sed "s#__BASE__#${BASE}#" src/bench/duckdb_pipeline.sql; } | duckdb -init /dev/null -bail; }

echo "$(date -u +%FT%TZ) bucket=$BUCKET"
total_times=(); submit_times=(); duck_times=()
for i in $(seq "$RUNS"); do
  t=$(timeit spark_job); total_times+=("$t")
  # sum of the two SPARK_SUBMIT_SECONDS lines (silver, gold) of this run
  s=$(awk -F= '/^SPARK_SUBMIT_SECONDS=/ {sum += $2} END {printf "%.2f", sum}' "$LOG"); submit_times+=("$s")
  echo "run $i spark  silver+gold: spark-submit ${s}s, job total ${t}s"
  t=$(timeit duckdb_job); duck_times+=("$t"); echo "run $i duckdb yearly table: ${t}s"
done
echo "median spark  spark-submit (silver + gold, 9 outputs): $(printf '%s\n' "${submit_times[@]}" | median)s"
echo "median spark  job total (silver + gold)              : $(printf '%s\n' "${total_times[@]}" | median)s"
echo "median duckdb (yearly table only)                    : $(printf '%s\n' "${duck_times[@]}" | median)s"
