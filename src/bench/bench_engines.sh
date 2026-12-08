#!/usr/bin/env bash
# Engine benchmark: wall time of the Spark pipeline (silver + gold) against a DuckDB-only script that computes the
# yearly table from the raw CSV. Each command runs 3 times, the median is printed.
# The comparison is not like for like: Spark writes silver, quarantine and 4 gold tables, DuckDB writes one table.
set -euo pipefail

cd "$(dirname "$0")/../.."
BUCKET="${S3_BUCKET:-${KUBERNETES_NAMESPACE:?KUBERNETES_NAMESPACE is not set}}"
BASE="s3://${BUCKET}/${S3_PREFIX:-project}"
RUNS=3

# timeit CMD... -> prints the wall time in seconds (output of the command is hidden)
timeit() {
  local start end
  start=$(date +%s.%N)
  "$@" > /dev/null 2>&1
  end=$(date +%s.%N)
  awk -v s="$start" -v e="$end" 'BEGIN {printf "%.2f\n", e - s}'
}
median() { sort -n | awk '{v[NR]=$1} END {print v[int((NR+1)/2)]}'; }

spark_job() {
  spark-submit --driver-memory 512m --master local[2] --conf spark.sql.session.timeZone=UTC src/spark/silver.py \
    && spark-submit --driver-memory 512m --master local[2] --conf spark.sql.session.timeZone=UTC src/spark/gold.py
}
duckdb_job() { sed "s#__BASE__#${BASE}#" src/bench/duckdb_pipeline.sql | duckdb; }

echo "$(date -u +%FT%TZ) namespace=${KUBERNETES_NAMESPACE:-$BUCKET}"
spark_times=(); duck_times=()
for i in $(seq "$RUNS"); do
  t=$(timeit spark_job); spark_times+=("$t"); echo "run $i spark  silver+gold: ${t}s"
  t=$(timeit duckdb_job); duck_times+=("$t"); echo "run $i duckdb yearly table: ${t}s"
done
echo "median spark  (silver + gold, 6 outputs): $(printf '%s\n' "${spark_times[@]}" | median)s"
echo "median duckdb (yearly table only)       : $(printf '%s\n' "${duck_times[@]}" | median)s"
