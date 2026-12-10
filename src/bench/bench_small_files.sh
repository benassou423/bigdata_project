#!/usr/bin/env bash
# Small-files benchmark: silver written without, then with, repartition("year") before partitionBy("year")
# (SILVER_FILE_LAYOUT=plain against per_year, see silver.py), on the bronze copy of s3://<bucket>/bench/ (copied from project/
# first, server side; project/ is never written). Two Jobs, spark-silver-plain and spark-silver-peryear, each deleted right after
# its logs are captured (the namespace allows 8 pods in all and finished Job pods count).
# For each layout: objects and bytes of bench/silver/regularite_tgv, spark-submit seconds (printed by the Job) and Job total seconds
# (creation, scheduling, git clone, spark-submit, log download). Prints a 2-line comparison ("small files: ...").
# The ConfigMap is set back to project / per_year at the end, also on failure.
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/jobs.sh
SOURCE_BASE="$BASE"                      # s3://<bucket>/project: read only here
export S3_PREFIX=bench                   # the Jobs started below write to s3://<bucket>/bench
BENCH_BASE="s3://$BUCKET/bench"
trap 'S3_PREFIX=project SILVER_FILE_LAYOUT=per_year apply_config >/dev/null 2>&1 || true
      kubectl delete job spark-silver-plain spark-silver-peryear --ignore-not-found >/dev/null 2>&1 || true' EXIT

aws --endpoint-url "https://$AWS_S3_ENDPOINT" s3 sync "$SOURCE_BASE/bronze" "$BENCH_BASE/bronze" --delete --only-show-errors

# measure LAYOUT JOB_SUFFIX: runs silver with that layout, prints "<objects> <bytes> <spark-submit s> <job total s>"
measure() {
  local layout="$1" job="spark-silver-$2" start end out submit objects
  start=$(date +%s.%N)
  if ! out="$(SILVER_FILE_LAYOUT="$layout" spark_step "silver-$2" src/spark/silver.py 2>&1)"; then
    echo "$out" >&2; echo "FAILED: silver with SILVER_FILE_LAYOUT=$layout" >&2; return 1
  fi
  end=$(date +%s.%N)
  kubectl delete job "$job" --ignore-not-found >/dev/null   # quota: free the pod slot, the logs are in $out
  submit="$(sed -n 's/^SPARK_SUBMIT_SECONDS=//p' <<< "$out" | tail -1)"
  # Parquet data files of the table (no _SUCCESS), their number and total size
  objects="$(aws --endpoint-url "https://$AWS_S3_ENDPOINT" s3 ls "$BENCH_BASE/silver/regularite_tgv/" --recursive \
    | awk '$4 ~ /\.parquet$/ {n++; b += $3} END {printf "%d %d", n, b}')"
  awk -v o="$objects" -v s="$submit" -v a="$start" -v e="$end" 'BEGIN {printf "%s %s %.2f\n", o, s, e - a}'
}

plain="$(measure plain plain)"
per_year="$(measure per_year peryear)"
read -r plain_n plain_b plain_s plain_t <<< "$plain"
read -r year_n year_b year_s year_t <<< "$per_year"
echo "small files: plain partitionBy(year)         : $plain_n objects, $plain_b bytes, spark-submit ${plain_s}s, job total ${plain_t}s"
echo "small files: repartition(year) + partitionBy : $year_n objects, $year_b bytes, spark-submit ${year_s}s, job total ${year_t}s"
