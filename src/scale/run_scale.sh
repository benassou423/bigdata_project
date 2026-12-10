#!/usr/bin/env bash
# Scale test x100 (step "scale" of run_pipeline.sh), measures the report section "if the data were 100x larger":
#   1. builds a 100x copy of the bronze regularite CSV (header once + 100 copies of the body, about 291 MB) and streams it
#      to s3://<bucket>/<prefix>/scale_x100/bronze/regularite_tgv/ (nothing bigger than the 3 MB body is written locally)
#   2. runs spark/scale_x100.py as a Spark Job (same image, same limits as silver and gold): input rows, time,
#      SPARK_SUBMIT_SECONDS, exact 100x check; the yearly totals go to scale_x100/gold_yearly/ (kept, a few KB)
#   3. prints the status of the Job pod (OOMKilled or not) and kubectl top pod samples taken during the Job, if available
#   4. the same aggregation with DuckDB in this pod on the 100x file of S3, timed, compared with the Spark result
#   5. prints the size of what was created, then deletes scale_x100/bronze (also if a step failed) to free the bucket
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/jobs.sh
SCALE="$BASE/scale_x100"
SOURCE="$BASE/bronze/regularite_tgv/regularite-mensuelle-tgv-aqst.csv"
BIG="$SCALE/bronze/regularite_tgv/regularite-mensuelle-tgv-aqst.csv"
COPIES=100
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; aws --endpoint-url "https://$AWS_S3_ENDPOINT" s3 rm "$SCALE/bronze/" --recursive --only-show-errors || true' EXIT
s3() { aws --endpoint-url "https://$AWS_S3_ENDPOINT" s3 "$@"; }

apply_config  # fails fast if the S3 credentials are expired
echo "=== 1. build and upload the ${COPIES}x file"
s3 cp "$SOURCE" "$WORK/one.csv" --only-show-errors
head -n 1 "$WORK/one.csv" > "$WORK/header.csv"
tail -n +2 "$WORK/one.csv" > "$WORK/body.csv"
[ -n "$(tail -c 1 "$WORK/body.csv")" ] && echo >> "$WORK/body.csv"  # the body must end with a newline before the next copy
start=$(date +%s.%N)
{ cat "$WORK/header.csv"; for _ in $(seq "$COPIES"); do cat "$WORK/body.csv"; done; } \
  | s3 cp - "$BIG" --expected-size $((COPIES * $(wc -c < "$WORK/body.csv") + $(wc -c < "$WORK/header.csv"))) --only-show-errors
end=$(date +%s.%N)
awk -v s="$start" -v e="$end" 'BEGIN {printf "upload of the 100x file: %.2fs\n", e - s}'
echo "1x file: $(wc -c < "$WORK/one.csv") bytes; ${COPIES}x file on S3:"
s3 ls "$BIG" --human-readable

echo "=== 2. Spark Job on the ${COPIES}x file"
# samples of kubectl top pod during the Job (metrics-server may be missing: then the file stays empty)
( while sleep 5; do kubectl top pod -l job-name=spark-scale-x100 --no-headers 2>/dev/null || true; done ) > "$WORK/top.txt" &
sampler=$!
status=0
start=$(date +%s.%N)
spark_step scale-x100 src/spark/scale_x100.py || status=$?
end=$(date +%s.%N)
kill "$sampler" 2>/dev/null || true
awk -v s="$start" -v e="$end" 'BEGIN {printf "job total (creation, clone, spark-submit, logs): %.2fs\n", e - s}'

echo "=== 3. pod of the Job"
kubectl get pods -l job-name=spark-scale-x100 -o custom-columns='POD:.metadata.name,PHASE:.status.phase,REASON:.status.containerStatuses[0].state.terminated.reason,EXIT:.status.containerStatuses[0].state.terminated.exitCode,RESTARTS:.status.containerStatuses[0].restartCount,MEM_LIMIT:.spec.containers[0].resources.limits.memory'
reason="$(kubectl get pods -l job-name=spark-scale-x100 -o jsonpath='{.items[*].status.containerStatuses[*].state.terminated.reason}')"
echo "OOMKilled: $([ "$reason" = OOMKilled ] && echo YES || echo no) (terminated reason: ${reason:-none})"
if [ -s "$WORK/top.txt" ]; then
  echo "kubectl top pod, sample with the highest memory (of $(wc -l < "$WORK/top.txt") samples):"
  awk '{m = $3; sub(/Mi$/, "", m); if (m + 0 > max) {max = m + 0; line = $0}} END {if (line) print line}' "$WORK/top.txt"
else
  echo "kubectl top pod: not available (no metrics) or no sample taken during the Job"
fi
[ "$status" -eq 0 ] || { echo "scale Job failed"; exit 1; }

echo "=== 4. DuckDB on the ${COPIES}x file of S3 (vscode pod)"
start=$(date +%s.%N)
{ duckdb_secret_sql
  echo "SET VARIABLE src = '$BIG';"
  echo "SET VARIABLE out = '$SCALE/gold_yearly';"
  cat src/scale/scale_duckdb.sql; } | duckdb -init /dev/null -bail -header -list
end=$(date +%s.%N)
awk -v s="$start" -v e="$end" 'BEGIN {printf "duckdb on the 100x file: %.2fs (secret, read of 291 MB from S3, aggregation, comparison)\n", e - s}'

echo "=== 5. size of what was created, then clean-up"
s3 ls "$SCALE/" --recursive --human-readable --summarize
s3 rm "$SCALE/bronze/" --recursive --only-show-errors
echo "deleted $SCALE/bronze/, kept:"
s3 ls "$SCALE/" --recursive --human-readable
