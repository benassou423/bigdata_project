#!/usr/bin/env bash
# Storage benchmark: size of the raw CSV (bronze) against the Parquet files of the silver table.
# Needs the aws CLI and valid S3 credentials in the environment. Run after the ingest and silver steps.
set -euo pipefail

BUCKET="${S3_BUCKET:-${KUBERNETES_NAMESPACE:?KUBERNETES_NAMESPACE is not set}}"
ROOT="s3://${BUCKET}/${S3_PREFIX:-project}"
ENDPOINT="https://${AWS_S3_ENDPOINT:?AWS_S3_ENDPOINT is not set}"

# Prints the "Total Size" (bytes) and "Total Objects" of a prefix
size_of() { aws --endpoint-url "$ENDPOINT" s3 ls "$1" --recursive --summarize | awk '/Total Size/ {s=$3} /Total Objects/ {n=$3} END {print s, n}'; }

read -r csv_bytes csv_files < <(size_of "$ROOT/bronze/regularite_tgv/")
read -r pq_bytes pq_files < <(size_of "$ROOT/silver/regularite_tgv/")

echo "$(date -u +%FT%TZ) namespace=${KUBERNETES_NAMESPACE:-$BUCKET}"
printf '%-34s %12s bytes %4s file(s)\n' "bronze CSV (regularite)" "$csv_bytes" "$csv_files"
printf '%-34s %12s bytes %4s file(s)\n' "silver Parquet (regularite)" "$pq_bytes" "$pq_files"
awk -v c="$csv_bytes" -v p="$pq_bytes" 'BEGIN {printf "Parquet is %.1f%% of the CSV size (compression ratio %.1fx)\n", 100*p/c, c/p}'
echo "Note: silver also holds typed columns (month, route, flags...) and is split into one folder per year."
