#!/usr/bin/env bash
# Storage benchmark: size of the raw CSV (bronze) against the Parquet files of the silver table.
# Needs the aws CLI and valid S3 credentials in the environment. Run after the ingest and silver steps.
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/env.sh
ROOT="$BASE"
ENDPOINT="https://$AWS_S3_ENDPOINT"

# Prints the total bytes and the number of data files of a prefix: only the keys ending in $2 (.csv, .parquet), so that
# _SUCCESS markers and the like are not counted (same rule as bench_small_files.sh)
size_of() { aws --endpoint-url "$ENDPOINT" s3 ls "$1" --recursive | awk -v ext="$2" '$4 ~ ext "$" {n++; b += $3} END {printf "%d %d\n", b, n}'; }

read -r csv_bytes csv_files < <(size_of "$ROOT/bronze/regularite_tgv/" '\\.csv')
read -r pq_bytes pq_files < <(size_of "$ROOT/silver/regularite_tgv/" '\\.parquet')

echo "$(date -u +%FT%TZ) bucket=$BUCKET"
printf '%-34s %12s bytes %4s file(s)\n' "bronze CSV (regularite)" "$csv_bytes" "$csv_files"
printf '%-34s %12s bytes %4s file(s)\n' "silver Parquet (regularite)" "$pq_bytes" "$pq_files"
awk -v c="$csv_bytes" -v p="$pq_bytes" 'BEGIN {printf "Parquet is %.1f%% of the CSV size (compression ratio %.1fx)\n", 100*p/c, c/p}'
echo "Note: silver also holds typed columns (month, route, flags...) and is split into one folder per year."
