#!/usr/bin/env bash
# Uploads the raw files committed in data/snapshot/ (the data of the report) to the same bronze keys as the ingest Job,
# with a manifest of the same shape, so that silver, gold and verify run on exactly the report's data.
# Use it instead of the ingest step when the live SNCF export has changed: ./src/run_pipeline.sh snapshot
set -euo pipefail

cd "$(dirname "$0")/.."
source src/env.sh

config_value() { sed -n "s/^  $1: \"\\(.*\\)\"/\\1/p" k8s/configmap-project.yaml; }  # value of a ConfigMap key
file_sha256() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1; }

dir=data/snapshot reg=regularite-mensuelle-tgv-aqst.csv freq=frequentation-gares.csv
sha_reg=$(file_sha256 "$dir/$reg")
sha_freq=$(file_sha256 "$dir/$freq")
# the committed files must be the pinned snapshot (same values as the header of k8s/job-ingest-bronze.yaml)
[ "$sha_reg" = ea35772466b6c14a601bd9618ade2fd62af6620b4a91ece529ef65ccf8e5a559 ] || { echo "ERROR: $reg changed"; exit 1; }
[ "$sha_freq" = a5a18708a9a93f1b0ead9cc969368dd9e13b7b143855b909ac8086cf1cce0347 ] || { echo "ERROR: $freq changed"; exit 1; }
bronze="$BASE/bronze" ep="https://$AWS_S3_ENDPOINT"
aws --endpoint-url "$ep" s3 cp "$dir/$reg" "$bronze/regularite_tgv/$reg"
aws --endpoint-url "$ep" s3 cp "$dir/$freq" "$bronze/frequentation_gares/$freq"
reg_size=$(wc -c < "$dir/$reg" | tr -d ' ')
freq_size=$(wc -c < "$dir/$freq" | tr -d ' ')
manifest=$(mktemp)
# downloaded_at_utc: first download of these files by the ingest Job (git show 1ddfec8:evidence/logs/01_ingest.log)
# source, uploaded_at_utc: where these bytes come from now and when this script put them in bronze
cat > "$manifest" <<JSON
{
  "source": "git data/snapshot at $(git rev-parse --short HEAD)",
  "downloaded_at_utc": "2026-12-08T14:12:39Z",
  "uploaded_at_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "files": [
    {"key": "$S3_PREFIX/bronze/regularite_tgv/$reg", "url": "$(config_value URL_REGULARITE)", "bytes": $reg_size, "sha256": "$sha_reg"},
    {"key": "$S3_PREFIX/bronze/frequentation_gares/$freq", "url": "$(config_value URL_FREQUENTATION)", "bytes": $freq_size, "sha256": "$sha_freq"}
  ],
  "total_bytes": $((reg_size + freq_size))
}
JSON
cat "$manifest"
aws --endpoint-url "$ep" s3 cp "$manifest" "$bronze/_manifest.json"
rm -f "$manifest"
aws --endpoint-url "$ep" s3 ls "$bronze/" --recursive
