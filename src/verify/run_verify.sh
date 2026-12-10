#!/usr/bin/env bash
# Verification in two parts, fails if one of them fails:
#   1. snapshot: the two bronze files still have the sha256 recorded in bronze/_manifest.json by the ingest Job or the snapshot step
#   2. verify_duckdb.sql with the DuckDB CLI: recomputes the results from the raw CSV and compares them with gold,
#      must print "VERIFICATION OK".
# S3 access: a temporary DuckDB secret built from the credentials exported in the shell (no persistent secret).
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/env.sh
ENDPOINT="https://$AWS_S3_ENDPOINT"
BASE="${PROJECT_BASE_S3:-$BASE}"

# ---- 1. snapshot
manifest="$(aws --endpoint-url "$ENDPOINT" s3 cp "$BASE/bronze/_manifest.json" -)"
echo "$manifest"
field() { sed -n "s/.*\"$1\": \"\([^\"]*\)\".*/\1/p" <<< "$manifest" | head -1; }
# the ingest Job writes no "source" nor "uploaded_at_utc": printed as n/a
echo "manifest: source: $(field source | grep . || echo n/a) | downloaded_at_utc: $(field downloaded_at_utc | grep . || echo n/a) | uploaded_at_utc: $(field uploaded_at_utc | grep . || echo n/a)"
snapshot=OK
for key in regularite_tgv/regularite-mensuelle-tgv-aqst.csv frequentation_gares/frequentation-gares.csv; do
  expected="$( (grep "bronze/$key" <<< "$manifest" || true) | sed -E 's/.*"sha256": "([0-9a-f]+)".*/\1/')"
  actual="$(aws --endpoint-url "$ENDPOINT" s3 cp "$BASE/bronze/$key" - | sha256sum | cut -d' ' -f1)"
  echo "$key sha256 $actual (manifest: $expected)"
  [ -n "$expected" ] && [ "$actual" = "$expected" ] || snapshot="WARNING: $key differs from the manifest, the data is not the downloaded snapshot"
done
if [ "$snapshot" = OK ]; then echo "SNAPSHOT OK"; else echo "SNAPSHOT $snapshot"; fi

# ---- 2. DuckDB. The output is captured first, then searched, so that a failure still prints everything.
status=0
out="$({ duckdb_secret_sql
         echo "SET VARIABLE base = '$BASE';"
         echo "SET VARIABLE min_trains = $MIN_TRAINS;"
         echo "SET VARIABLE mapping = '$PWD/src/config/station_mapping_manual.csv';"
         cat src/verify/verify_duckdb.sql; } | duckdb -init /dev/null -bail -list 2>&1)" || status=$?
echo "$out"
[ "$status" -eq 0 ] || { echo "duckdb failed with exit code $status"; exit 1; }
# everything is printed above, so a failure still shows all the evidence
if [ "$snapshot" != OK ] || ! grep -q "^VERIFICATION OK" <<< "$out"; then
  echo "verify FAILED (snapshot: $snapshot)"
  exit 1
fi
