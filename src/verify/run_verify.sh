#!/usr/bin/env bash
# Verification in two parts, fails if one of them fails:
#   1. snapshot: the two bronze files still have the sha256 recorded in bronze/_manifest.json by the ingest Job or the snapshot step
#   2. verify_duckdb.sql with the DuckDB CLI: recomputes the results from the raw CSV and compares them with gold,
#      must print "VERIFICATION OK".
# S3 access: a temporary DuckDB secret built from the credentials exported in the shell (no persistent secret).
# Optional environment (used by src/scale/run_scale.sh to verify the gold tables of a scaled copy, PROJECT_BASE_S3=s3://<bucket>/scale_xN):
#   SKIP_SNAPSHOT=1        skip part 1 (a scaled copy has no manifest)
#   DUCKDB_PEAK_FILE=path  write the peak resident memory of the DuckDB process (MiB) to that file (python3 resource, RUSAGE_CHILDREN)
#   DUCKDB_THREADS, DUCKDB_MEMORY_LIMIT   DuckDB settings (e.g. 2 and 700MB inside the vscode pod)
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/env.sh
ENDPOINT="https://$AWS_S3_ENDPOINT"
BASE="${PROJECT_BASE_S3:-$BASE}"

# ---- 1. snapshot
snapshot=OK
if [ -n "${SKIP_SNAPSHOT:-}" ]; then
  echo "SNAPSHOT SKIPPED (SKIP_SNAPSHOT set, scaled copy)"
else
  manifest="$(aws --endpoint-url "$ENDPOINT" s3 cp "$BASE/bronze/_manifest.json" -)"
  echo "$manifest"
  field() { sed -n "s/.*\"$1\": \"\([^\"]*\)\".*/\1/p" <<< "$manifest" | head -1; }
  # the ingest Job writes no "source" nor "uploaded_at_utc": printed as n/a
  echo "manifest: source: $(field source | grep . || echo n/a) | downloaded_at_utc: $(field downloaded_at_utc | grep . || echo n/a) | uploaded_at_utc: $(field uploaded_at_utc | grep . || echo n/a)"
  for key in regularite_tgv/regularite-mensuelle-tgv-aqst.csv frequentation_gares/frequentation-gares.csv; do
    expected="$( (grep "bronze/$key" <<< "$manifest" || true) | sed -E 's/.*"sha256": "([0-9a-f]+)".*/\1/')"
    actual="$(aws --endpoint-url "$ENDPOINT" s3 cp "$BASE/bronze/$key" - | sha256sum | cut -d' ' -f1)"
    echo "$key sha256 $actual (manifest: $expected)"
    [ -n "$expected" ] && [ "$actual" = "$expected" ] || snapshot="WARNING: $key differs from the manifest, the data is not the downloaded snapshot"
  done
  if [ "$snapshot" = OK ]; then echo "SNAPSHOT OK"; else echo "SNAPSHOT $snapshot"; fi
fi

# ---- 2. DuckDB. The output is captured first, then searched, so that a failure still prints everything.
run_duckdb() {  # DuckDB, with the peak memory of the process written to $DUCKDB_PEAK_FILE when set
  if [ -n "${DUCKDB_PEAK_FILE:-}" ]; then
    python3 -c 'import os, resource, subprocess, sys
rc = subprocess.run(["duckdb"] + sys.argv[1:]).returncode
kb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / (1024 if sys.platform == "darwin" else 1)  # bytes on macOS, KiB on Linux
open(os.environ["DUCKDB_PEAK_FILE"], "w").write("%d" % (kb / 1024))
sys.exit(rc)' "$@"
  else duckdb "$@"; fi
}
status=0
out="$({ duckdb_secret_sql
         [ -z "${DUCKDB_THREADS:-}" ] || echo "SET threads = $DUCKDB_THREADS;"
         [ -z "${DUCKDB_MEMORY_LIMIT:-}" ] || echo "SET memory_limit = '$DUCKDB_MEMORY_LIMIT';"
         echo "SET VARIABLE base = '$BASE';"
         echo "SET VARIABLE min_trains = $MIN_TRAINS;"
         echo "SET VARIABLE mapping = '$PWD/src/config/station_mapping_manual.csv';"
         cat src/verify/verify_duckdb.sql; } | run_duckdb -init /dev/null -bail -list 2>&1)" || status=$?
echo "$out"
[ "$status" -eq 0 ] || { echo "duckdb failed with exit code $status"; exit 1; }
# everything is printed above, so a failure still shows all the evidence
if [ "$snapshot" != OK ] || ! grep -q "^VERIFICATION OK" <<< "$out"; then
  echo "verify FAILED (snapshot: $snapshot)"
  exit 1
fi
