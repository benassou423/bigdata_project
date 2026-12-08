#!/usr/bin/env bash
# Prints "FACT <name> = <value>" for the report figures that no other log shows (report_facts.sql, DuckDB on the raw CSV).
# Default: reads the raw file from S3 (temporary DuckDB secret built from the credentials exported in the shell).
# FACTS_LOCAL_DIR=<dir>: reads regularite-mensuelle-tgv-aqst.csv from that directory instead (e.g. data/snapshot), no S3.
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/env.sh
BASE="${PROJECT_BASE_S3:-$BASE}"

if [ -n "${FACTS_LOCAL_DIR:-}" ]; then
  secret=""
  regularite="$FACTS_LOCAL_DIR/regularite-mensuelle-tgv-aqst.csv"
else
  secret="$(duckdb_secret_sql)"
  regularite="$BASE/bronze/regularite_tgv/regularite-mensuelle-tgv-aqst.csv"
fi

{ echo "$secret"
  echo "SET VARIABLE regularite = '$regularite';"
  echo "SET VARIABLE mapping = '$PWD/src/config/station_mapping_manual.csv';"
  cat src/verify/report_facts.sql; } | duckdb -bail -list -noheader
