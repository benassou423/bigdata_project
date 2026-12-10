#!/usr/bin/env bash
# Threshold sensitivity of the 2025 national route ranking (route_threshold_sensitivity.sql, DuckDB on silver):
# recomputes the ranking at 500 trains, compares it with gold/routes_2025 (must print RANKING CHECK OK), then shows
# the coverage and the five least punctual routes at 500, 1,000 and 3,000 trains. Fails if the check fails.
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/env.sh
BASE="${PROJECT_BASE_S3:-$BASE}"
echo "BASE=$BASE"

{ duckdb_secret_sql
  echo "SET VARIABLE base = '$BASE';"
  echo "SET VARIABLE min_trains = $MIN_TRAINS;"
  cat src/verify/route_threshold_sensitivity.sql; } | duckdb -init /dev/null -bail -header -list
