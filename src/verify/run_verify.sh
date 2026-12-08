#!/usr/bin/env bash
# Runs verify_duckdb.sql with the DuckDB CLI against the bucket of the project and fails if the SQL does not print
# "VERIFICATION OK". S3 access uses the persistent DuckDB secret below (credentials read from the environment).
#
# One-time setup of the secret (recreate it if the credentials change):
#   duckdb -c "DROP PERSISTENT SECRET IF EXISTS s3_onyxia_connection;
#              CREATE PERSISTENT SECRET s3_onyxia_connection (TYPE s3, PROVIDER credential_chain,
#                  ENDPOINT 's3.seaweedfs.adm.adaltas.cloud', REGION 'us-east-1', URL_STYLE 'path');"
set -euo pipefail

BUCKET="${S3_BUCKET:-${KUBERNETES_NAMESPACE:?KUBERNETES_NAMESPACE is not set}}"
BASE="${PROJECT_BASE_S3:-s3://${BUCKET}/${S3_PREFIX:-project}}"
SQL="$(dirname "$0")/verify_duckdb.sql"

OUT="$({ echo "SET VARIABLE base = '${BASE}';"; cat "$SQL"; } | duckdb)"
echo "$OUT"
echo "$OUT" | grep -q "VERIFICATION OK"
