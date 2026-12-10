#!/usr/bin/env bash
# Independent read of an Iceberg table written by the iceberg step (spark/iceberg_gold.py): DuckDB (extension 'iceberg',
# iceberg_scan on the table directory, which it resolves through metadata/version-hint.text) must give the same row count and checksum as the Parquet gold table.
# Prints SKIPPED, and exits 0, if the extension cannot be installed (no internet to extensions.duckdb.org): the step
# must not fail for that. A mismatch, or any other error, fails.
# After the rollback of iceberg_gold.py the hint points to a metadata file whose current snapshot is v1 again: rows and checksum equal the Parquet table.
# allow_moved_paths: Spark recorded s3a://... paths in the metadata; DuckDB resolves the files from the table directory
# (passing a *.metadata.json file instead makes it build .../vN.metadata.json/metadata/..., which does not exist).
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/env.sh
BASE="${PROJECT_BASE_S3:-$BASE}"
TABLE=routes_2025

echo "--- DuckDB reads lake.gold.$TABLE (Iceberg) independently of Spark"
if ! echo "INSTALL iceberg; LOAD iceberg;" | duckdb -init /dev/null -bail >/dev/null 2>&1; then
  echo "SKIPPED: the DuckDB iceberg extension cannot be installed here (no access to extensions.duckdb.org)"
  exit 0
fi

# Hadoop catalog: metadata/vN.metadata.json + version-hint.text; only printed here as a check that metadata exists
latest="$(aws --endpoint-url "https://$AWS_S3_ENDPOINT" s3 ls "$BASE/iceberg/gold/$TABLE/metadata/" \
  | awk '{print $4}' | grep -E '^v[0-9]+\.metadata\.json$' | sort -V | tail -1)"
[ -n "$latest" ] || { echo "no metadata file under $BASE/iceberg/gold/$TABLE/metadata/"; exit 1; }
echo "metadata file: $latest"

{ duckdb_secret_sql
  echo "INSTALL iceberg; LOAD iceberg;"
  cat <<SQL
CREATE TEMP TABLE summary AS
SELECT 'iceberg' AS source, count(*) AS n_rows, sum(trains_operated) AS trains, sum(late_arrivals) AS late,
       md5(string_agg(route || '|' || rank, ',' ORDER BY route)) AS checksum
FROM iceberg_scan('$BASE/iceberg/gold/$TABLE', allow_moved_paths = true)
UNION ALL
SELECT 'parquet', count(*), sum(trains_operated), sum(late_arrivals),
       md5(string_agg(route || '|' || rank, ',' ORDER BY route))
FROM read_parquet('$BASE/gold/$TABLE/*.parquet');
SELECT * FROM summary;
SELECT CASE WHEN (SELECT count(DISTINCT (n_rows, trains, late, checksum)) FROM summary) = 1
            THEN 'ICEBERG DUCKDB CHECK OK: same rows and checksum as the Parquet table'
            ELSE error('Iceberg and Parquet differ') END AS validation;
SQL
} | duckdb -init /dev/null -bail -header -list
