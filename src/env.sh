# Shared settings, sourced by every script of src/ (directly or through jobs.sh).
# The bucket is derived once here, so that Kubernetes, Spark, DuckDB and the benchmarks all use the same one.
# Order: S3_BUCKET, then LAB_BUCKET_NAME (set by Onyxia), then the namespace (= bucket name on this platform).
BUCKET="${S3_BUCKET:-${LAB_BUCKET_NAME:-${KUBERNETES_NAMESPACE:?no bucket: set S3_BUCKET}}}"
export S3_BUCKET="$BUCKET"
export S3_PREFIX="${S3_PREFIX:-project}"
export AWS_S3_ENDPOINT="${AWS_S3_ENDPOINT:-s3.seaweedfs.adm.adaltas.cloud}"
# A route or a station needs this many operated trains in 2025 to be ranked (single source: read by gold.py, the DuckDB
# scripts get it as the variable min_trains from run_verify.sh / run_facts.sh, the Jobs from the ConfigMap).
export MIN_TRAINS="${MIN_TRAINS:-500}"
BASE="s3://$BUCKET/$S3_PREFIX"

# SQL that gives DuckDB the temporary credentials exported in the shell (no persistent secret needed).
duckdb_secret_sql() {
  echo "CREATE OR REPLACE SECRET project_s3 (TYPE s3, PROVIDER credential_chain, CHAIN 'env', ENDPOINT '$AWS_S3_ENDPOINT', REGION 'us-east-1', URL_STYLE 'path');"
}
