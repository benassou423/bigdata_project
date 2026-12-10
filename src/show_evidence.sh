#!/usr/bin/env bash
# Prints one evidence screen, sized for one terminal screenshot (about 38 lines of at most 136 characters), with a
# banner that shows the namespace, the UTC time and the commit. The screenshots of evidence/ are taken from this output.
# Usage: ./src/show_evidence.sh NN     (run it in the terminal of the Onyxia service, S3 credentials exported)
#   01 ingest Job            02 raw data in S3          03 Spark Job silver     04 Spark Job gold
#   05 processed data in S3  06 DuckDB verification (run live)     07 Kubernetes + quota   08 benchmarks
#   09 route threshold sensitivity (run live, about 10 s)     10 Iceberg tables + DuckDB read     11 x100 scale test
# 01, 03 and 04 read the Job logs of the cluster (Jobs are deleted 1 h after the end), else evidence/logs/.
set -euo pipefail

cd "$(dirname "$0")/.."
source src/env.sh
ENDPOINT="https://$AWS_S3_ENDPOINT"
LOGS=evidence/logs

short() { sed -E 's/ +(\|?)$/\1/' | cut -c1-136; }  # one terminal line (no padding before the last |)
# one terminal line, but a line that is too long ends with "...|" instead of being cut in the middle of a word (dq_summary actions)
fit() { sed -E 's/ +(\|?)$/\1/' | awk '{ if (length($0) > 136) print substr($0, 1, 131) "...|"; else print }'; }
pick() { grep -E "$@" || true; }          # grep -E that does not fail when nothing matches
# long object hashes: part-00000-<uuid>-c000... -> part-00000-...-c000...
trim_hash() { sed -E 's/(part-[0-9]+)-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/\1-.../'; }
# job_logs JOB LOGFILE: logs of the Job, or the same lines kept in evidence/logs/ once the Job is gone
job_logs() { kubectl logs "job/$1" 2>/dev/null || sed -n '/^image id/,$p' "$LOGS/$2"; }

screen_01() {
  kubectl get job ingest-bronze 2>/dev/null || echo "(Job deleted 1 h after its end: lines below from $LOGS/01_ingest.log)"
  job_logs ingest-bronze 01_ingest.log | tr '\r' '\n' \
    | pick 'bytes=|upload: |downloaded_at_utc|"key"|total_bytes' | sed -E 's/"url": "[^"]*", //; s/([0-9a-f]{8})[0-9a-f]{56}/\1.../g' | short
}

screen_02() {
  aws --endpoint-url "$ENDPOINT" s3 ls "$BASE/bronze/" --recursive --human-readable --summarize | short
}

screen_03() {
  local logs
  kubectl get job,pod -l job-name=spark-silver
  logs="$(job_logs spark-silver 02_silver.log)"
  pick '^commit|^BOM check|SPARK_SUBMIT' <<< "$logs" | short
  pick '^\|(rule|rows_read|unparseable_month|duplicate_key|silver_rows|quarantined|null_counts|no_scheduled|cancellations|late_arrivals|dq_|stations_written|station_match)' <<< "$logs" | fit
  awk -F'|' '/^\|parse_failures/ {n++; s += $3} END {printf "parse_failures: %d numeric columns checked, %d failures\n", n, s}' <<< "$logs"
}

screen_04() {
  local logs
  kubectl get job,pod -l job-name=spark-gold
  logs="$(job_logs spark-gold 03_gold.log)"
  # yearly table of the National service (the headline of the report), only the useful columns (the full table is wider than a terminal)
  echo "year  operated  late     %late    %cancel  external infra    traffic  rolling  station  passenger   (National)"
  awk -F'|' 'function t(x) {gsub(/ +/, "", x); return x}
    /^\|20[0-9][0-9]\|National / {printf "%-6s%-10s%-9s%-9s%-9s%-9s%-9s%-9s%-9s%-9s%s\n", t($2), t($6), t($7), t($8), t($10), t($14), t($15), t($16), t($17), t($18), t($19)}' <<< "$logs"
  # worst 10 routes (rank, route, operated, late, % late, mean delay), only the useful columns
  awk -F'|' '/^=== gold\/routes_2025/ {f = 1} f && /^\|(rank|[0-9]+ +)\|/ {printf "%s|%s|%s|%s|%s|%s\n", $2, $3, $6, $7, $8, $9; if (++n == 11) exit}' <<< "$logs" | short
  awk '/^=== gold\/traffic_delay_correlation/ {f = 1} f && /^\|/' <<< "$logs" | short
  pick 'SPARK_SUBMIT' <<< "$logs"
}

screen_05() {
  local p
  for p in quarantine silver gold; do
    aws --endpoint-url "$ENDPOINT" s3 ls "$BASE/$p/" --recursive --human-readable | grep -v '_SUCCESS' || true
  done | trim_hash | short
  # the Iceberg copy of the gold tables (data and metadata files): object count and total size
  aws --endpoint-url "$ENDPOINT" s3 ls "$BASE/iceberg/gold/" --recursive --summarize | tail -2
}

screen_06() {
  # runs the verification now (about 10 s) and keeps its key lines, sha256 shortened to 8 characters
  src/verify/run_verify.sh 2>&1 | pick 'sha256 |^SNAPSHOT|^CHECK|^VERIFICATION|FAILED' \
    | sed -E 's/([0-9a-f]{8})[0-9a-f]{56}/\1.../g' | short
}

screen_07() {
  local job_cols='JOB:.metadata.name,DONE:.status.succeeded,IMAGE:.spec.template.spec.containers[0].image'
  local job_lim='CPU_LIMIT:.spec.template.spec.containers[0].resources.limits.cpu,MEM_LIMIT:.spec.template.spec.containers[0].resources.limits.memory'
  local pod_cols='POD:.metadata.name,PHASE:.status.phase,IMAGE:.spec.containers[0].image'
  local pod_lim='CPU_LIMIT:.spec.containers[0].resources.limits.cpu,MEM_LIMIT:.spec.containers[0].resources.limits.memory'
  kubectl get jobs -o custom-columns="$job_cols,$job_lim" | pick '^JOB|^ingest-bronze|^spark-' | short
  kubectl get pods -o custom-columns="$pod_cols,$pod_lim" | pick '^POD|^ingest-bronze|^spark-' | short
  kubectl describe resourcequota | short
}

screen_08() {
  pick '^=== step|^bronze CSV|^silver Parquet|^Parquet is|^run [0-9]|^median|^inferSchema|^explicit schema|^speed-up' "$LOGS/05_bench.log" | short
}

screen_09() {
  # runs the sensitivity check now (log: evidence/logs/08_sensitivity.log); the DuckDB output is about 30 lines
  src/verify/run_sensitivity.sh 2>&1 | short
}

screen_10() {
  pick '^=== step|^=== lake|^rows:|^parquet dir|^iceberg (data|metadata)|^time travel|^ICEBERG|^---|^source|^(iceberg|parquet)\||OK|SKIPPED|SPARK_SUBMIT' "$LOGS/09_iceberg.log" | short
}

screen_11() {
  pick '^=== |^input rows|rows read|^SCALE|^1x equals|^SPARK_SUBMIT|^job total|^spark-scale|^OOMKilled|^kubectl top|^DUCKDB|^duckdb on|Total Size|^deleted' "$LOGS/10_scale.log" | short
}

nn="${1:?usage: src/show_evidence.sh NN (01..11)}"
declare -F "screen_$nn" >/dev/null || { echo "unknown screen: $nn (choose 01..11)"; exit 2; }
echo "Onyxia namespace: ${KUBERNETES_NAMESPACE:?not set} | captured $(date -u '+%Y-%m-%d %H:%M:%S UTC') | commit $(git rev-parse --short HEAD)"
"screen_$nn"
