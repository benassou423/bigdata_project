#!/usr/bin/env bash
# Prints one evidence screen, sized for one terminal screenshot (about 38 lines of at most 136 characters), with a
# banner that shows the namespace, the UTC time and the commit. The screenshots of evidence/ are taken from this output.
# Usage: ./src/show_evidence.sh NN     (run it in the terminal of the Onyxia service, S3 credentials exported)
#   01 ingest Job            02 raw data in S3          03 Spark Job silver     04 Spark Job gold
#   05 processed data in S3  06 DuckDB verification (run live)     07 Kubernetes + quota   08 benchmarks
#   09 route threshold sensitivity (run live, about 10 s)     10 Iceberg tables + DuckDB read     11 x1 / x10 / x100 scale test
# 01, 03, 04, 08 (bench-schema Job), 10 (iceberg Job) and 11 (the spark-scale-* Jobs) read `kubectl get job` and the Job logs of the
# cluster (Jobs are deleted 1 h after the end), else evidence/logs/. The lines produced outside a Job (DuckDB, benchmark loop) come from the log.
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
job_logs() {  # the cluster may have lost the container logs (it then prints an error, exit 0): then use the copy in evidence/logs/
  local out; out="$(kubectl logs "job/$1" 2>/dev/null || true)"
  if grep -q '^commit ' <<< "$out"; then echo "(Job log below: live, kubectl logs job/$1)"; printf '%s\n' "$out"
  else echo "(Job log below: copy in $LOGS/$2, the cluster returned no container log)"; sed -n '/^image id/,$p' "$LOGS/$2"; fi
}

screen_01() {
  kubectl get job ingest-bronze 2>/dev/null || echo "(Job no longer on the cluster (TTL 1 h or deleted for the pod quota): lines below from $LOGS/01_ingest.log)"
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
  # worst 10 routes, official ranking (rank, route, operated, late, % late) and the same routes with one 15-minute threshold for all
  # (trains > 15 min late, %, rank_over_15), then the comparison line printed by gold.py
  echo "rank  route                                           operated   late   %late | late>15 %late>15 rank_over_15"
  awk -F'|' 'function t(x) {gsub(/^ +| +$/, "", x); return x}
    /^=== gold\/routes_2025/ {f = 1} f && /^\|[0-9]+ +\|/ {
      printf "%-5s %-46.46s %8s %6s %7s | %7s %7s %12s\n", t($2), t($3), t($6), t($7), t($8), t($10), t($11), t($12); if (++n == 10) exit}' <<< "$logs" | short
  pick '^uniform 15-min' <<< "$logs" | short
  # the correlation table is wider than a terminal: gold.py prints the same figures on four lines (passengers, TGV trains, each against
  # pct_late and against the uniform 15-minute pct_late_over_15), Pearson with 4 decimals
  pick '^n = |^correlation ' <<< "$logs" | short
  pick 'SPARK_SUBMIT' <<< "$logs"
}

screen_05() {
  local p
  for p in quarantine silver gold; do
    aws --endpoint-url "$ENDPOINT" s3 ls "$BASE/$p/" --recursive --human-readable | grep -v '_SUCCESS' || true
  done | trim_hash | short
  # the Iceberg copy of the gold tables (catalog lake): objects and bytes per table and per kind (data, metadata)
  aws --endpoint-url "$ENDPOINT" s3 ls "$BASE/iceberg/gold/" --recursive \
    | awk '{split($4, a, "/"); k = a[1] "/" a[2] "/" a[3] "/" a[4] "/" a[5] "/"; n[k]++; b[k] += $3}
           END {for (k in n) printf "%-62s %3d objects %8d bytes\n", k, n[k], b[k]}' | sort | short
}

screen_06() {
  # runs the verification now (about 10 s) and keeps its key lines, sha256 shortened to 8 characters
  src/verify/run_verify.sh 2>&1 | pick '^manifest|sha256 |^SNAPSHOT|^CHECK|^UNIFORM15|^VERIFICATION|FAILED' \
    | sed -E 's/([0-9a-f]{8})[0-9a-f]{56}/\1.../g; s/ of the official top 10 stay in the top 10 under the uniform 15-min threshold,/ of the official top 10 kept at a uniform 15-min threshold,/' | short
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
  local logs
  # lines of the benchmark loops (formats, 3 runs Spark against DuckDB, medians): printed by scripts, only in the log
  echo "(benchmark loop lines below: printed by src/bench/*.sh during the step, from $LOGS/05_bench.log)"
  pick '^=== step|^bronze CSV|^silver Parquet|^Parquet is|^run [0-9]|^median|^small files' "$LOGS/05_bench.log" | short
  # the schema benchmark is a Job: live while it exists
  if logs="$(kubectl logs job/spark-bench-schema 2>/dev/null)" && grep -q "^commit " <<< "$logs"; then
    kubectl get job spark-bench-schema | short
    echo "(schema benchmark below: live, kubectl logs job/spark-bench-schema)"
  else
    echo "(Job spark-bench-schema no longer on the cluster (TTL 1 h or deleted for the pod quota): lines below from $LOGS/05_bench.log)"
    logs="$(sed -n '/^image id/,$p' "$LOGS/05_bench.log")"
  fi
  pick '^inferSchema|^explicit schema|^speed-up|^SPARK_SUBMIT' <<< "$logs" | short
}

screen_09() {
  # runs the sensitivity check now (log: evidence/logs/08_sensitivity.log); the DuckDB output is about 30 lines
  src/verify/run_sensitivity.sh 2>&1 | short
}

screen_10() {
  local logs
  if logs="$(kubectl logs job/spark-iceberg 2>/dev/null)" && grep -q "^commit " <<< "$logs"; then
    kubectl get job spark-iceberg | short
    echo "(Spark lines below: live, kubectl logs job/spark-iceberg; DuckDB read: from $LOGS/09_iceberg.log)"
    # the DuckDB read comes after the Job (run_iceberg_check.sh): only in the log
    logs+=$'\n'"$(sed -n '/^--- DuckDB/,$p' "$LOGS/09_iceberg.log")"
  else
    echo "(Job spark-iceberg no longer on the cluster (TTL 1 h or deleted for the pod quota): lines below from $LOGS/09_iceberg.log)"
    logs="$(sed -n '/^image id/,$p' "$LOGS/09_iceberg.log")"
  fi
  pick '^commit|^=== lake|^rows:|^parquet dir|^iceberg (data|metadata)|^time travel|^ICEBERG|^---|^source|^(iceberg|parquet)\||OK|SKIPPED|SPARK_SUBMIT' <<< "$logs" | short
}

screen_11() {
  local j logs live=0 keys='^SPARK_SUBMIT|^\|silver_rows_written |^uniform 15-min'
  # the Jobs of the scale step, live while they exist (1 h; run_scale.sh deletes the Jobs of x1 and x10 for the pod quota, keeps those of x100): status, then the key lines of each log
  kubectl get job 2>/dev/null | pick '^NAME|^spark-scale' | short || true
  for j in spark-scale-silver-x1 spark-scale-gold-x1 spark-scale-silver-x10 spark-scale-gold-x10 spark-scale-silver-x100 spark-scale-gold-x100; do
    if logs="$(kubectl logs "job/$j" 2>/dev/null)" && grep -q "^commit " <<< "$logs"; then
      [ "$live" = 1 ] || echo "(Job lines below: live, kubectl logs job/<name>)"
      live=1
      pick "$keys" <<< "$logs" | sed -E "s/ of the official top 10 stay in the top 10;/ of the top 10 kept;/; s/^/${j#spark-scale-}: /" | fit
    fi
  done
  # DuckDB, timings, memory, summary and clean-up are printed by run_scale.sh: only in the log (it also holds the Job lines, used if the Jobs are gone)
  [ "$live" = 1 ] || { echo "(Jobs no longer on the cluster (TTL 1 h or deleted for the pod quota): Job lines from $LOGS/10_scale.log)"; pick "$keys" "$LOGS/10_scale.log" | sed -E "s/ of the official top 10 stay in the top 10;/ of the top 10 kept;/" | fit; }
  echo "(checks, DuckDB, timings and summary below: printed by src/scale/run_scale.sh, from $LOGS/10_scale.log)"
  pick '^FAILED|^SCALE CHECKS|^SCALE CHECK .*FAILED|^SCALE CORRELATION|^duckdb on|^duckdb full|^\| (scale|x1|x10|x100) |^SCALE TEST|^left in|^ +Total Size|^ConfigMap' "$LOGS/10_scale.log" | fit
}

nn="${1:?usage: src/show_evidence.sh NN (01..11)}"
declare -F "screen_$nn" >/dev/null || { echo "unknown screen: $nn (choose 01..11)"; exit 2; }
echo "Onyxia namespace: ${KUBERNETES_NAMESPACE:?not set} | captured $(date -u '+%Y-%m-%d %H:%M:%S UTC') | commit $(git rev-parse --short HEAD)"
"screen_$nn"
