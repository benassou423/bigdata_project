#!/usr/bin/env bash
# Scale test x1, x10 and x100 (step "scale" of run_pipeline.sh), measures the report section "if the data were 10x / 100x larger".
# It runs the REAL silver and gold Spark Jobs (same image, same limits, same code as the project run) on a scaled copy of bronze
# (x1 is the project bronze copied through the same scale_csv.py with N=1, so that the 1x row of the table is measured the same way):
#   1. scale_csv.py builds the scaled bronze file: copy k (k = 0..N-1) of the rows gets ' #k' on the ARRIVAL station for k >= 1, so
#      that the keys stay distinct and silver's deduplication on (month, service, departure, arrival) keeps every row. The file is
#      streamed to s3://<bucket>/scale_xN/bronze/regularite_tgv/ (the same key as project/bronze, nothing bigger than 3 MB written
#      locally); the attendance file is copied unchanged. silver does not read _manifest.json, so no manifest is written.
#   2. spark_step runs silver then gold with S3_PREFIX=scale_xN (apply_config puts it in the ConfigMap, common.py reads it): the Jobs
#      are named spark-scale-silver-xN and spark-scale-gold-xN, so that spark-silver and spark-gold (evidence screens 03 and 04) are
#      not replaced. Each Job is timed (SPARK_SUBMIT_SECONDS and the total seen from here), kubectl top pod is sampled every 5 s for
#      the peak memory (metrics-server needed, else "n/a") and the pod is checked for OOMKilled.
#   3. DuckDB (this pod) checks the gold tables of scale_xN against those of project/ (scale_checks.sql: every total exactly N times
#      the 1x total, N x 104 routes, N x the silver rows...), recomputes the yearly table from the raw xN file, timed
#      (scale_duckdb.sql), then runs the FULL DuckDB verification of the project (run_verify.sh, verify_duckdb.sql: the four gold tables,
#      the station mapping, the correlation and the row counts recomputed from the raw xN file and compared with the gold of scale_xN;
#      SKIP_SNAPSHOT=1, a scaled copy has no manifest), timed, with the peak memory of the DuckDB process (python3 resource).
#   4. a summary table, then scale_xN/bronze, silver and quarantine are deleted (gold is small and kept) and what is left is listed.
# If a Job fails (silver at x100 may run out of memory, which is a result), the step prints what was measured and the reason, cleans
# up, and exits 1. The ConfigMap is set back to S3_PREFIX=project at the end (also after a failure or an interruption).
# Needs the project silver and gold tables of the current commit (routes_2025 with late_over_15): ./src/run_pipeline.sh silver gold
# SCALE_JOB_TIMEOUT (seconds, default 3600) is the wait for each Job: spark_step allows 900 s for the project Jobs.
set -euo pipefail

cd "$(dirname "$0")/../.."
source src/jobs.sh
PROJECT="$BASE"                 # s3://<bucket>/project (read only here)
PROJECT_PREFIX="$S3_PREFIX"     # put back in the ConfigMap at the end
FACTORS=(1 10 100)
REG=regularite-mensuelle-tgv-aqst.csv
FREQ=frequentation-gares.csv
SCALE_JOB_TIMEOUT="${SCALE_JOB_TIMEOUT:-3600}"
WORK="$(mktemp -d)"
RESULTS="$WORK/results.tsv"     # one line per scale: scale, rows, raw MB, silver, gold, peak MiB, OOMKilled, checks, duckdb s, duckdb full s, duckdb peak MiB
: > "$RESULTS"
s3() { aws --endpoint-url "https://$AWS_S3_ENDPOINT" s3 "$@"; }
now() { date +%s.%N; }
secs() { awk -v s="$1" -v e="$2" 'BEGIN {printf "%.1f", e - s}'; }
command -v python3 >/dev/null || { echo "python3 is needed to build the scaled file"; exit 1; }

cleanup_done=0 restore_done=0
cleanup() {  # bronze, silver and quarantine of the scaled runs; gold stays
  local n d
  for n in "${FACTORS[@]}"; do for d in bronze silver quarantine; do s3 rm "s3://$BUCKET/scale_x$n/$d/" --recursive --only-show-errors || true; done; done
}
finish() {
  kill $(jobs -p) 2>/dev/null || true   # a sampler left behind by an interruption
  [ "$cleanup_done" = 1 ] || { cleanup; cleanup_done=1; }
  [ "$restore_done" = 1 ] || { S3_PREFIX="$PROJECT_PREFIX" apply_config >/dev/null 2>&1 || echo "WARNING: ConfigMap not restored, run apply_config"; restore_done=1; }
}
trap 'finish; rm -rf "$WORK"' EXIT

# timed_job STEP N SCRIPT: runs the Spark Job spark-scale-STEP-xN and sets JOB_SUBMIT (SPARK_SUBMIT_SECONDS), JOB_TOTAL, JOB_PEAK (MiB),
# JOB_OOM (yes | no | JVM: Java OutOfMemoryError without a pod kill); returns the status of the Job
timed_job() {
  local job="scale-$1-x$2" log="$WORK/$1-x$2.log" top="$WORK/top-$1-x$2.txt" status=0 start end sampler reason code
  # samples of kubectl top pod during the Job (metrics-server may be missing: then the file stays empty)
  ( while sleep 5; do kubectl top pod -l job-name="spark-$job" --no-headers 2>/dev/null || true; done ) > "$top" &
  sampler=$!
  start=$(now)
  SPARK_JOB_TIMEOUT="$SCALE_JOB_TIMEOUT" spark_step "$job" "$3" 2>&1 | tee "$log" || status=$?
  end=$(now)
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true   # reaps it quietly
  JOB_TOTAL=$(secs "$start" "$end")
  JOB_SUBMIT=$(awk -F= '/^SPARK_SUBMIT_SECONDS=/ {v = $2} END {print v}' "$log")
  JOB_PEAK=$(awk '{m = $3 + 0; if ($3 ~ /Gi$/) m *= 1024; if (m > max) max = m} END {if (max) printf "%d", max}' "$top")
  reason="$(kubectl get pods -l job-name="spark-$job" -o jsonpath='{.items[*].status.containerStatuses[*].state.terminated.reason}' 2>/dev/null || true)"
  code="$(kubectl get pods -l job-name="spark-$job" -o jsonpath='{.items[*].status.containerStatuses[*].state.terminated.exitCode}' 2>/dev/null || true)"
  JOB_OOM=no
  if [ "$reason" = OOMKilled ]; then JOB_OOM=yes; elif grep -q OutOfMemoryError "$log"; then JOB_OOM=JVM; fi
  echo "job spark-$job: submit ${JOB_SUBMIT:-n/a}s, total ${JOB_TOTAL}s, peak ${JOB_PEAK:-n/a} MiB ($(wc -l < "$top" | tr -d ' ') samples), OOMKilled: $JOB_OOM (reason: ${reason:-none}, exit ${code:-n/a})"
  if [ "$status" -ne 0 ]; then
    echo "FAILED: job spark-$job did not succeed. Last error lines of its log:"
    grep -E 'Error|Exception|Killed|failed|timeout' "$log" | tail -4 | cut -c1-200 || true
  fi
  return "$status"
}

# run_scale N: one scale; the line of RESULTS is written in every case, returns 1 if the upload, a Job or a check failed
run_scale() {
  local n="$1" dest="s3://$BUCKET/scale_x$1" start end bytes rows silver="-" gold="-" peak=0 oom=no checks="-" duck="-" full="-" fullpeak="-" failed=0 vchecks
  echo "=== scale x$n: build the scaled bronze file and upload it to $dest/bronze"
  rows=0 bytes=0
  start=$(now)
  if python3 src/scale/scale_csv.py "$WORK/one.csv" "$n" "$WORK/rows1" | s3 cp - "$dest/bronze/regularite_tgv/$REG" --only-show-errors; then
    end=$(now)
    s3 cp "$PROJECT/bronze/frequentation_gares/$FREQ" "$dest/bronze/frequentation_gares/$FREQ" --only-show-errors
    rows=$(( $(cat "$WORK/rows1") * n ))
    bytes=$(s3 ls "$dest/bronze/regularite_tgv/$REG" | awk '{print $3}')
    echo "upload of the x$n file: $(secs "$start" "$end")s, $rows rows, $bytes bytes ($(s3 ls "$dest/bronze/regularite_tgv/$REG" --human-readable | awk '{print $3, $4}'))"
  else
    echo "FAILED: build or upload of the x$n file"; silver="upload FAILED"; failed=1
  fi

  if [ "$failed" -eq 0 ]; then
    export S3_PREFIX="scale_x$n"   # apply_config (inside spark_step) writes it in the ConfigMap, the Jobs read it
    echo "=== scale x$n: Spark Job silver (S3_PREFIX=$S3_PREFIX)"
    if timed_job silver "$n" src/spark/silver.py; then
      silver="${JOB_SUBMIT:-n/a}/$JOB_TOTAL"
    else
      silver="FAILED"; failed=1
    fi
    peak="${JOB_PEAK:-0}"; oom="$JOB_OOM"
  fi
  if [ "$failed" -eq 0 ]; then
    echo "=== scale x$n: Spark Job gold"
    if timed_job gold "$n" src/spark/gold.py; then
      gold="${JOB_SUBMIT:-n/a}/$JOB_TOTAL"
    else
      gold="FAILED"; failed=1
    fi
    if [ "${JOB_PEAK:-0}" -gt "$peak" ]; then peak="$JOB_PEAK"; fi
    if [ "$JOB_OOM" != no ]; then oom="$JOB_OOM"; fi
  fi
  export S3_PREFIX="$PROJECT_PREFIX"

  if [ "$failed" -eq 0 ]; then
    echo "=== scale x$n: DuckDB (this pod): gold tables against the project tables"
    { duckdb_secret_sql
      echo "SET VARIABLE proj = '$PROJECT';"
      echo "SET VARIABLE scale = '$dest';"
      echo "SET VARIABLE factor = $n;"
      echo "SET VARIABLE min_trains = $MIN_TRAINS;"
      cat src/scale/scale_checks.sql; } | duckdb -init /dev/null -bail -list -noheader 2>&1 | tee "$WORK/checks-$n.txt" || true
    checks="$(grep -c '^SCALE CHECK .*: OK' "$WORK/checks-$n.txt" || true)/$(grep -c '^SCALE CHECK ' "$WORK/checks-$n.txt" || true)"
    grep -q '^SCALE CHECKS OK' "$WORK/checks-$n.txt" || { failed=1; checks="$checks FAILED"; }

    echo "=== scale x$n: DuckDB recomputes the whole yearly table from the raw x$n file"
    start=$(now)
    { duckdb_secret_sql
      echo "SET VARIABLE src = '$dest/bronze/regularite_tgv/$REG';"
      echo "SET VARIABLE out = '$dest/gold/yearly_punctuality';"
      cat src/scale/scale_duckdb.sql; } | duckdb -init /dev/null -bail -list -noheader 2>&1 | tee "$WORK/duck-$n.txt" || true
    end=$(now)
    duck=$(secs "$start" "$end")
    echo "duckdb on the raw x$n file ($bytes bytes): ${duck}s, whole yearly table recomputed and compared"
    grep -q '^DUCKDB SCALE CHECK OK' "$WORK/duck-$n.txt" || { failed=1; duck="$duck FAILED"; }

    # the whole verification of the project on the gold of this scale: every CHECK recomputes from the raw xN file and compares with
    # scale_xN/gold (no check assumes 1x). 2 threads and 700 MB as scale_duckdb.sql: the vscode pod has a 2000Mi limit.
    echo "=== scale x$n: DuckDB (this pod) full verification (run_verify.sh) of the gold tables of scale_x$n against the raw x$n file"
    rm -f "$WORK/peak-$n"
    start=$(now)
    SKIP_SNAPSHOT=1 PROJECT_BASE_S3="$dest" DUCKDB_PEAK_FILE="$WORK/peak-$n" DUCKDB_THREADS=2 DUCKDB_MEMORY_LIMIT=700MB \
      src/verify/run_verify.sh 2>&1 | tee "$WORK/full-$n.txt" || true
    end=$(now)
    full=$(secs "$start" "$end")
    fullpeak="$(cat "$WORK/peak-$n" 2>/dev/null || echo n/a)"
    vchecks="$(grep -c '^CHECK .*: OK' "$WORK/full-$n.txt" || true)/$(grep -c '^CHECK ' "$WORK/full-$n.txt" || true)"
    echo "duckdb full x$n: ${full}s, peak ${fullpeak} MiB, CHECK OK $vchecks, $(grep -E '^VERIFICATION' "$WORK/full-$n.txt" || echo 'VERIFICATION missing')"
    grep -q '^VERIFICATION OK' "$WORK/full-$n.txt" || { failed=1; full="$full FAILED"; }
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "x$n" "$rows" "$(awk -v b="$bytes" 'BEGIN {printf "%.1f", b / 1e6}')" "$silver" "$gold" \
    "$([ "$peak" -gt 0 ] && echo "$peak" || echo n/a)" "$oom" "$checks" "$duck" "$full" "$fullpeak" >> "$RESULTS"
  return "$failed"
}

apply_config  # fails fast if the S3 credentials are expired
s3 cp "$PROJECT/bronze/regularite_tgv/$REG" "$WORK/one.csv" --only-show-errors
overall=0
for n in "${FACTORS[@]}"; do
  run_scale "$n" || { overall=1; echo "scale x$n failed: the larger scales are not run"; break; }
  # the quota counts finished pods (count/pods = 8): free the slots of this scale before the next one (logs are in this log)
  [ "$n" = "${FACTORS[${#FACTORS[@]}-1]}" ] || kubectl delete job "spark-scale-silver-x$n" "spark-scale-gold-x$n" --ignore-not-found
done

echo "=== summary (silver s, gold s: SPARK_SUBMIT_SECONDS/job total seen from here; peak MiB: kubectl top pod; duckdb s: yearly table only; duckdb full: run_verify.sh)"
{ row() { printf '| %-5s | %-7s | %-6s | %-11s | %-11s | %-8s | %-9s | %-6s | %-8s | %-13s | %-15s |\n' "$@"; }
  row scale rows "raw MB" "silver s" "gold s" "peak MiB" OOMKilled checks "duckdb s" "duckdb full s" "duckdb peak MiB"
  while IFS=$'\t' read -r n rows mb silver gold peak oom checks duck full fullpeak; do
    row "$n" "$rows" "$mb" "$silver" "$gold" "$peak" "$oom" "$checks" "$duck" "$full" "$fullpeak"
  done < "$RESULTS"; }
[ "$overall" -eq 0 ] || echo "SCALE TEST FAILED: see the FAILED lines above (a Job killed for memory at this size is a measured result, not a script error)"

echo "=== clean-up: delete bronze, silver and quarantine of the scaled runs (gold is kept)"
cleanup; cleanup_done=1
for n in "${FACTORS[@]}"; do
  echo "left in s3://$BUCKET/scale_x$n/:"
  s3 ls "s3://$BUCKET/scale_x$n/" --recursive --human-readable --summarize | sed -E 's/^/  /' || true
done
finish
echo "ConfigMap project-config: S3_PREFIX = $(kubectl get configmap project-config -o jsonpath='{.data.S3_PREFIX}')"
[ "$overall" -eq 0 ] || exit 1
