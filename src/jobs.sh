# Kubernetes helpers shared by run_pipeline.sh and bench/bench_engines.sh (source it from the repository root).
# Needs kubectl, git and the S3 credentials exported in the shell.
source src/env.sh

# Secret (temporary S3 credentials, rebuilt at every run, kubectl does not print them) and ConfigMap (bucket...).
apply_config() {
  # Fail fast if the credentials of the shell are expired: the Jobs would otherwise fail later with a 403.
  aws --endpoint-url "https://$AWS_S3_ENDPOINT" s3 ls "s3://$BUCKET/" >/dev/null || {
    echo "S3 credentials of this shell are invalid or expired: paste the S3 profile of Onyxia again, then"
    echo '  eval "$(aws configure export-credentials --profile default --format env)"'
    return 1
  }
  kubectl create secret generic project-s3 \
    --from-literal=AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:?not set}" \
    --from-literal=AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:?not set}" \
    --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" \
    --dry-run=client -o yaml | kubectl apply -f -
  sed -e "s|__S3_BUCKET__|$BUCKET|" -e "s|__S3_PREFIX__|$S3_PREFIX|" -e "s|__MIN_TRAINS__|$MIN_TRAINS|" -e "s|__AWS_S3_ENDPOINT__|$AWS_S3_ENDPOINT|g" -e "s|__SILVER_FILE_LAYOUT__|${SILVER_FILE_LAYOUT:-per_year}|" \
      -e "s|__EXPECTED_SHA256_REGULARITE__|${EXPECTED_SHA256_REGULARITE:-}|" \
      -e "s|__EXPECTED_SHA256_FREQUENTATION__|${EXPECTED_SHA256_FREQUENTATION:-}|" \
      k8s/configmap-project.yaml | kubectl apply -f -
}

# wait_job NAME TIMEOUT_SECONDS: returns 0 when the Job succeeded, 1 when it failed or the timeout is reached
wait_job() {
  local job="$1" timeout="$2" waited=0 ok failed
  while [ "$waited" -lt "$timeout" ]; do
    ok=$(kubectl get job "$job" -o jsonpath='{.status.succeeded}')
    failed=$(kubectl get job "$job" -o jsonpath='{.status.failed}')
    [ "${ok:-0}" -ge 1 ] && return 0
    [ "${failed:-0}" -ge 1 ] && return 1
    sleep 5; waited=$((waited + 5))
  done
  echo "timeout: job $job not finished after ${timeout}s"; return 1
}

# run_job NAME TIMEOUT_SECONDS: waits for the Job, prints the image id (reproducibility) and the logs, keeps the status
run_job() {
  local status=0
  wait_job "$1" "$2" || status=$?
  echo "image id: $(kubectl get pods -l job-name="$1" -o jsonpath='{.items[0].status.containerStatuses[0].imageID}')"
  kubectl logs "job/$1" || true
  [ "$status" -eq 0 ] || echo "job $1 failed"
  return "$status"
}

# The Spark Job clones the repository from GitHub and the Jobs apply the manifests of k8s/ from the working tree:
# refuse to run code or manifests that are not committed and pushed.
check_pushed() {
  if [ -n "$(git status --porcelain src k8s)" ]; then
    echo "uncommitted changes in src/ or k8s/: commit and push first, the Spark Job clones GitHub"; return 1
  fi
  git fetch --quiet origin
  if [ -z "$(git branch -r --contains HEAD)" ]; then
    echo "HEAD $(git rev-parse --short HEAD) is not on GitHub: push first"; return 1
  fi
}

# SPARK_MODE=local runs spark-submit in the current shell (needs a machine with enough memory, not the vscode pod).
# It prints the same SPARK_SUBMIT_SECONDS line as the Job.
spark_local() {
  local start end
  start=$(date +%s.%N)
  spark-submit --driver-memory "${DRIVER_MEMORY:-512m}" --master local[2] \
    ${SPARK_PACKAGES:+--packages "$SPARK_PACKAGES"} \
    --conf spark.sql.session.timeZone=UTC --conf spark.ui.showConsoleProgress=false "$1"
  end=$(date +%s.%N)
  awk -v s="$start" -v e="$end" 'BEGIN {printf "SPARK_SUBMIT_SECONDS=%.2f\n", e - s}'
}

# spark_step NAME SCRIPT: runs a Spark script as the Kubernetes Job spark-NAME (k8s/job-spark.yaml)
# SPARK_PACKAGES (optional, comma separated Maven coordinates) is given to spark-submit --packages: only the iceberg step sets it.
# SPARK_JOB_TIMEOUT (optional, seconds, default 900) is how long to wait for the Job: only src/scale/run_scale.sh raises it.
spark_step() {
  if [ "${SPARK_MODE:-job}" = local ]; then spark_local "$2"; return; fi
  check_pushed || return 1
  apply_config || return 1
  # git@github.com:x/y.git -> https://github.com/x/y.git (the pod has no ssh key)
  local url
  url="$(git remote get-url origin | sed -E -e 's|^git@([^:]+):|https://\1/|' -e 's|^ssh://git@|https://|')"
  kubectl delete job "spark-$1" --ignore-not-found
  sed -e "s|__STEP__|$1|g" -e "s|__SPARK_SCRIPT__|$2|" -e "s|__GIT_REF__|$(git rev-parse HEAD)|" \
      -e "s|__GIT_URL__|$url|" -e "s|__SPARK_PACKAGES__|${SPARK_PACKAGES:-}|" \
    k8s/job-spark.yaml | kubectl apply -f -
  run_job "spark-$1" "${SPARK_JOB_TIMEOUT:-900}"  # the image is large: the first pull can take minutes; the scale step allows longer
}
