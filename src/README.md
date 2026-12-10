# Map of the code

```
src/
  env.sh                      bucket, S3 prefix and endpoint, MIN_TRAINS (500), DuckDB temporary S3 secret (sourced by every script)
  jobs.sh                     Kubernetes helpers: secret + ConfigMap, run/wait a Job, push check (src/ and k8s/ committed and pushed), spark_step (optional SPARK_PACKAGES)
  run_pipeline.sh             runs the steps below and keeps one log per step in evidence/logs/
  show_evidence.sh NN         prints evidence screen 01..11 (banner: namespace, UTC time, commit) for the screenshots
  ingest_snapshot.sh          uploads data/snapshot/ to bronze with a manifest (step snapshot)
  spark/
    common.py                 SparkSession and S3 paths shared by the Spark scripts
    silver.py                 bronze CSV -> typed Parquet, quarantine, data quality summary, station matching
    gold.py                   silver -> 4 analytical tables (Spark SQL) and the traffic/delay correlation (t critical value computed from n - 2);
                              routes_2025 also ranks the routes on trains > 15 min late (rank_over_15) and prints the comparison with rank
    iceberg_gold.py           gold Parquet -> 4 Iceberg tables (Hadoop catalog 'lake', namespace gold), snapshots, time travel
  verify/
    run_verify.sh             snapshot sha256 check + DuckDB verification, exits 1 if either fails
    verify_duckdb.sql         recomputes the gold figures from the raw CSV and compares them with Spark
    run_facts.sh              runs report_facts.sql (FACTS_LOCAL_DIR=data/snapshot to read local files, no S3)
    report_facts.sql          "FACT name = value" for the report figures that no other log shows
    run_sensitivity.sh        runs route_threshold_sensitivity.sql (step sensitivity), exits 1 if the ranking differs from gold
    route_threshold_sensitivity.sql  ranking and coverage at 500 / 1,000 / 3,000 trains, check against gold/routes_2025
    run_iceberg_check.sh      DuckDB (iceberg extension) reads an Iceberg table, same rows and checksum as the Parquet table
  scale/
    run_scale.sh              scale test x10 and x100 (step scale): scaled bronze, real silver and gold Jobs (timed, peak memory, OOMKilled), DuckDB checks, clean-up
    scale_csv.py              the bronze CSV replicated N times, ' #k' on the arrival station of copy k (distinct dedup keys)
    scale_checks.sql          gold of scale_xN against gold of project: totals N x, N x 104 routes, silver rows N x, correlation
    scale_duckdb.sql          DuckDB recomputes the yearly table from the raw xN CSV (timed), compared with the Spark gold table
  bench/
    bench_formats.sh          CSV against Parquet size
    bench_engines.sh          Spark silver+gold against DuckDB (yearly table, and full verification), median of 3, in s3://<bucket>/bench
    bench_schema.py           inferSchema against explicit schema (Spark Job)
    duckdb_pipeline.sql       DuckDB version of the pipeline used by bench_engines.sh
  config/
    station_mapping_manual.csv  manual links between AQST stations and attendance stations
k8s/
  configmap-project.yaml      bucket, endpoint, source URLs, optional pinned sha256
  job-ingest-bronze.yaml      Job: download, checks, upload to bronze, manifest
  job-spark.yaml              Job template for the Spark steps: silver, gold, bench-schema, iceberg, scale-silver-xN, scale-gold-xN (clones the pushed commit)
data/
  snapshot/                   the two raw files of the report (sha256 in k8s/job-ingest-bronze.yaml)
```

| Step (`./src/run_pipeline.sh <step>`) | Log                           | Default |
|---------------------------------------|-------------------------------|---------|
| `ingest`   download into bronze       | `evidence/logs/01_ingest.log`   | yes |
| `snapshot` upload `data/snapshot/` (if the live export changed) | `evidence/logs/01_snapshot.log` | no |
| `silver`   Spark Job                  | `evidence/logs/02_silver.log`   | yes |
| `gold`     Spark Job                  | `evidence/logs/03_gold.log`     | yes |
| `verify`   DuckDB verification        | `evidence/logs/04_verify.log`   | yes |
| `bench`    benchmarks                 | `evidence/logs/05_bench.log`    | no |
| `facts`    figures of the report      | `evidence/logs/07_facts.log`    | no |
| `sensitivity` route ranking at 3 thresholds | `evidence/logs/08_sensitivity.log` | no |
| `iceberg`  gold as Iceberg tables + DuckDB read | `evidence/logs/09_iceberg.log` | no |
| `scale`    10x and 100x data volume test | `evidence/logs/10_scale.log` | no |

`evidence/logs/06_alternatives.log` holds measurements taken by hand (no script) for the alternatives table of the report.
Commands behind its sections, to repeat them in a terminal of the service (reconstructed from the log, not a script):

```bash
# 1. memory of the vscode pod: cgroup limit and current use, biggest processes
cat /sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.current        # cgroup v2 (v1: memory/memory.limit_in_bytes, memory.usage_in_bytes)
ps -eo rss,comm --sort=-rss | head -6
# 2. Spark inside the pod (expect "Killed" at the end: out of memory with a 512m driver)
SPARK_MODE=local ./src/run_pipeline.sh silver
# 3. limits of the services stopped for the quota (CPU_LIMIT, MEM_LIMIT, REPLICAS)
kubectl get deploy,statefulset -o custom-columns='NAME:.metadata.name,REPLICAS:.spec.replicas,CPU_LIMIT:.spec.template.spec.containers[0].resources.limits.cpu,MEM_LIMIT:.spec.template.spec.containers[0].resources.limits.memory'
# 4-5. small-files comparison: silver and gold at commit 45a2618 (plain partitionBy("year")), then at the current commit.
#    The 2026-12-08 run wrote to project/ and restored it with the current commit; to leave project/ alone, work in bench/:
aws --endpoint-url "https://$AWS_S3_ENDPOINT" s3 sync "s3://$S3_BUCKET/project/bronze" "s3://$S3_BUCKET/bench/bronze"
git worktree add /tmp/old 45a2618 && (cd /tmp/old && S3_PREFIX=bench ./src/run_pipeline.sh silver gold verify)   # the commit must be pushed
aws --endpoint-url "https://$AWS_S3_ENDPOINT" s3 ls "s3://$S3_BUCKET/bench/silver/regularite_tgv/" --recursive --summarize | tail -2
S3_PREFIX=bench ./src/run_pipeline.sh silver gold verify                                                          # current commit (9 files)
```

## Sensitivity of the 2025 national route ranking

Run it after producing the Silver and Gold tables, from the repository root in
an Onyxia terminal with S3 access:

```bash
./src/run_pipeline.sh sensitivity      # log: evidence/logs/08_sensitivity.log
```

At the 500-train threshold, expect as many routes as `gold/routes_2025` (104 on
the snapshot), zero differences from Spark Gold and `RANKING CHECK OK`. The
output then gives the coverage and the five least punctual eligible routes at
each threshold (500, 1,000 and 3,000). Coverage is the share of operated
national TGV trains in Silver for 2025 that belong to the eligible routes.
See [evidence 09](../evidence/09_route_threshold_sensitivity.jpg)
(`./src/show_evidence.sh 09`).

## Threshold and critical value

`MIN_TRAINS` (500 by default, `src/env.sh`) is the ranking threshold of
`gold.py` (environment, ConfigMap in the Jobs), of `verify_duckdb.sql` and of the check of
`route_threshold_sensitivity.sql` (variable `min_trains`, set by the runner scripts). The
coverage comparison of the `sensitivity` step always uses the fixed thresholds 500, 1,000 and
3,000. `gold.py` computes the
two-sided 5% Student t critical value for n - 2 degrees of freedom (scipy if the
image has it, else a pure Python inverse, checked at 47 degrees of freedom) and
stores it in the column `t_critical_5pct` of `traffic_delay_correlation_2025`;
`verify_duckdb.sql` compares the significance flags with it and checks that it
lies in [1.96, 2.2].

## Iceberg and scale steps

`iceberg` passes the Iceberg runtime jar (`SPARK_PACKAGES`) to its Job only and
writes the tables under `s3://<bucket>/project/iceberg/gold/<table>`. If the
DuckDB `iceberg` extension cannot be installed, the DuckDB read prints
`SKIPPED` and the step still succeeds.

## Uniform-threshold ranking

AQST counts a train as late from 5, 10 or 15 minutes depending on the trip length, so the official
`rank` of `gold/routes_2025` compares routes with different thresholds. `routes_2025` therefore also
holds `late_over_15`, `pct_late_over_15` and `rank_over_15` (same tie rule as `rank`), and `gold.py`
prints one line: how many of the official top 10 stay in the top 10 under the uniform 15-minute
threshold, and the Spearman correlation between `rank` and `rank_over_15` (average ranks for ties).
`verify_duckdb.sql` recomputes the three columns from the raw file (check `routes_2025`) and prints the
same figures on a `UNIFORM15` line. On the snapshot: 6 of 10 stay, Spearman 0.684 over 104 routes.

## Scale step

`scale` (about 15 to 30 minutes, needs `silver gold` of the current commit first) runs the real
silver and gold Jobs at x10 and x100 on `s3://<bucket>/scale_x10/` and `scale_x100/` (bucket root,
`S3_PREFIX=scale_xN` in the ConfigMap, restored to `project` at the end). Copy k of the 12,907 rows
gets ` #k` on the arrival station (k >= 1): silver deduplicates on (month, service, departure,
arrival) and only matches departure stations with the attendance file, so every row survives and
`routes_2025` has N x 104 routes. Per scale it prints the Job times (`SPARK_SUBMIT_SECONDS` and total),
the peak of `kubectl top pod` (sampled every 5 s) and whether the pod was OOMKilled, then DuckDB checks
the gold tables against `project/` (totals exactly N times) and recomputes the yearly table from the
raw file (timed). Bronze, silver and quarantine of the copies are deleted, gold stays. If a Job fails
(for example silver at x100 out of memory) the step prints the x10 results and the reason, cleans up
and exits 1; `SCALE_JOB_TIMEOUT` (seconds, default 3600) is the wait per Job.
At x10 and x100 the correlation is not identical to 1x: the stations keep their traffic but N times
their trains, so a station with fewer than 500 trains at 1x passes the 500-train threshold (n 49 -> 50 on the snapshot).
`scale_checks.sql` recomputes the expected value with that rule and compares it with the gold Job.
