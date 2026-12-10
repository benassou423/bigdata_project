# Essentials

- Bucket `user-b-assouline-ece`, prefix `project/` (bronze, quarantine, silver, gold, iceberg); `bench/` and `scale_x*/` at the bucket root.
- Steps, in order: `snapshot` (or `ingest`), `silver`, `gold`, `verify`; extras `facts sensitivity iceberg scale bench`. One log per step in `evidence/logs/`.
- Success markers: `SNAPSHOT OK` and `VERIFICATION OK` (7 CHECK lines) from `verify`; Jobs `Complete 1/1`.
- Quota: 2 CPU / 2000Mi per Job, 4 CPU / 4Gi and 8 pods in total; a finished Job still counts until deleted.

# Map of the code

```
src/
  env.sh                      bucket, S3 prefix and endpoint, MIN_TRAINS (500), DuckDB temporary S3 secret (sourced by every script)
  jobs.sh                     Kubernetes helpers: secret + ConfigMap, run/wait a Job, push check (src/ and k8s/ committed and pushed), spark_step (optional SPARK_PACKAGES)
  run_pipeline.sh             runs the steps below and keeps one log per step in evidence/logs/ (LOG_DIR to change the folder)
  show_evidence.sh NN         prints evidence screen 01..11 (banner: namespace, UTC time, commit) for the screenshots
  ingest_snapshot.sh          uploads data/snapshot/ to bronze with a manifest (source commit, downloaded_at_utc, uploaded_at_utc; step snapshot)
  spark/
    common.py                 SparkSession and S3 paths shared by the Spark scripts
    silver.py                 bronze CSV -> typed Parquet, quarantine, data quality summary, station matching
                              (rules: 4 quarantine rules, 6 kept rows with a dq_* flag column: dq_causes_not_100, dq_negative_mean_delay, dq_zero_duration,
                              dq_late15_gt_late, dq_late60_gt_late30, dq_negative_late30; the last two are left out of gold late_over_30/60)
                              (SILVER_FILE_LAYOUT=plain|per_year, default per_year: with or without repartition("year"), used by bench_small_files.sh)
    gold.py                   silver -> 4 analytical tables (Spark SQL; yearly late_over_30/60 without the flagged rows, rows_excluded_late30_60) and the traffic/delay correlation (t critical value computed from n - 2),
                              with station passengers and with the TGV trains_operated of the station (columns *_trains), each against pct_late and
                              against the uniform pct_late_over_15 of the station (columns *_over15); departure_stations_2025 has late_over_15;
                              routes_2025 also ranks the routes on trains > 15 min late (rank_over_15) and prints the comparison with rank
    iceberg_gold.py           gold Parquet -> 4 Iceberg tables (Hadoop catalog 'lake', namespace gold): v1 write, v2 DELETE, time travel to v1, v3 rollback to v1
  verify/
    run_verify.sh             snapshot sha256 check (prints the manifest source and times on one line) + DuckDB verification, exits 1 if either fails
                              (env: PROJECT_BASE_S3, SKIP_SNAPSHOT=1, DUCKDB_PEAK_FILE, DUCKDB_THREADS, DUCKDB_MEMORY_LIMIT: used by the scale step)
    verify_duckdb.sql         recomputes the gold figures from the raw CSV and compares them with Spark
    run_facts.sh              runs report_facts.sql (FACTS_LOCAL_DIR=data/snapshot to read local files, no S3)
    report_facts.sql          "FACT name = value" for the report figures that no other log shows
                              (incl. the raw rows with late_over_60 > late_over_30: 354, negative late_over_30: 43, both in 2025-01..03, two examples, and per year
                              the International rows whose late arrivals equal late_over_15)
    run_sensitivity.sh        runs route_threshold_sensitivity.sql (step sensitivity), exits 1 if the ranking differs from gold
    route_threshold_sensitivity.sql  ranking and coverage at 500 / 1,000 / 3,000 trains, check against gold/routes_2025
    run_iceberg_check.sh      DuckDB (iceberg extension) reads an Iceberg table, same rows and checksum as the Parquet table
  scale/
    run_scale.sh              scale test x1, x10 and x100 (step scale): scaled bronze, real silver and gold Jobs (timed, peak memory, OOMKilled), DuckDB checks
                              (gold against project, yearly table, full verification with peak memory), clean-up
    scale_csv.py              the bronze CSV replicated N times (N = 1: a plain copy), ' #k' on the arrival station of copy k (distinct dedup keys)
    scale_checks.sql          gold of scale_xN against gold of project: totals N x, N x 104 routes, silver rows N x, correlation
    scale_duckdb.sql          DuckDB recomputes the yearly table from the raw xN CSV (timed), compared with the Spark gold table
  bench/
    bench_formats.sh          CSV against Parquet size (only .csv / .parquet keys counted, number of files printed)
    bench_engines.sh          Spark silver+gold against DuckDB (yearly table, and full verification), median of 3, in s3://<bucket>/bench
    bench_schema.py           inferSchema against explicit schema (Spark Job)
    bench_small_files.sh      silver with SILVER_FILE_LAYOUT=plain then per_year (Jobs spark-silver-plain / spark-silver-peryear, deleted after use): objects, bytes, times
    duckdb_pipeline.sql       DuckDB version of the pipeline used by bench_engines.sh
  config/
    station_mapping_manual.csv  manual links between AQST stations and attendance stations
k8s/
  configmap-project.yaml      bucket, endpoint, source URLs, optional pinned sha256
  job-ingest-bronze.yaml      Job: download, checks, upload to bronze, manifest
  job-spark.yaml              Job template for the Spark steps: silver, gold, bench-schema, iceberg, scale-silver-xN, scale-gold-xN (clones the pushed commit)
  (configmap-project.yaml: placeholders __S3_BUCKET__, __S3_PREFIX__, __AWS_S3_ENDPOINT__ (also in AWS_ENDPOINT_URL)... filled by apply_config)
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
| `bench`    benchmarks (formats, engines, schema, small files) | `evidence/logs/05_bench.log`    | no |
| `facts`    figures of the report      | `evidence/logs/07_facts.log`    | no |
| `sensitivity` route ranking at 3 thresholds | `evidence/logs/08_sensitivity.log` | no |
| `iceberg`  gold as Iceberg tables + DuckDB read | `evidence/logs/09_iceberg.log` | no |
| `scale`    1x, 10x and 100x data volume test | `evidence/logs/10_scale.log` | no |

`evidence/logs/06_alternatives.log` is a hand-assembled record of measurements taken on 2026-12-08 (not a scripted step) for the alternatives table of the report; the commands below repeat them.
Its small-files row now comes from log 05: `bench` runs `src/bench/bench_small_files.sh` (silver with and without
`repartition("year")` on `bench/`, objects, bytes and times of each, two `small files:` lines). Commands behind the other sections
of the hand-made log, to repeat them in a terminal of the service (reconstructed from the log, not a script):

```bash
# 1. memory of the vscode pod: cgroup limit and current use, biggest processes
cat /sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.current        # cgroup v2 (v1: memory/memory.limit_in_bytes, memory.usage_in_bytes)
ps -eo rss,comm --sort=-rss | head -6
# 2. Spark inside the pod (expect "Killed" at the end: out of memory with a 512m driver)
SPARK_MODE=local ./src/run_pipeline.sh silver
# 3. limits of the services stopped for the quota (CPU_LIMIT, MEM_LIMIT, REPLICAS)
kubectl get deploy,statefulset -o custom-columns='NAME:.metadata.name,REPLICAS:.spec.replicas,CPU_LIMIT:.spec.template.spec.containers[0].resources.limits.cpu,MEM_LIMIT:.spec.template.spec.containers[0].resources.limits.memory'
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
The last line, `top5_unchanged_at_1000`, checks the report statement that the five
least punctual routes are the same at 1,000 trains as at 500 (`true` on the snapshot).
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

## Two measures of traffic

`traffic_delay_correlation_2025` correlates `pct_late` with the station passengers (all trains of the station, suburban ones
included: columns `pearson`, `spearman`...) and with the TGV-only `trains_operated` of the departure station
(`pearson_trains`, `t_pearson_trains`, `significant_5pct_pearson_trains`, `spearman_trains`, `t_spearman_trains`,
`significant_5pct_spearman_trains`), same stations, same t critical value. `gold.py` prints both on two lines (`correlation passengers`,
`correlation TGV trains`), `verify_duckdb.sql` recomputes all of them (check `traffic_delay_correlation_2025`).
On the snapshot (49 stations, t critical 2.0117): passengers Pearson -0.1780 (t -1.24), Spearman -0.039 (t -0.27);
TGV trains Pearson -0.1783 (t -1.24), Spearman -0.082 (t -0.56); none significant at 5%.

The station `pct_late` mixes the 5, 10 and 15-minute AQST thresholds (hubs serve long trips). The same four correlations are
therefore also computed against `pct_late_over_15` (late_over_15 summed per departure station like the late arrivals, columns
`pearson_over15`, `t_pearson_over15`, `spearman_over15`..., `pearson_trains_over15`...; `gold.py` prints them on two more lines
`correlation ..., late>15`, Pearson with 4 decimals, and `show_evidence.sh 04` shows them): passengers Pearson -0.1558
(t -1.08), Spearman 0.029 (t 0.20); TGV trains Pearson -0.0985 (t -0.68), Spearman -0.010 (t -0.07); none significant either.
`departure_stations_2025` has `late_over_15` and `pct_late_over_15`, compared by `verify_duckdb.sql`.
`verify_duckdb.sql` also compares, from the raw file, `routes_2025.avg_delay_late_trains_min` and the yearly
`late_over_15`, `late_over_30`, `late_over_60` and `complete_year`.

## Iceberg and scale steps

`iceberg` passes the Iceberg runtime jar (`SPARK_PACKAGES`) to its Job only and
writes the tables under `s3://<bucket>/project/iceberg/gold/<table>`. If the
DuckDB `iceberg` extension cannot be installed, the DuckDB read prints
`SKIPPED` and the step still succeeds.
Per table: v1 = full write; v2 = a real `DELETE` (`year = 2026` on the yearly table, `rank > 100` on the routes, one station
on the stations, the single row of the correlation table); the count after the delete is smaller, `VERSION AS OF` v1 still
returns the original count; v3 = `CALL lake.system.rollback_to_snapshot(v1)` restores the table, whose count equals the
Parquet source again (all asserted, `snapshots` and `history` tables printed). A rollback adds no snapshot: it writes a new
`vN.metadata.json` whose current snapshot is v1 again and moves `version-hint.text`, which is what DuckDB's `iceberg_scan` reads,
so `run_iceberg_check.sh` still sees the restored table (same rows and checksum as the Parquet table).

## Uniform-threshold ranking

AQST counts a train as late from 5, 10 or 15 minutes depending on the trip length, so the official
`rank` of `gold/routes_2025` compares routes with different thresholds. `routes_2025` therefore also
holds `late_over_15`, `pct_late_over_15` and `rank_over_15` (same tie rule as `rank`), and `gold.py`
prints one line: how many of the official top 10 stay in the top 10 under the uniform 15-minute
threshold, and the Spearman correlation between `rank` and `rank_over_15` (average ranks for ties).
The overlap is counted on the base routes only (no ` #k` arrival suffix of `scale_csv.py`), ranked again among
themselves: the scale copies tie with their base route, so on all rows the top 10 would only hold tied copies
of the first rank. It gives 6 of 10 at 1x, x10 and x100; `gold.py` asserts, when there is no suffixed route, 10 routes in the base top 10 and an
overlap between 0 and 10. The Spearman stays on all rows.
`verify_duckdb.sql` recomputes the three columns from the raw file (check `routes_2025`, which also compares
`avg_delay_late_trains_min` with a tolerance of 0.05) and prints the same figures on a `UNIFORM15` line.
On the snapshot: 6 of 10 stay, Spearman 0.684 over 104 routes.

## Scale step

`scale` (about 20 to 35 minutes, needs `silver gold` of the current commit first) runs the real
silver and gold Jobs at x1, x10 and x100 on `s3://<bucket>/scale_x1/`, `scale_x10/` and `scale_x100/` (bucket root,
`S3_PREFIX=scale_xN` in the ConfigMap, restored to `project` at the end). x1 is the project bronze copied through the same
`scale_csv.py` with N=1, so that the 1x row (time, peak memory, DuckDB) is measured like the others. Copy k of the 12,907 rows
gets ` #k` on the arrival station (k >= 1): silver deduplicates on (month, service, departure,
arrival) and only matches departure stations with the attendance file, so every row survives and
`routes_2025` has N x 104 routes. Per scale it prints the Job times (`SPARK_SUBMIT_SECONDS` and total),
the peak of `kubectl top pod` (sampled every 5 s) and whether the pod was OOMKilled, then DuckDB checks
the gold tables against `project/` (totals exactly N times), recomputes the yearly table from the
raw file (timed, `duckdb s`) and runs the FULL verification of the project on the gold of that scale:
`run_verify.sh` with `PROJECT_BASE_S3=s3://<bucket>/scale_xN`, `SKIP_SNAPSHOT=1` (no manifest in a scaled copy), 2 threads and a
700 MB limit. All seven CHECKs recompute from the raw xN file and compare with `scale_xN/gold`, so none assumes 1x (the
correlation at x10 and x100 has 50 stations instead of 49: both sides apply the 500-train threshold to N x trains). Its wall time and the
peak resident memory of the DuckDB process (python3 `resource`, `RUSAGE_CHILDREN`, same unit on macOS and Linux after conversion)
are the summary columns `duckdb full s` and `duckdb peak MiB`. The `silver s` and `gold s` columns read `SPARK_SUBMIT_SECONDS/job total`.
The Jobs of x1 and x10 are deleted before the next scale (the quota counts finished pods), those of x100 stay for the screenshot.
Bronze, silver and quarantine of the copies are deleted, gold stays. If a Job fails
(for example silver at x100 out of memory) the step prints the results measured so far and the reason, cleans
up and exits 1; `SCALE_JOB_TIMEOUT` (seconds, default 3600) is the wait per Job.
At x10 and x100 the correlation is not identical to 1x: the stations keep their traffic but N times
their trains, so a station with fewer than 500 trains at 1x passes the 500-train threshold (n 49 -> 50 on the snapshot).
`scale_checks.sql` recomputes the expected value with that rule and compares it with the gold Job.

## Steps in detail

- `ingest`: Kubernetes Job (download, size and sha256 checks, upload to bronze, manifest). `silver` and `gold`:
  Kubernetes Jobs running `src/spark/*.py` at the current commit (push it first). `verify`: DuckDB recomputes the
  gold figures from the raw CSV and must print `SNAPSHOT OK`, the `UNIFORM15` line (ranking re-checked at one
  15-minute threshold) and `VERIFICATION OK`.
- `snapshot` uploads `data/snapshot/` to bronze with the same manifest. With `ingest`, the SNCF export may have new
  months: pin the files with `EXPECTED_SHA256_REGULARITE` / `EXPECTED_SHA256_FREQUENTATION` (values in
  `k8s/job-ingest-bronze.yaml`).
- `iceberg`: Spark Job writing the 4 gold tables as Iceberg tables (jar from Maven Central), then DuckDB reads one with
  `iceberg_scan`. `scale`: x1, x10 and x100 tests (real silver and gold Jobs and DuckDB checks, scaled inputs deleted
  afterwards, gold of `scale_x1/`, `scale_x10/` and `scale_x100/` kept). `bench` works in `bench/` (bucket root), never in the
  verified tables.
- Quota: it counts finished pods too (`count/pods`). `Pending` Job: `kubectl get events`; `kubectl delete job <name>`
  frees a slot. Expired S3 credentials (`InvalidAccessKeyId` / `ExpiredToken`): paste the S3 profile again.
- Provenance: logs 01_snapshot, 02-05 and 07-10 and screenshots 02-11 come from one run at commit bb54c6d, 2026-12-10, 19:03-19:35 UTC, in the order bench, snapshot, silver, gold, verify, sensitivity, iceberg, scale, facts. Screenshot 01 and log 01_ingest are the live ingest Job of 2026-12-08 (commit 5a93f6c), same sha256.
- `evidence/logs/06_alternatives.log` was assembled by hand from runs of 2026-12-08 at older commits (45a2618, 4b62b75); its pod memory figure (1,006,346,240 B used by code-server in the 2000Mi VS Code pod) is the basis of the DuckDB limit stated in the report (x100 is the practical limit in that pod).
- The service must be launched with the Kubernetes role `admin`: the scripts `kubectl create` the Secret, the ConfigMap and the Jobs.
- Download time: the bronze manifest used by the final run says `downloaded_at_utc 2026-12-08T14:12:39Z` (first download,
  hard-coded in `ingest_snapshot.sh`, which also writes `source` (short commit) and `uploaded_at_utc`; `run_verify.sh` prints the three on one line); the ingest Job of log 01 downloaded the same bytes again at
  17:32:12 UTC (same sha256). `data/snapshot/` contains the two CSV files only, no manifest file.

## Reproduction in a second namespace

On 2026-12-10, 17:28-17:31 UTC, the second team member reran the pipeline from this README in his own
namespace and bucket (`user-m-garlot-ece`, commit `46566b1`), logs kept apart from `evidence/logs/`:

```bash
LOG_DIR=evidence/reproduction ./src/run_pipeline.sh snapshot silver gold verify sensitivity
```

Result: `SNAPSHOT OK`, the same 73 quarantined rows, 7 CHECK lines and `VERIFICATION OK`, `104|0`,
`RANKING CHECK OK` and `top5_unchanged_at_1000 = true` (silver 73.69 s, gold 62.64 s of spark-submit).
Logs: `evidence/reproduction/`.

## Details left out of the 4-page report

Figures that are true but secondary, with their source:

- Raw files: manifest `downloaded_at_utc` 2026-12-08T14:12:39Z (snapshot in `data/snapshot/`); the ingest Job re-downloaded them at 17:32 UTC the same day with the same sha256 (`evidence/logs/01_ingest.log`, `evidence/01_*.jpg`); the final run of 2026-12-10 uploaded the snapshot at 19:16:27 UTC (`01_snapshot.log`).
- Final run at commit bb54c6d (2026-12-10): `spark-silver` 77.83 s, `spark-gold` 69.18 s (spark-submit), `spark-iceberg` 76.95 s (`02_silver.log`, `03_gold.log`, `09_iceberg.log`). Iceberg first-write times: 5.35 s (yearly), 2.50 s (routes), 1.96 s (stations), 2.01 s (correlation).
- Iceberg bytes per table, data / metadata: yearly 7,985 / 15,960; routes 7,462 / 14,672; stations 5,035 / 14,457; correlation 8,092 / 17,387 (total 28,574 / 62,476); Parquet gold directories 8,088 + 9,878 + 5,811 + 7,954 = 31,731 B (`09_iceberg.log`).
- Delay-bucket flags: `dq_late60_gt_late30` 354 rows and `dq_negative_late30` 43 rows, all 2025-01 to 03 (`07_facts.log`, `02_silver.log`); gold `rows_excluded_late30_60` is 354 for 2025 (314 National, 40 International, `03_gold.log`).
- 2026 series break: 12 National rows with cause shares not summing to 100; station management share 9.0 % in January-April against 26.3 % in May-September; April 2021 had 11,611 cancelled trains (`07_facts.log`).
- Station mapping: the mapping file lists 14 stations, `PARIS VAUGIRARD` has no National departure in 2025 (`07_facts.log`).
