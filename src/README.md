# Map of the code

```
src/
  env.sh                      bucket, S3 prefix and endpoint, DuckDB temporary S3 secret (sourced by every script)
  jobs.sh                     Kubernetes helpers: secret + ConfigMap, run/wait a Job, push check, spark_step
  run_pipeline.sh             runs the steps below and keeps one log per step in evidence/logs/
  show_evidence.sh NN         prints evidence screen 01..08 (banner: namespace, UTC time, commit) for the screenshots
  ingest_snapshot.sh          uploads data/snapshot/ to bronze with a manifest (step snapshot)
  spark/
    common.py                 SparkSession and S3 paths shared by the Spark scripts
    silver.py                 bronze CSV -> typed Parquet, quarantine, data quality summary, station matching
    gold.py                   silver -> 4 analytical tables (Spark SQL) and the traffic/delay correlation
  verify/
    run_verify.sh             snapshot sha256 check + DuckDB verification, exits 1 if either fails
    verify_duckdb.sql         recomputes the gold figures from the raw CSV and compares them with Spark
    run_facts.sh              runs report_facts.sql (FACTS_LOCAL_DIR=data/snapshot to read local files, no S3)
    report_facts.sql          "FACT name = value" for the report figures that no other log shows
  bench/
    bench_formats.sh          CSV against Parquet size
    bench_engines.sh          Spark silver+gold against a reduced DuckDB yearly table (median of 3)
    bench_schema.py           inferSchema against explicit schema (Spark Job)
    duckdb_pipeline.sql       DuckDB version of the pipeline used by bench_engines.sh
  config/
    station_mapping_manual.csv  manual links between AQST stations and attendance stations
k8s/
  configmap-project.yaml      bucket, endpoint, source URLs, optional pinned sha256
  job-ingest-bronze.yaml      Job: download, checks, upload to bronze, manifest
  job-spark.yaml              Job template for the Spark steps (clones the pushed commit)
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

`evidence/logs/06_alternatives.log` holds measurements taken by hand for the alternatives table of the report.

## Sensitivity of the 2025 national route ranking

From the repository root in an Onyxia terminal with S3 access, run the
following after producing the Silver and Gold tables.

```bash
source src/env.sh
(
  set -e -o pipefail
  (
    duckdb_secret_sql
    printf "SET VARIABLE base = '%s';\n" "$BASE"
    cat src/verify/route_threshold_sensitivity.sql
  ) | duckdb -init /dev/null -bail -header -list
)
```

At the 500-train threshold, expect 104 routes, zero differences from Spark
Gold and `RANKING CHECK OK`. The output then gives the coverage and the five
least punctual eligible routes at each threshold (500, 1,000 and 3,000).
Coverage is the share of operated national TGV trains in Silver for 2025
that belong to the eligible routes.
See [evidence 09](../evidence/09_route_threshold_sensitivity.jpg).
