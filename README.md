# TGV punctuality lakehouse on Onyxia (Big Data Framework final project)

**Authors:** GARLOT Matisse, ASSOULINE Benjamin (ECE ING4, group gr03, team 6)

**Prerequisites.** An Onyxia `vscode-pyspark` service (image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`)
with `kubectl` rights in its namespace, the `aws` and `duckdb` CLIs (both in the image), `git`, and free quota of
2 CPU / 2000Mi of limits for the Jobs (scale other services to 0 if needed). Internet access from the pods (SNCF API,
GitHub). The temporary S3 credentials of Onyxia exported in the shell (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
`AWS_SESSION_TOKEN`); the bucket is `$KUBERNETES_NAMESPACE` unless `S3_BUCKET` is set.

**Dataset.** Two SNCF open data exports (Open Database License, attribution: SNCF Voyageurs / AQST), downloaded on
2026-12-08 at 14:13 UTC by the ingest Job (first download 13:59, same sha256), 3,123,462 bytes in total:
- *Régularité mensuelle TGV par liaisons*, <https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/>,
  2,909,048 bytes, 12,907 route-months (2018-01 to 2026-09), sha256 `ea357724…f8e5a559`.
- *Fréquentation en gares*, <https://ressources.data.sncf.com/explore/dataset/frequentation-gares/>, 214,414 bytes,
  2,998 stations (passengers 2025), sha256 `a5a18708…f1cce0347`.

**Problem statement.** Between 2018 and 2025, what share of operated TGV trains arrived late each year, and which
causes dominate? Which national TGV routes were the least punctual in 2025? Are routes leaving the busiest stations
more often late?

**S3 paths** (bucket `user-b-assouline-ece`, prefix `project/`):

| Layer | Prefix | Content |
|---|---|---|
| raw | `project/bronze/regularite_tgv/`, `project/bronze/frequentation_gares/`, `project/bronze/_manifest.json` | the CSV files as downloaded, manifest with size and sha256 |
| rejected | `project/quarantine/regularite_tgv/` | 73 rows that fail a blocking rule, with `dq_reason` |
| processed | `project/silver/regularite_tgv/` (by `year`), `project/silver/stations/`, `project/silver/departure_station_traffic_2025/`, `project/silver/_dq_summary/` | typed, validated Parquet |
| results | `project/gold/yearly_punctuality/`, `project/gold/routes_2025/`, `project/gold/departure_stations_2025/`, `project/gold/traffic_delay_correlation_2025/` | answers to the question |

**Reproduction.** In a terminal of the service:

```bash
git clone https://github.com/benassou423/bigdata_project.git && cd bigdata_project
# temporary credentials: paste the "S3 Profile Detail" script of Onyxia, then
eval "$(aws configure export-credentials --profile default --format env)"
# optional, pins today's snapshot (the ingest Job fails if the SNCF files changed):
export EXPECTED_SHA256_REGULARITE=ea35772466b6c14a601bd9618ade2fd62af6620b4a91ece529ef65ccf8e5a559
export EXPECTED_SHA256_FREQUENTATION=a5a18708a9a93f1b0ead9cc969368dd9e13b7b143855b909ac8086cf1cce0347
./src/run_pipeline.sh            # ingest -> silver -> gold -> verify, logs in evidence/logs/0N_<step>.log
./src/run_pipeline.sh bench      # optional: formats, engines and schema benchmarks (05_bench.log)
```

- `ingest`: Kubernetes Job `ingest-bronze` (`k8s/job-ingest-bronze.yaml`) downloads both files, checks size and
  sha256, uploads them and the manifest. `silver` and `gold`: Kubernetes Jobs `spark-silver` / `spark-gold`
  (`k8s/job-spark.yaml`) clone this repository at the commit you run (push first) and run `src/spark/*.py`.
  `verify`: DuckDB recomputes every gold table from the raw CSV and compares (`src/verify/`); it must print
  `SNAPSHOT OK` and `VERIFICATION OK`.
- **Restart:** every step overwrites its outputs, so a failed step is simply run again, alone
  (`./src/run_pipeline.sh gold verify`). Expired credentials (`InvalidAccessKeyId`, `ExpiredToken`): paste the S3 profile
  again and re-export; the Secret `project-s3` is rebuilt at each step. A Job stuck in `Pending`: `kubectl get events`
  (quota). `SPARK_MODE=local` runs Spark in the current shell instead of a Job.
- Expected results: `evidence/logs/`; screenshots of the run: `evidence/`; report: `report/report.pdf`.
