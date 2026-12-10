# TGV punctuality: a medallion pipeline on S3 (Parquet + Iceberg) (Big Data Framework final project)

**Authors:** GARLOT Matisse, ASSOULINE Benjamin (ECE ING4, group gr03, team 6)

**Prerequisites.** Onyxia `vscode-pyspark` service (`kubectl` rights in its namespace, `aws`, `duckdb`, `git`), free quota
for one Job at a time (limits 2 CPU / 2000Mi, requests 500m / 512Mi), internet from the pods (SNCF API, GitHub), the
temporary S3 credentials of Onyxia exported in the shell. Bucket: `S3_BUCKET`, else `LAB_BUCKET_NAME`, else the namespace.

**Dataset.** SNCF open data, Open Database License, downloaded on 2026-12-08 at 17:32:12 UTC by the ingest Job
(`evidence/logs/01_ingest.log`, same sha256 as the first download at 14:12:39), 3,123,462 bytes, copy in `data/snapshot/`
(the final run of 2026-12-10 re-uploaded this copy with the `snapshot` step, `evidence/logs/01_snapshot.log`, same sha256):
- *Régularité mensuelle TGV par liaisons* (SNCF Voyageurs / AQST),
  <https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/>, 2,909,048 bytes, 12,907 rows (month × service × route);
- *Fréquentation en gares* (SNCF Gares & Connexions),
  <https://ressources.data.sncf.com/explore/dataset/frequentation-gares/>, 214,414 bytes, 2,998 stations.

**Problem statement.** Between 2018 and 2025, what share of operated TGV trains arrived late each year, and which
causes dominate? Which national TGV routes were the least punctual in 2025? Are routes leaving the busiest stations
more often late?

**S3 paths** (bucket `user-b-assouline-ece`, prefix `project/`). Raw: `bronze/regularite_tgv/`,
`bronze/frequentation_gares/`, `bronze/_manifest.json`. Processed: `quarantine/regularite_tgv/`,
`silver/{regularite_tgv,stations,departure_station_traffic_2025,_dq_summary}/`,
`gold/{yearly_punctuality,routes_2025,departure_stations_2025,traffic_delay_correlation_2025}/`, the same four
tables as Iceberg tables in `iceberg/` (Hadoop catalog `lake`). Outside the verified tables: `bench/` (benchmark copy of
bronze and its outputs, bucket root) and `scale_x10/`, `scale_x100/` (scale tests: real silver and gold Jobs on a scaled copy of bronze, gold kept, the rest deleted after the run).

**Reproduction** (terminal of the service; code map in `src/README.md`):

```bash
git clone https://github.com/benassou423/bigdata_project.git && cd bigdata_project
# paste the "S3 Profile Detail" script of Onyxia, then export its credentials:
eval "$(aws configure export-credentials --profile default --format env)"
./src/run_pipeline.sh snapshot silver gold verify   # exact data of the report (data/snapshot/)
./src/run_pipeline.sh                                # or: live download (ingest -> silver -> gold -> verify)
./src/run_pipeline.sh facts sensitivity iceberg scale bench   # optional: report figures, threshold sensitivity, Iceberg, x10/x100, benchmarks
```

- Steps: `ingest` = Kubernetes Job (download, size and sha256 checks, upload to bronze, manifest); `silver`, `gold` =
  Kubernetes Jobs running `src/spark/*.py` at the current commit (push it first); `verify` = DuckDB recomputes the gold
  figures from the raw CSV and must print `SNAPSHOT OK` and `VERIFICATION OK`. One log per step in `evidence/logs/`.
- `iceberg` = Spark Job writing the 4 gold tables as Iceberg tables (jar from Maven Central), then DuckDB reads one with `iceberg_scan`; `scale` = x10 and x100 tests (real silver and gold Jobs + DuckDB checks, inputs deleted afterwards); `bench` works in `bench/`, never in the verified tables.
- `snapshot` uploads `data/snapshot/` to bronze with the same manifest; with `ingest`, the SNCF export may have new months:
  pin it with `EXPECTED_SHA256_REGULARITE` / `EXPECTED_SHA256_FREQUENTATION` (values in `k8s/job-ingest-bronze.yaml`).
- Restart: every step overwrites its outputs, rerun the failed step alone (`./src/run_pipeline.sh gold verify`).
  `InvalidAccessKeyId` / `ExpiredToken`: paste the S3 profile again and re-export. Job `Pending`: `kubectl get events`.
