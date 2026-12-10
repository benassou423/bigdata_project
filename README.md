# TGV punctuality: a medallion pipeline on S3 (Parquet + Iceberg) (Big Data Framework final project)

**Authors:** GARLOT Matisse, ASSOULINE Benjamin (ECE ING4, group gr03, team 6)

**Prerequisites.** Onyxia `vscode-pyspark` service (`kubectl` in its namespace, `aws`, `duckdb`, `git`), quota for one Job
at a time (2 CPU / 2000Mi), internet from the pods, the temporary S3 credentials of Onyxia exported in the shell.
Bucket: `S3_BUCKET`, else `LAB_BUCKET_NAME`, else the namespace.

**Dataset.** SNCF open data, Open Database License, first downloaded 2026-12-08 at 14:12 UTC
(manifest `bronze/_manifest.json`), downloaded again, identical (same sha256), at 17:32 UTC by the ingest Job
(`evidence/logs/01_ingest.log`), 3,123,462 bytes in total; `data/snapshot/` holds the same two files (same sha256):
- *Régularité mensuelle TGV par liaisons*, <https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/>, 2,909,048 bytes, 12,907 rows;
- *Fréquentation en gares*, <https://ressources.data.sncf.com/explore/dataset/frequentation-gares/>, 214,414 bytes, 2,998 stations.

`data/snapshot/` was uploaded to bronze on 2026-12-10 at 13:21 UTC (step `snapshot`, commit 1a795ed,
`evidence/logs/01_snapshot.log`); the final run of 14:47-15:21 UTC read it.

**Problem statement.** Between 2018 and 2025, what share of operated TGV trains arrived late each year, and which
causes dominate? Which national TGV routes were the least punctual in 2025? Are routes leaving the busiest stations
more often late?

**S3 paths** (bucket `user-b-assouline-ece`, prefix `project/`). Raw: `bronze/regularite_tgv/`,
`bronze/frequentation_gares/`, `bronze/_manifest.json`. Processed: `quarantine/regularite_tgv/`,
`silver/{regularite_tgv,stations,departure_station_traffic_2025,_dq_summary}/`,
`gold/{yearly_punctuality,routes_2025,departure_stations_2025,traffic_delay_correlation_2025}/`,
the same four gold tables as Iceberg tables in `iceberg/` (Hadoop catalog `lake`).
Auxiliary: `bench/`, `scale_x10/`, `scale_x100/` (outside the verified tables).

**Reproduction** (terminal of the service; every step is described in `src/README.md`):

```bash
git clone https://github.com/benassou423/bigdata_project.git && cd bigdata_project
# paste the "S3 Profile Detail" script of Onyxia, then export its credentials:
eval "$(aws configure export-credentials --profile default --format env)"
./src/run_pipeline.sh snapshot silver gold verify   # exact data of the report (data/snapshot/)
./src/run_pipeline.sh                                # or: live download (ingest -> silver -> gold -> verify)
./src/run_pipeline.sh facts sensitivity iceberg scale bench   # optional extras
```

`verify` must print `SNAPSHOT OK` and `VERIFICATION OK`; each step writes one log in `evidence/logs/`. Extras
(`iceberg`, `scale`, `bench`), sha256 pinning and quota tips: `src/README.md`.
Restart: every step overwrites its outputs, rerun the failed step alone (`./src/run_pipeline.sh gold verify`);
`InvalidAccessKeyId` / `ExpiredToken`: paste the S3 profile again and re-export.
Not re-run since its last change: the `scale` step (log 10 predates it; see `src/README.md`).
