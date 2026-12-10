# TGV punctuality: a medallion pipeline on S3 (Parquet + Iceberg)

## Authors
GARLOT Matisse, ASSOULINE Benjamin (group gr03, team 6).

## Prerequisites
Onyxia `vscode-pyspark` service (`kubectl`, `aws`, `duckdb`, `git`), a free Job slot (2 CPU / 2000Mi), S3 credentials exported; bucket `S3_BUCKET`, else `LAB_BUCKET_NAME`, else the namespace.

## Dataset
SNCF open data, Open Database License: [Régularité mensuelle TGV par liaisons](https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/) (2,909,048 B, 12,907 rows) and [Fréquentation en gares](https://ressources.data.sncf.com/explore/dataset/frequentation-gares/) (214,414 B, 2,998 stations). Downloaded 2026-12-08 (snapshot 14:12 UTC; the ingest Job's re-download at 17:32 UTC gave the same sha256), total 3.12 MB (`data/snapshot/`).

## Problem statement
Between 2018 and 2025, what share of operated National TGV trains arrived late each year, and which causes dominate? Which routes were the least punctual in 2025? Are routes leaving the busiest stations more often late?

## S3 paths
Bucket `user-b-assouline-ece`, prefix `project/`:
- Raw: `bronze/regularite_tgv/`, `bronze/frequentation_gares/`, `bronze/_manifest.json`
- Processed: `quarantine/regularite_tgv/`, `silver/{regularite_tgv,stations,departure_station_traffic_2025,_dq_summary}/`, `gold/{yearly_punctuality,routes_2025,departure_stations_2025,traffic_delay_correlation_2025}/`, same four gold tables as Iceberg in `iceberg/gold/`
- Auxiliary, at the bucket root: `bench/`, `scale_x1/`, `scale_x10/`, `scale_x100/`

## Reproduction
```bash
git clone https://github.com/benassou423/bigdata_project.git && cd bigdata_project
# paste the "S3 Profile Detail" script of Onyxia, then export its credentials:
eval "$(aws configure export-credentials --profile default --format env)"
./src/run_pipeline.sh snapshot silver gold verify   # data/snapshot/ -> bronze -> silver -> gold -> checks
./src/run_pipeline.sh facts sensitivity iceberg scale bench   # optional extras
```
- Success: `verify` prints `SNAPSHOT OK` and `VERIFICATION OK`; each step logs to `evidence/logs/`.
- Restart: rerun the failed step (`./src/run_pipeline.sh gold verify`; steps overwrite their outputs); on `ExpiredToken`, paste the S3 profile again. Report: `report/report.pdf`; details in `src/README.md`.
