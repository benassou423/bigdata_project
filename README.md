# TGV punctuality: a medallion pipeline on S3

## Authors
GARLOT Matisse, ASSOULINE Benjamin (group gr03, team 6).

## Prerequisites
Onyxia `vscode-pyspark` launched with the Kubernetes role `admin` (the scripts `kubectl create` a Secret, a ConfigMap and Jobs; tools `kubectl`, `aws`, `duckdb`, `git`), a free 2 CPU / 2000Mi Job slot, exported S3 credentials (bucket: `S3_BUCKET`, else `LAB_BUCKET_NAME`, else the namespace).

## Dataset
SNCF open data (Open Database License): [Régularité mensuelle TGV par liaisons](https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/) (2,909,048 B, 12,907 rows) and [Fréquentation en gares](https://ressources.data.sncf.com/explore/dataset/frequentation-gares/) (214,414 B, 2,998 stations). Downloaded 2026-12-08, 3.12 MB in total (`data/snapshot/`).

## Problem statement
Between 2018 and 2025, what share of operated National TGV trains arrived late each year, and which causes dominate? Which routes were least punctual in 2025? Are routes from the busiest stations more often late?

## S3 paths
Bucket `user-b-assouline-ece`; prefixes are relative to `<bucket>/project/` except the auxiliary ones.
- Raw: `bronze/regularite_tgv/`, `bronze/frequentation_gares/`, `bronze/_manifest.json`
- Processed: `quarantine/regularite_tgv/`, `silver/{regularite_tgv,stations,departure_station_traffic_2025,_dq_summary}/`, `gold/{yearly_punctuality,routes_2025,departure_stations_2025,traffic_delay_correlation_2025}/`, the four gold tables again as Iceberg in `iceberg/gold/`
- Auxiliary, at the bucket root (outside `project/`): `bench/`, `scale_x1/`, `scale_x10/`, `scale_x100/`

## Reproduction
```bash
git clone https://github.com/benassou423/bigdata_project.git && cd bigdata_project
# paste the "S3 Profile Detail" script of Onyxia, then export its credentials:
eval "$(aws configure export-credentials --profile default --format env)"
./src/run_pipeline.sh snapshot silver gold verify   # pinned files: reproduces the report exactly
# live download instead (figures may differ): export the pinned sha256 to make the ingest Job check them
# (values in k8s/job-ingest-bronze.yaml; without them the Job only checks size bounds)
# export EXPECTED_SHA256_REGULARITE=ea35772466b6c14a601bd9618ade2fd62af6620b4a91ece529ef65ccf8e5a559
# export EXPECTED_SHA256_FREQUENTATION=a5a18708a9a93f1b0ead9cc969368dd9e13b7b143855b909ac8086cf1cce0347
# ./src/run_pipeline.sh ingest silver gold verify
./src/run_pipeline.sh facts sensitivity iceberg scale bench   # optional extras
```
- To keep the committed `evidence/logs/` on a rerun, prefix the command with `LOG_DIR=evidence/reproduction` (e.g. `LOG_DIR=evidence/reproduction ./src/run_pipeline.sh snapshot silver gold verify`).
- Success: `verify` prints `SNAPSHOT OK` and `VERIFICATION OK`; logs go to `LOG_DIR` (default `evidence/logs/`).
- Restart: rerun the failed step (`./src/run_pipeline.sh gold verify`); on `ExpiredToken`, repaste the S3 profile.
