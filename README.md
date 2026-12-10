# TGV punctuality: a medallion pipeline on S3 (Parquet + Iceberg)

Big Data Framework final project, ECE ING4. Report: `report/report.pdf`.

## Authors
GARLOT Matisse, ASSOULINE Benjamin (group gr03, team 6)

## Prerequisites
Onyxia service `vscode-pyspark` (with `kubectl`, `aws`, `duckdb`, `git`), room in the quota for one Job at a time (2 CPU / 2000Mi), internet access from the pods, the temporary S3 credentials of Onyxia exported in the shell. Bucket: `S3_BUCKET`, else `LAB_BUCKET_NAME`, else the namespace.

## Dataset
SNCF open data (Régularité mensuelle TGV par liaisons, Fréquentation en gares), Open Database License.
- <https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/> (2,909,048 B, 12,907 rows)
- <https://ressources.data.sncf.com/explore/dataset/frequentation-gares/> (214,414 B, 2,998 stations)

Downloaded on 2026-12-08, total size 3,123,462 B (3.12 MB); `data/snapshot/` holds the same two files (sha256 in `bronze/_manifest.json`).

## Problem statement
Between 2018 and 2025, what share of operated National TGV trains arrived late each year, and which causes dominate? Which routes were the least punctual in 2025? Are routes leaving the busiest stations more often late?

## S3 paths
Bucket `user-b-assouline-ece`, prefix `project/`.
- Raw: `bronze/regularite_tgv/`, `bronze/frequentation_gares/`, `bronze/_manifest.json`
- Processed: `quarantine/regularite_tgv/`, `silver/{regularite_tgv,stations,departure_station_traffic_2025,_dq_summary}/`, `gold/{yearly_punctuality,routes_2025,departure_stations_2025,traffic_delay_correlation_2025}/`, and the same four gold tables as Iceberg in `iceberg/`
- Side branch (not verified tables): `bench/`, `scale_x10/`, `scale_x100/`

## Reproduction
In the terminal of the service:

```bash
git clone https://github.com/benassou423/bigdata_project.git && cd bigdata_project
# paste the "S3 Profile Detail" script of Onyxia, then export its credentials:
eval "$(aws configure export-credentials --profile default --format env)"
./src/run_pipeline.sh snapshot silver gold verify   # data/snapshot/ -> bronze -> silver -> gold -> checks
./src/run_pipeline.sh                                # alternative: live download instead of the snapshot
./src/run_pipeline.sh facts sensitivity iceberg scale bench   # optional extras
```

- Success: `verify` prints `SNAPSHOT OK` and `VERIFICATION OK`; each step writes a log in `evidence/logs/`.
- Restart: every step overwrites its outputs; rerun only the failed step, e.g. `./src/run_pipeline.sh gold verify`. On `InvalidAccessKeyId` / `ExpiredToken`, paste the S3 profile again and re-export.
- Manifests are in `k8s/`; code, steps, quota tips and provenance details are in `src/README.md`.
