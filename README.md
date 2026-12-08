# TGV punctuality lakehouse on Onyxia (Big Data Framework final project)

**Authors:** GARLOT Matisse, ASSOULINE Benjamin (ECE ING4, group gr03, team 6)

**Prerequisites.** Onyxia `vscode-pyspark` service (image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`:
`kubectl` rights in the namespace, `aws`, `duckdb`, `git`); free quota for one Job at a time (2 CPU / 2000Mi of limits,
500m / 512Mi of requests); internet from the pods (SNCF API, GitHub); the temporary S3 credentials of Onyxia exported in
the shell. Bucket: `S3_BUCKET`, else `LAB_BUCKET_NAME`, else `$KUBERNETES_NAMESPACE` (`src/env.sh`).

**Dataset.** SNCF open data, Open Database License (SNCF Voyageurs / AQST), downloaded on 2026-12-08 at 14:12:39 UTC
by the ingest Job (`evidence/logs/01_ingest.log`), 3,123,462 bytes in total:
- *Régularité mensuelle TGV par liaisons*, <https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/>,
  2,909,048 bytes, 12,907 route-months (2018-01 to 2026-09), sha256 `ea357724…f8e5a559`;
- *Fréquentation en gares*, <https://ressources.data.sncf.com/explore/dataset/frequentation-gares/>, 214,414 bytes,
  2,998 stations (passengers 2025), sha256 `a5a18708…f1cce0347`.

**Problem statement.** Between 2018 and 2025, what share of operated TGV trains arrived late each year, and which
causes dominate? Which national TGV routes were the least punctual in 2025? Are routes leaving the busiest stations
more often late?

**S3 paths** (bucket `user-b-assouline-ece`). Raw: `project/bronze/{regularite_tgv,frequentation_gares}/` and
`project/bronze/_manifest.json`. Processed: `project/quarantine/regularite_tgv/` (73 rejected rows),
`project/silver/{regularite_tgv (by year),stations,departure_station_traffic_2025,_dq_summary}/`,
`project/gold/{yearly_punctuality,routes_2025,departure_stations_2025,traffic_delay_correlation_2025}/`.

**Reproduction** (terminal of the service):

```bash
git clone https://github.com/benassou423/bigdata_project.git && cd bigdata_project
# paste the "S3 Profile Detail" script of Onyxia, then:
eval "$(aws configure export-credentials --profile default --format env)"
export EXPECTED_SHA256_REGULARITE=ea35772466b6c14a601bd9618ade2fd62af6620b4a91ece529ef65ccf8e5a559      # optional: pin
export EXPECTED_SHA256_FREQUENTATION=a5a18708a9a93f1b0ead9cc969368dd9e13b7b143855b909ac8086cf1cce0347   # the snapshot
./src/run_pipeline.sh          # ingest -> silver -> gold -> verify, logs in evidence/logs/0N_<step>.log
./src/run_pipeline.sh bench    # optional benchmarks (05_bench.log)
```

- Steps: `ingest` = Kubernetes Job `ingest-bronze` (download, size and sha256 checks, upload, manifest); `silver`, `gold`
  = Kubernetes Jobs `spark-silver` / `spark-gold` running `src/spark/*.py` on the commit you run (push it first);
  `verify` = DuckDB recomputes the gold figures from the raw CSV, must print `SNAPSHOT OK` and `VERIFICATION OK`.
- Restart: every step overwrites its outputs, so rerun the failed step alone (`./src/run_pipeline.sh gold verify`).
  Expired credentials (`InvalidAccessKeyId`, `ExpiredToken`): paste the S3 profile again and re-export (the Secret
  `project-s3` is rebuilt at each step). Job `Pending`: `kubectl get events` (quota). `SPARK_MODE=local` runs Spark in
  the shell (needs more than the 2000Mi of the vscode pod).
- Outputs: logs `evidence/logs/`, screenshots `evidence/`, report `report/report.pdf`.
