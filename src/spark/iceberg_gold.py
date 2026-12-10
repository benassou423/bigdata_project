"""Gold -> Iceberg: the four gold Parquet tables rewritten as Iceberg tables (course modules 8-10, as in lab 8).

Catalog 'lake' of type hadoop (a directory in the bucket, no server), warehouse s3a://<bucket>/<prefix>/iceberg,
namespace gold: tables lake.gold.<table>. The Iceberg runtime jar is not in the image: the Job gets it through
spark-submit --packages (SPARK_PACKAGES, set by the iceberg step of run_pipeline.sh only).
For every table it prints and checks:
  - the row count of the Iceberg table equals the one of the Parquet source (fails otherwise)
  - number of data / metadata files and bytes, against the Parquet directory (physical listing of the S3 prefix)
  - the write time of the first write
  - the snapshots table after an idempotent overwrite (same rows written again = a second snapshot)
  - a time-travel read of the first snapshot (VERSION AS OF)
Idempotent: a table is dropped (PURGE) and recreated at every run.

Run: src/run_pipeline.sh iceberg (Kubernetes Job).
"""

import time

from common import BASE, get_spark, path
from pyspark.sql import functions as F

TABLES = ["yearly_punctuality", "routes_2025", "departure_stations_2025", "traffic_delay_correlation_2025"]
CATALOG_CONF = {
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lake.type": "hadoop",
    "spark.sql.catalog.lake.warehouse": f"{BASE}/iceberg",
}


def listing(spark, directory):
    """(files, bytes) of every file under a directory of S3, split into data and metadata files; hidden files are skipped."""
    jvm = spark._jvm
    root = jvm.org.apache.hadoop.fs.Path(directory)
    files = root.getFileSystem(spark._jsc.hadoopConfiguration()).listFiles(root, True)
    stats = {"data": [0, 0], "metadata": [0, 0]}
    while files.hasNext():
        f = files.next()
        name = f.getPath().getName()
        if name.startswith((".", "_")):
            continue
        kind = "metadata" if "/metadata/" in str(f.getPath()) else "data"  # Parquet source: every file counts as data
        stats[kind][0] += 1
        stats[kind][1] += f.getLen()
    return stats


def main():
    spark = get_spark("project-iceberg", CATALOG_CONF)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
    for table in TABLES:
        name = f"lake.gold.{table}"
        print(f"\n=== {name}")
        source = spark.read.parquet(path("gold", table))
        source_rows = source.count()
        spark.sql(f"DROP TABLE IF EXISTS {name} PURGE")

        start = time.time()
        source.writeTo(name).using("iceberg").create()
        write_seconds = time.time() - start
        source.writeTo(name).overwrite(F.lit(True))  # idempotent overwrite: same rows, new snapshot

        rows = spark.table(name).count()
        print(f"rows: parquet {source_rows}, iceberg {rows}, write time (first write) {write_seconds:.2f}s")
        if rows != source_rows:
            raise ValueError(f"{name}: {rows} rows in Iceberg, {source_rows} in the Parquet source")

        parquet = listing(spark, path("gold", table))["data"]
        iceberg = listing(spark, f"{BASE}/iceberg/gold/{table}")
        live = spark.sql(f"SELECT COUNT(*) AS n, SUM(file_size_in_bytes) AS b FROM {name}.files").first()
        print(f"parquet directory : {parquet[0]} files, {parquet[1]} bytes")
        print(f"iceberg data      : {iceberg['data'][0]} files, {iceberg['data'][1]} bytes on S3 "
              f"({live['n']} files, {live['b']} bytes in the current snapshot, the others belong to the first snapshot)")
        print(f"iceberg metadata  : {iceberg['metadata'][0]} files, {iceberg['metadata'][1]} bytes")

        snapshots = spark.sql(f"SELECT committed_at, snapshot_id, parent_id, operation FROM {name}.snapshots ORDER BY committed_at")
        snapshots.show(truncate=False)
        first = snapshots.filter("parent_id IS NULL").first()["snapshot_id"]  # the snapshot without parent
        old_rows = spark.sql(f"SELECT COUNT(*) FROM {name} VERSION AS OF {first}").first()[0]
        print(f"time travel: VERSION AS OF {first} (first snapshot) -> {old_rows} rows")
        if old_rows != source_rows or snapshots.count() < 2:
            raise ValueError(f"{name}: time travel returned {old_rows} rows, snapshots: {snapshots.count()}")
    print("\nICEBERG OK: 4 tables, row counts equal to the Parquet source")
    spark.stop()


if __name__ == "__main__":
    main()
