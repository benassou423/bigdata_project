"""Gold -> Iceberg: the four gold Parquet tables rewritten as Iceberg tables (course modules 8-10, as in lab 8).

Catalog 'lake' of type hadoop (a directory in the bucket, no server), warehouse s3a://<bucket>/<prefix>/iceberg,
namespace gold: tables lake.gold.<table>. The Iceberg runtime jar is not in the image: the Job gets it through
spark-submit --packages (SPARK_PACKAGES, set by the iceberg step of run_pipeline.sh only).
For every table it prints and checks:
  - the row count of the Iceberg table equals the one of the Parquet source (fails otherwise)
  - number of data / metadata files and bytes, against the Parquet directory (physical listing of the S3 prefix)
  - the write time of the first write
  - time travel that proves something, per table: v1 = full write; v2 = a real DELETE (rows removed, count printed);
    VERSION AS OF v1 returns the original count; v3 = CALL lake.system.rollback_to_snapshot(v1) restores the table, whose
    count equals the Parquet source again (all asserted); the snapshots and history tables are printed
Idempotent: a table is dropped (PURGE) and recreated at every run.

Run: src/run_pipeline.sh iceberg (Kubernetes Job).
"""

import time

from common import BASE, get_spark, path
from pyspark.sql import functions as F

# table -> DELETE predicate of v2 (deterministic subset; the correlation table has one row, the DELETE empties it)
DELETES = {
    "yearly_punctuality": "year = 2026",
    "routes_2025": "rank > 100",
    "departure_stations_2025": None,  # one station, the first by name: built from the data in main()
    "traffic_delay_correlation_2025": "n_stations > 0",
}
TABLES = list(DELETES)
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

        rows = spark.table(name).count()
        print(f"rows: parquet {source_rows}, iceberg {rows}, write time (first write) {write_seconds:.2f}s")
        if rows != source_rows:
            raise ValueError(f"{name}: {rows} rows in Iceberg, {source_rows} in the Parquet source")
        v1 = spark.sql(f"SELECT snapshot_id FROM {name}.snapshots WHERE parent_id IS NULL").first()[0]  # v1: the snapshot without parent

        parquet = listing(spark, path("gold", table))["data"]
        iceberg = listing(spark, f"{BASE}/iceberg/gold/{table}")
        live = spark.sql(f"SELECT COUNT(*) AS n, SUM(file_size_in_bytes) AS b FROM {name}.files").first()
        print(f"parquet directory : {parquet[0]} files, {parquet[1]} bytes")
        print(f"iceberg data      : {iceberg['data'][0]} files, {iceberg['data'][1]} bytes on S3 "
              f"({live['n']} files, {live['b']} bytes in the current snapshot)")
        print(f"iceberg metadata  : {iceberg['metadata'][0]} files, {iceberg['metadata'][1]} bytes")

        # v2: a real change; v1 must stay readable; v3: rollback to v1 gives back the Parquet content
        predicate = shown = DELETES[table]
        if predicate is None:
            station = source.agg(F.min("departure_station")).first()[0].replace("'", "''")
            predicate, shown = f"departure_station = '{station}'", "1 station"
        spark.sql(f"DELETE FROM {name} WHERE {predicate}")
        v2_rows = spark.table(name).count()
        old_rows = spark.sql(f"SELECT COUNT(*) FROM {name} VERSION AS OF {v1}").first()[0]
        spark.sql(f"CALL lake.system.rollback_to_snapshot('{name}', {v1})")
        v3_rows = spark.table(name).count()
        print(f"time travel: v2 DELETE {shown}: {v2_rows} rows | VERSION AS OF v1 ({v1}): {old_rows} rows | v3 rollback to v1: {v3_rows} rows")
        if not v2_rows < source_rows or old_rows != source_rows or v3_rows != source_rows:
            raise ValueError(f"{name}: expected v2 < {source_rows}, v1 = v3 = {source_rows}; got v2 {v2_rows}, v1 {old_rows}, v3 {v3_rows}")
        spark.sql(f"SELECT committed_at, snapshot_id, parent_id, operation FROM {name}.snapshots ORDER BY committed_at").show(truncate=False)
        spark.sql(f"SELECT made_current_at, snapshot_id, is_current_ancestor FROM {name}.history ORDER BY made_current_at").show(truncate=False)
    print("\nICEBERG OK: 4 tables, DELETE then time travel then rollback, row counts equal to the Parquet source")
    spark.stop()


if __name__ == "__main__":
    main()
