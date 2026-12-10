"""Scale test: the yearly totals of the regularite file replicated 100 times (the report's "if the data were 100x larger").

Input : <prefix>/scale_x100/bronze/regularite_tgv/  the bronze CSV with its header once and its body 100 times (src/scale/run_scale.sh)
Output: <prefix>/scale_x100/gold_yearly/             yearly trains operated and late arrivals of the 100x file (small, kept)
It reads the file with the SAME schema and options as silver.py (silver.read_csv, REGULARITE_SCHEMA) and applies the blocking
rules of silver (no null count, scheduled > 0, cancelled <= scheduled, late <= operated) before summing.
The same aggregation runs on the 1x bronze file in this script, so the rule is identical, and the Job fails unless every yearly
total of the 100x file is exactly 100 times the 1x one. The 1x totals are also compared with gold/yearly_punctuality (service All).

Run: src/run_pipeline.sh scale (uploads the 100x file, then runs this script as a Kubernetes Job).
"""

import time

from common import get_spark, path
from pyspark.sql import functions as F
from silver import REGULARITE_SCHEMA, read_csv

FACTOR = 100


def yearly(spark, csv_path):
    """{year: (rows read, trains operated, late arrivals)} computed from a CSV path (file or directory)."""
    c = F.col
    operated = c("nb_train_prevu") - c("nb_annulation")
    ok = (c("nb_train_prevu") > 0) & (c("nb_annulation") <= c("nb_train_prevu")) & (c("nb_train_retard_arrivee") <= operated)
    rows = (
        read_csv(spark, csv_path, REGULARITE_SCHEMA)
        .groupBy(F.substring(F.trim(c("date")), 1, 4).cast("int").alias("year"))
        .agg(
            F.count(F.lit(1)).alias("rows_read"),
            F.sum(F.when(ok, operated)).alias("trains_operated"),
            F.sum(F.when(ok, c("nb_train_retard_arrivee"))).alias("late_arrivals"),
        )
        .collect()
    )
    return {r["year"]: (r["rows_read"], r["trains_operated"], r["late_arrivals"]) for r in rows}


def main():
    spark = get_spark("project-scale-x100")

    start = time.time()
    one = yearly(spark, path("bronze", "regularite_tgv", "regularite-mensuelle-tgv-aqst.csv"))
    one_seconds = time.time() - start

    start = time.time()
    big = yearly(spark, path("scale_x100", "bronze", "regularite_tgv"))
    big_seconds = time.time() - start

    print(f"input rows: 1x = {sum(v[0] for v in one.values())}, {FACTOR}x = {sum(v[0] for v in big.values())}")
    print(f"time: 1x {one_seconds:.2f}s, {FACTOR}x {big_seconds:.2f}s (read + aggregate, JVM already started)")
    print("year | trains_operated 1x | trains_operated 100x | late_arrivals 100x")
    for year in sorted(big, key=lambda y: (y is None, y)):
        print(f"{year} | {one[year][1]} | {big[year][1]} | {big[year][2]}")

    spark.createDataFrame(
        [(y, v[1], v[2]) for y, v in sorted(big.items(), key=lambda kv: (kv[0] is None, kv[0]))],
        "year int, trains_operated long, late_arrivals long",
    ).coalesce(1).write.mode("overwrite").parquet(path("scale_x100", "gold_yearly"))

    gold = {r["year"]: (r["trains_operated"], r["late_arrivals"]) for r in
            spark.read.parquet(path("gold", "yearly_punctuality")).filter("service = 'All'").collect()}
    one_vs_gold = {y: v[1:] for y, v in one.items()} == gold
    print("1x equals gold/yearly_punctuality (All):", one_vs_gold)
    if not one_vs_gold:
        raise ValueError("the 1x totals differ from gold/yearly_punctuality (service All)")

    wrong = [y for y in set(one) | set(big) if y not in one or y not in big or big[y] != tuple(FACTOR * x for x in one[y])]
    if wrong:
        raise ValueError(f"the {FACTOR}x totals are not exactly {FACTOR}x the 1x totals for the years {sorted(wrong, key=str)}")
    print(f"SCALE CHECK OK: every yearly total of the {FACTOR}x file is exactly {FACTOR} times the 1x total")
    spark.stop()


if __name__ == "__main__":
    main()
