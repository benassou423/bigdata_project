"""Schema benchmark: reading the raw regularite CSV with inferSchema=True against an explicit schema.

Prints the time of both options (median of 3 runs of a full count) and the schema Spark infers, to show that
whether the first column name carries the BOM, and which type Spark guesses for the 'date' column (months like 2018-01).

Run: src/run_pipeline.sh bench (Kubernetes Job), or spark-submit --master local[2] src/bench/bench_schema.py
"""

import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark"))
from common import get_spark, path  # noqa: E402
from silver import REGULARITE_SCHEMA  # noqa: E402

CSV = path("bronze", "regularite_tgv", "regularite-mensuelle-tgv-aqst.csv")
OPTIONS = dict(sep=";", header=True, multiLine=True, quote='"', escape='"', encoding="UTF-8")


def median_seconds(make_df, runs=3):
    times = []
    for _ in range(runs):
        start = time.perf_counter()
        n = make_df().count()
        times.append(time.perf_counter() - start)
    return statistics.median(times), n


def main():
    spark = get_spark("project-bench-schema")

    inferred = spark.read.csv(CSV, inferSchema=True, **OPTIONS)
    print("\n=== Inferred schema (inferSchema=True)")
    print("first column name:", repr(inferred.columns[0]), "(contains the BOM if it starts with \\ufeff)")
    for name, dtype in inferred.dtypes:
        print(f"  {name!r:45} {dtype}")
    print("\n'date' inferred as:", inferred.dtypes[0][1], "(the explicit schema keeps the text '2018-01' and silver.py builds the month date)")
    inferred.select("date").limit(2).show()

    t_infer, n1 = median_seconds(lambda: spark.read.csv(CSV, inferSchema=True, **OPTIONS))
    t_explicit, n2 = median_seconds(lambda: spark.read.csv(CSV, schema=REGULARITE_SCHEMA, **OPTIONS))
    print(f"\ninferSchema=True : {t_infer:.2f}s median of 3 (rows: {n1}), reads the file twice (one pass to infer, one to load)")
    print(f"explicit schema  : {t_explicit:.2f}s median of 3 (rows: {n2})")
    print(f"speed-up: {t_infer / t_explicit:.1f}x")
    spark.stop()


if __name__ == "__main__":
    main()
