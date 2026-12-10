"""Bronze -> silver: typed, validated and deduplicated Parquet tables (Spark DataFrame API).

Reads the two raw CSV files of the bronze layer with an explicit schema, applies named data quality rules,
and writes:
  quarantine/regularite_tgv/            rows rejected by a blocking rule (with a dq_reason column)
  silver/regularite_tgv/                valid rows, partitioned by year, with dq_* flag columns
  silver/stations/                      stations with their 2025 passenger counts
  silver/departure_station_traffic_2025 link between TGV departure stations and the attendance file
  silver/_dq_summary/                   one CSV with the count of every rule (used in the report)

Run: src/run_pipeline.sh silver (Kubernetes Job), or spark-submit --master local[2] src/spark/silver.py
"""

import os

from common import get_spark, path
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

S, I, D = StringType(), IntegerType(), DoubleType()

# All 26 columns of the file, in file order. The names are the original ones: with enforceSchema=True
# (default) Spark applies this schema by position and ignores the header text, so the BOM that precedes
# the first header name ("﻿date") cannot break the first column.
REGULARITE_SCHEMA = StructType(
    [
        StructField(name, dtype)
        for name, dtype in [
            ("date", S), ("service", S), ("gare_depart", S), ("gare_arrivee", S), ("duree_moyenne", D),
            ("nb_train_prevu", I), ("nb_annulation", I), ("commentaire_annulation", S),
            ("nb_train_depart_retard", I), ("retard_moyen_depart", D), ("retard_moyen_tous_trains_depart", D),
            ("commentaire_retards_depart", S),
            ("nb_train_retard_arrivee", I), ("retard_moyen_arrivee", D), ("retard_moyen_tous_trains_arrivee", D),
            ("commentaires_retard_arrivee", S),
            ("nb_train_retard_sup_15", I), ("retard_moyen_trains_retard_sup15", D),
            ("nb_train_retard_sup_30", I), ("nb_train_retard_sup_60", I),
            ("prct_cause_externe", D), ("prct_cause_infra", D), ("prct_cause_gestion_trafic", D),
            ("prct_cause_materiel_roulant", D), ("prct_cause_gestion_gare", D),
            ("prct_cause_prise_en_charge_voyageurs", D),
        ]
    ]
)

FREQUENTATION_SCHEMA = StructType(
    [
        StructField("nom_gare", S), StructField("code_uic_complet", S), StructField("code_postal", S),
        StructField("direction_regionale_gares", S), StructField("segmentation_drg", S),
        StructField("segmentation_marketing", S),
        StructField("total_voyageurs_2025", D), StructField("total_voyageurs_non_voyageurs_2025", D),
    ]
)

# Same file read as text: used to count the values that fail to parse as numbers (see main)
STRING_SCHEMA = StructType([StructField(f.name, S) for f in REGULARITE_SCHEMA])
NUMERIC_COLUMNS = [f.name for f in REGULARITE_SCHEMA if f.dataType != S]

MAPPING_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "config", "station_mapping_manual.csv")


def read_csv(spark, file_path, schema):
    # multiLine: some comment fields contain line breaks inside quotes
    return spark.read.csv(
        file_path, schema=schema, sep=";", header=True, multiLine=True, quote='"', escape='"',
        encoding="UTF-8", enforceSchema=True, mode="PERMISSIVE",
    )


def normalize(col):
    """Upper case, no accents, only letters/digits separated by one space, SAINT -> ST."""
    no_accent = F.translate(F.upper(col), "ÀÂÄÇÉÈÊËÎÏÔÖÙÛÜŸ", "AAACEEEEIIOOUUUY")
    alnum = F.regexp_replace(no_accent, "[^A-Z0-9]+", " ")
    return F.trim(F.regexp_replace(alnum, "\\bSAINT\\b", "ST"))


def build_regularite(raw):
    """Rename and type the columns, add month/year/route/trains_operated."""
    return raw.select(
        F.try_to_date(F.concat(F.trim(F.col("date")), F.lit("-01")), "yyyy-MM-dd").alias("month"),
        F.col("service"),
        F.upper(F.trim("gare_depart")).alias("departure_station"),
        F.upper(F.trim("gare_arrivee")).alias("arrival_station"),
        F.col("duree_moyenne").alias("avg_duration_min"),
        F.col("nb_train_prevu").alias("trains_scheduled"),
        F.col("nb_annulation").alias("trains_cancelled"),
        F.col("nb_train_depart_retard").alias("trains_late_departure"),
        F.col("retard_moyen_depart").alias("avg_delay_departure_late_min"),
        F.col("retard_moyen_tous_trains_depart").alias("avg_delay_departure_all_min"),
        F.col("nb_train_retard_arrivee").alias("trains_late_arrival"),
        F.col("retard_moyen_arrivee").alias("avg_delay_arrival_late_min"),
        F.col("retard_moyen_tous_trains_arrivee").alias("avg_delay_arrival_all_min"),
        F.col("nb_train_retard_sup_15").alias("late_over_15"),
        F.col("retard_moyen_trains_retard_sup15").alias("avg_delay_late_over_15_min"),
        F.col("nb_train_retard_sup_30").alias("late_over_30"),
        F.col("nb_train_retard_sup_60").alias("late_over_60"),
        F.col("prct_cause_externe").alias("pct_cause_external"),
        F.col("prct_cause_infra").alias("pct_cause_infrastructure"),
        F.col("prct_cause_gestion_trafic").alias("pct_cause_traffic_management"),
        F.col("prct_cause_materiel_roulant").alias("pct_cause_rolling_stock"),
        F.col("prct_cause_gestion_gare").alias("pct_cause_station_management"),
        F.col("prct_cause_prise_en_charge_voyageurs").alias("pct_cause_passenger_handling"),
        F.col("commentaire_annulation").alias("comment_cancellations"),
        F.col("commentaire_retards_depart").alias("comment_departure_delays"),
        F.col("commentaires_retard_arrivee").alias("comment_arrival_delays"),
    ).select(
        "*",
        F.year("month").alias("year"),
        F.concat_ws(" - ", "departure_station", "arrival_station").alias("route"),
        (F.col("trains_scheduled") - F.col("trains_cancelled")).alias("trains_operated"),
    )


def main():
    spark = get_spark("project-silver")
    summary = []  # rows of the DQ summary, see below

    # ---------------------------------------------------------------- regularite
    bronze_csv = path("bronze", "regularite_tgv", "regularite-mensuelle-tgv-aqst.csv")
    # 3 bytes only: binaryFile would load the whole file into memory (Java heap OOM on the x100 scale copy)
    jpath = spark._jvm.org.apache.hadoop.fs.Path(bronze_csv)
    stream = jpath.getFileSystem(spark._jsc.hadoopConfiguration()).open(jpath)
    first_bytes = bytes(stream.read() for _ in range(3))
    stream.close()
    print("BOM check: first 3 bytes of the file =", first_bytes.hex(), "(efbbbf = UTF-8 BOM)")
    raw = read_csv(spark, bronze_csv, REGULARITE_SCHEMA).cache()
    typed = build_regularite(raw).cache()
    n_read = typed.count()
    n_bad_month = typed.filter(F.col("month").isNull()).count()
    print(f"BOM check: rows with an unparseable month = {n_bad_month} (0 means the first column is read correctly despite the BOM)")
    # summary rows: (rule, rows_read = all rows read, rows_kept = rows in silver or None, action)
    summary.append(("rows_read", n_read, None, "none"))
    summary.append(("unparseable_month", n_bad_month, None, "none expected (check of the BOM and of the date format)"))

    # Values that fail to parse: a non-empty text that becomes null once cast to its number type.
    # The file is read a second time with only text columns and the non-empty values are counted column by column.
    raw_text = read_csv(spark, bronze_csv, STRING_SCHEMA)
    non_empty = raw_text.agg(*[F.count(F.when(F.trim(F.col(c)) != "", 1)).alias(c) for c in NUMERIC_COLUMNS]).first()
    parsed = raw.agg(*[F.count(c).alias(c) for c in NUMERIC_COLUMNS]).first()
    for c in NUMERIC_COLUMNS:
        summary.append((f"parse_failures:{c}", non_empty[c] - parsed[c], None, "none expected: a non-empty text that is not a number"))

    # Blocking rules (quarantine). Each row gets the FIRST rule it breaks. A null count cannot be compared, so null
    # counts come first and have their own reason.
    null_counts = F.col("trains_scheduled").isNull() | F.col("trains_cancelled").isNull() | F.col("trains_late_arrival").isNull()
    no_train = F.col("trains_scheduled") == 0
    cancel_gt_sched = F.col("trains_cancelled") > F.col("trains_scheduled")
    late_gt_operated = F.col("trains_late_arrival") > F.col("trains_operated")
    dq_reason = (
        F.when(null_counts, "null_counts")
        .when(no_train, "no_scheduled_train")
        .when(cancel_gt_sched, "cancellations_exceed_scheduled")
        .when(late_gt_operated, "late_arrivals_exceed_operated")
    )
    flagged = typed.withColumn("dq_reason", dq_reason)

    # Non-blocking flags, kept as boolean columns in silver.
    # pct_cause_total = sum of the 6 cause percentages (a missing cause counts as 0), used by gold to normalise them.
    flagged = (
        flagged.withColumn("pct_cause_total", sum(F.coalesce(F.col(c), F.lit(0.0)) for c in [
            "pct_cause_external", "pct_cause_infrastructure", "pct_cause_traffic_management",
            "pct_cause_rolling_stock", "pct_cause_station_management", "pct_cause_passenger_handling"]))
        .withColumn("dq_causes_not_100", F.abs(F.col("pct_cause_total") - 100) > 1)
        .withColumn("dq_negative_mean_delay", F.col("avg_delay_arrival_late_min") < 0)
        .withColumn("dq_zero_duration", F.col("avg_duration_min") <= 0)
        .withColumn("dq_late15_gt_late", F.col("late_over_15") > F.col("trains_late_arrival"))
        .withColumn("dq_late60_gt_late30", F.col("late_over_60") > F.col("late_over_30"))
        .withColumn("dq_negative_late30", F.col("late_over_30") < 0)
    )

    quarantine = flagged.filter(F.col("dq_reason").isNotNull())
    quarantine.coalesce(1).write.mode("overwrite").parquet(path("quarantine", "regularite_tgv"))
    valid = flagged.filter(F.col("dq_reason").isNull()).drop("dq_reason")

    # Deduplication. The natural key of a row is (month, service, departure, arrival): the same pair of stations
    # appears once per service (National / International) and per month, so service is part of the key.
    # If a key ever appeared twice, keep the row with the most scheduled trains, then fewest cancellations,
    # then most late arrivals, then the largest mean delay (deterministic, not dependent on file order).
    key = ["month", "service", "departure_station", "arrival_station"]
    order = Window.partitionBy(*key).orderBy(
        F.col("trains_scheduled").desc(), F.col("trains_cancelled").asc(),
        F.col("trains_late_arrival").desc(), F.col("avg_delay_arrival_late_min").desc_nulls_last(),
    )
    silver = valid.withColumn("rn", F.row_number().over(order)).filter("rn = 1").drop("rn").cache()
    n_silver = silver.count()
    n_valid = valid.count()
    summary.append(("duplicate_key (month, service, departure, arrival)", n_valid - n_silver, 0, "removed (row_number, rule above)"))
    summary.append(("silver_rows_written", n_read, n_silver, "silver/regularite_tgv partitioned by year"))

    # Each rule counted on ALL rows read (a row can break several rules, so these lines can overlap) and on the rows
    # kept in silver, so that a flag is not read as if it described the final table. Quarantine rules keep 0 rows.
    quarantine_rules = {
        "null_counts (scheduled, cancelled or late arrivals is null)": null_counts,
        "no_scheduled_train (trains_scheduled = 0)": no_train,
        "cancellations_exceed_scheduled": cancel_gt_sched,
        "late_arrivals_exceed_operated": late_gt_operated,
    }
    flag_rules = {
        "dq_causes_not_100 (|sum of 6 causes - 100| > 1)": "dq_causes_not_100",
        "dq_negative_mean_delay (avg_delay_arrival_late_min < 0)": "dq_negative_mean_delay",
        "dq_zero_duration (avg_duration_min <= 0)": "dq_zero_duration",
        "dq_late15_gt_late (late_over_15 > trains_late_arrival)": "dq_late15_gt_late",
        "dq_late60_gt_late30 (late_over_60 > late_over_30)": "dq_late60_gt_late30",
        "dq_negative_late30 (late_over_30 < 0)": "dq_negative_late30",
    }
    read_counts = flagged.agg(
        F.sum(F.col("dq_reason").isNotNull().cast("int")),
        *[F.sum(cond.cast("int")) for cond in quarantine_rules.values()],
        *[F.sum(F.col(flag).cast("int")) for flag in flag_rules.values()],
    ).first()
    kept_counts = silver.agg(*[F.sum(F.col(flag).cast("int")) for flag in flag_rules.values()]).first()
    summary.append(("quarantined_rows_total (distinct rows, first rule wins)", read_counts[0], 0, "written to quarantine/regularite_tgv"))
    for i, rule in enumerate(quarantine_rules, start=1):
        summary.append((rule, read_counts[i], 0, "quarantine"))
    for i, rule in enumerate(flag_rules):
        summary.append((rule, read_counts[1 + len(quarantine_rules) + i], kept_counts[i], "kept, flag column"))
    # repartition("year") first: one file per year. Without it every year got one ~30 KiB file per shuffle
    # partition (72 files for 9 years, measured on 2026-12-08), the small files problem.
    # SILVER_FILE_LAYOUT=plain skips the repartition (only src/bench/bench_small_files.sh sets it, to measure the difference).
    layout = os.environ.get("SILVER_FILE_LAYOUT", "per_year") or "per_year"
    if layout not in ("plain", "per_year"):
        raise ValueError(f"SILVER_FILE_LAYOUT must be plain or per_year, got {layout!r}")
    to_write = silver if layout == "plain" else silver.repartition("year")
    to_write.write.mode("overwrite").partitionBy("year").parquet(path("silver", "regularite_tgv"))

    # ---------------------------------------------------------------- stations
    freq_raw = read_csv(spark, path("bronze", "frequentation_gares", "frequentation-gares.csv"), FREQUENTATION_SCHEMA)
    stations = freq_raw.select(
        F.col("nom_gare").alias("station_name"),
        normalize(F.col("nom_gare")).alias("station_name_normalized"),
        F.col("code_uic_complet").alias("uic_code"),
        F.col("code_postal").alias("postal_code"),
        F.col("direction_regionale_gares").alias("regional_direction"),
        F.col("total_voyageurs_2025").cast("long").alias("total_voyageurs_2025"),
    ).cache()
    summary.append(("stations_written", stations.count(), None, "silver/stations"))
    stations.coalesce(1).write.mode("overwrite").parquet(path("silver", "stations"))

    # ---------------------------------------------------------------- station mapping
    # Departure stations used in gold: the national departures of 2025.
    deps = (
        silver.filter((F.col("year") == 2025) & (F.col("service") == "National"))
        .select("departure_station").distinct()
        .withColumn("station_key", normalize(F.col("departure_station")))
    )

    # Manual mapping: one or several attendance stations per TGV station (their counts are summed).
    mapping = spark.read.csv("file://" + os.path.abspath(MAPPING_FILE), sep=";", header=True, encoding="UTF-8")
    unknown = mapping.join(stations, mapping.frequentation_station == stations.station_name, "left_anti")
    if unknown.count() > 0:
        unknown.show(truncate=False)
        raise ValueError("station_mapping_manual.csv names a station that is not in the attendance file")
    all_aqst = silver.select("departure_station").distinct()  # any year, any service
    unknown = mapping.join(all_aqst, mapping.aqst_station == all_aqst.departure_station, "left_anti")
    if unknown.count() > 0:
        unknown.show(truncate=False)
        raise ValueError("station_mapping_manual.csv names an aqst_station that is not a departure station of the AQST file")

    # One link (aqst_station, attendance station) per match: the manual mapping when there is one, else the match on the
    # normalized name. A mapping row for a station without 2025 national departures (PARIS VAUGIRARD) is not used.
    manual_links = (
        mapping.join(deps, mapping.aqst_station == deps.departure_station)
        .join(stations, mapping.frequentation_station == stations.station_name)
        .select("departure_station", "station_name", "total_voyageurs_2025", F.lit("manual").alias("match_method"))
    )
    auto_links = (
        deps.join(manual_links.select("departure_station").distinct(), "departure_station", "left_anti")
        .join(stations, deps.station_key == stations.station_name_normalized)
        .select("departure_station", "station_name", "total_voyageurs_2025", F.lit("auto").alias("match_method"))
    )
    links = manual_links.unionByName(auto_links).cache()

    # An attendance station counted for two different TGV stations would count its passengers twice.
    shared = links.groupBy("station_name").agg(F.countDistinct("departure_station").alias("n")).filter("n > 1")
    if shared.count() > 0:
        shared.show(truncate=False)
        raise ValueError("an attendance station is matched to several AQST departure stations")

    matched = links.groupBy("departure_station").agg(
        F.concat_ws(" + ", F.sort_array(F.collect_list("station_name"))).alias("matched_stations"),
        F.first("match_method").alias("match_method"),
        F.sum("total_voyageurs_2025").alias("total_voyageurs_2025"),
    )
    traffic = deps.join(matched, "departure_station", "left").select(
        F.col("departure_station").alias("aqst_station"),
        "matched_stations",
        F.coalesce("match_method", F.lit("unmatched")).alias("match_method"),
        "total_voyageurs_2025",
    )
    traffic.coalesce(1).write.mode("overwrite").parquet(path("silver", "departure_station_traffic_2025"))
    print("\n=== departure_station_traffic_2025")
    traffic.orderBy("match_method", "aqst_station").show(100, truncate=False)
    for method, n in traffic.groupBy("match_method").count().collect():
        summary.append((f"station_match_{method} (2025 national departure stations)", n, None, "silver/departure_station_traffic_2025"))

    # ---------------------------------------------------------------- DQ summary
    summary_df = spark.createDataFrame(
        [(r, int(n), None if k is None else int(k), a) for r, n, k, a in summary],
        "rule string, rows_read long, rows_kept_in_silver long, action string",
    )
    print("\n=== Data quality summary")
    summary_df.show(100, truncate=False)
    summary_df.coalesce(1).write.mode("overwrite").option("header", True).csv(path("silver", "_dq_summary"))
    spark.stop()


if __name__ == "__main__":
    main()
