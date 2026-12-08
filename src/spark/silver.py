"""Bronze -> silver: typed, validated and deduplicated Parquet tables (Spark DataFrame API).

Reads the two raw CSV files of the bronze layer with an explicit schema, applies named data quality rules,
and writes:
  quarantine/regularite_tgv/            rows rejected by a blocking rule (with a dq_reason column)
  silver/regularite_tgv/                valid rows, partitioned by year, with dq_* flag columns
  silver/stations/                      stations with their 2025 passenger counts
  silver/departure_station_traffic_2025 link between TGV departure stations and the attendance file
  silver/_dq_summary/                   one CSV with the count of every rule (used in the report)

Run: spark-submit --driver-memory 512m --master local[2] src/spark/silver.py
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

CAUSE_COLUMNS = [
    "prct_cause_externe", "prct_cause_infra", "prct_cause_gestion_trafic",
    "prct_cause_materiel_roulant", "prct_cause_gestion_gare", "prct_cause_prise_en_charge_voyageurs",
]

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
    summary = []  # rows of the DQ summary: (rule, rows_affected, action)

    # ---------------------------------------------------------------- regularite
    bronze_csv = path("bronze", "regularite_tgv", "regularite-mensuelle-tgv-aqst.csv")
    first_bytes = bytes(spark.read.format("binaryFile").load(bronze_csv).first()["content"][:3])
    print("BOM check: first 3 bytes of the file =", first_bytes.hex(), "(efbbbf = UTF-8 BOM)")
    raw = read_csv(spark, bronze_csv, REGULARITE_SCHEMA).cache()
    typed = build_regularite(raw).cache()
    n_read = typed.count()
    n_bad_month = typed.filter(F.col("month").isNull()).count()
    print(f"BOM check: rows with an unparseable month = {n_bad_month} (0 means the first column is read correctly despite the BOM)")
    summary.append(("rows_read", n_read, "none"))
    summary.append(("unparseable_month", n_bad_month, "none expected (check of the BOM and of the date format)"))

    # Blocking rules (quarantine). Each row gets the FIRST rule it breaks.
    no_train = F.col("trains_scheduled").isNull() | (F.col("trains_scheduled") == 0)
    cancel_gt_sched = F.col("trains_cancelled") > F.col("trains_scheduled")
    late_gt_operated = F.col("trains_late_arrival") > F.col("trains_operated")
    dq_reason = (
        F.when(no_train, "no_scheduled_train")
        .when(cancel_gt_sched, "cancellations_exceed_scheduled")
        .when(late_gt_operated, "late_arrivals_exceed_operated")
    )
    flagged = typed.withColumn("dq_reason", dq_reason)

    # Non-blocking flags, kept as boolean columns in silver
    cause_sum = sum(F.coalesce(F.col(c), F.lit(0.0)) for c in [
        "pct_cause_external", "pct_cause_infrastructure", "pct_cause_traffic_management",
        "pct_cause_rolling_stock", "pct_cause_station_management", "pct_cause_passenger_handling"])
    flagged = (
        flagged.withColumn("dq_causes_not_100", F.abs(cause_sum - 100) > 1)
        .withColumn("dq_negative_mean_delay", F.col("avg_delay_arrival_late_min") < 0)
        .withColumn("dq_zero_duration", F.col("avg_duration_min") <= 0)
    )

    # Counts of each rule over ALL rows read: a row can break several rules, so the lines can overlap
    counts = flagged.agg(
        F.sum(no_train.cast("int")), F.sum(cancel_gt_sched.cast("int")), F.sum(late_gt_operated.cast("int")),
        F.sum(F.col("dq_reason").isNotNull().cast("int")),
        F.sum(F.col("dq_causes_not_100").cast("int")), F.sum(F.col("dq_negative_mean_delay").cast("int")),
        F.sum(F.col("dq_zero_duration").cast("int")),
    ).first()
    summary += [
        ("no_scheduled_train (trains_scheduled null or 0)", counts[0], "quarantine"),
        ("cancellations_exceed_scheduled", counts[1], "quarantine"),
        ("late_arrivals_exceed_operated", counts[2], "quarantine"),
        ("quarantined_rows_total (distinct rows, first rule wins)", counts[3], "written to quarantine/regularite_tgv"),
        ("dq_causes_not_100 (|sum of 6 causes - 100| > 1)", counts[4], "kept, flag column"),
        ("dq_negative_mean_delay (avg_delay_arrival_late_min < 0)", counts[5], "kept, flag column"),
        ("dq_zero_duration (avg_duration_min <= 0)", counts[6], "kept, flag column"),
    ]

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
    summary.append(("duplicate_key (month, service, departure, arrival)", n_valid - n_silver, "removed (row_number, rule above)"))
    summary.append(("silver_rows_written", n_silver, "silver/regularite_tgv partitioned by year"))
    silver.write.mode("overwrite").partitionBy("year").parquet(path("silver", "regularite_tgv"))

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
    summary.append(("stations_written", stations.count(), "silver/stations"))
    stations.write.mode("overwrite").parquet(path("silver", "stations"))

    # ---------------------------------------------------------------- station mapping
    deps = silver.select("departure_station").distinct().withColumn("station_key", normalize(F.col("departure_station")))

    # Manual mapping: one or several attendance stations per TGV station, counts summed.
    mapping = spark.read.csv("file://" + os.path.abspath(MAPPING_FILE), sep=";", header=True, encoding="UTF-8")
    unknown = mapping.join(stations, mapping.frequentation_station == stations.station_name, "left_anti")
    if unknown.count() > 0:
        unknown.show(truncate=False)
        raise ValueError("station_mapping_manual.csv names a station that is not in the attendance file")
    manual = (
        mapping.join(stations, mapping.frequentation_station == stations.station_name)
        .groupBy(F.col("aqst_station").alias("departure_station"))
        .agg(F.concat_ws(" + ", F.sort_array(F.collect_list("station_name"))).alias("manual_names"),
             F.sum("total_voyageurs_2025").alias("manual_total"))
    )
    # Automatic match on the normalized name.
    auto = stations.groupBy(F.col("station_name_normalized").alias("station_key")).agg(
        F.concat_ws(" + ", F.sort_array(F.collect_list("station_name"))).alias("auto_names"),
        F.sum("total_voyageurs_2025").alias("auto_total"))

    traffic = (
        deps.join(manual, "departure_station", "left").join(auto, "station_key", "left")
        .select(
            F.col("departure_station").alias("aqst_station"),
            F.coalesce("manual_names", "auto_names").alias("matched_stations"),
            F.when(F.col("manual_names").isNotNull(), "manual")
            .when(F.col("auto_names").isNotNull(), "auto").otherwise("unmatched").alias("match_method"),
            F.coalesce("manual_total", "auto_total").alias("total_voyageurs_2025"),
        )
    )
    traffic.coalesce(1).write.mode("overwrite").parquet(path("silver", "departure_station_traffic_2025"))
    print("\n=== departure_station_traffic_2025")
    traffic.orderBy("match_method", "aqst_station").show(100, truncate=False)
    for method, n in traffic.groupBy("match_method").count().collect():
        summary.append((f"station_match_{method} (departure stations)", n, "silver/departure_station_traffic_2025"))

    # ---------------------------------------------------------------- DQ summary
    summary_df = spark.createDataFrame([(r, int(n), a) for r, n, a in summary], ["rule", "rows_affected", "action"])
    print("\n=== Data quality summary")
    summary_df.show(100, truncate=False)
    summary_df.coalesce(1).write.mode("overwrite").option("header", True).csv(path("silver", "_dq_summary"))
    spark.stop()


if __name__ == "__main__":
    main()
