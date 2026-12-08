"""Silver -> gold: the four analytical tables that answer the research question (Spark SQL).

  gold/yearly_punctuality               share of late trains per year and service, with cause shares
  gold/routes_2025                      national routes of 2025 ranked from least to most punctual
  gold/departure_stations_2025          national departure stations of 2025 with their passenger counts
  gold/traffic_delay_correlation_2025   Pearson and Spearman correlation between traffic and pct_late, with a t-test

Definitions: a late train is one counted in nb_train_retard_arrivee (late arrival) in the SNCF file;
pct_late = 100 * late arrivals / operated trains, operated = scheduled - cancelled.

Run: src/run_pipeline.sh gold (Kubernetes Job), or spark-submit --master local[2] src/spark/gold.py
"""

from common import get_spark, path

MIN_TRAINS = 500  # a route or a station needs 500 operated trains in 2025 (about 1.4 per day) to be ranked: below, pct_late is too noisy
T_CRITICAL_5PCT = 2.01  # two-sided 5% threshold of Student's t for about 48 degrees of freedom (n = 50 stations); n is close to 50, so a constant is enough


def save(df, name):
    print(f"\n=== gold/{name}")
    df.show(60, truncate=False)
    df.coalesce(1).write.mode("overwrite").parquet(path("gold", name))


def main():
    spark = get_spark("project-gold")
    spark.read.parquet(path("silver", "regularite_tgv")).createOrReplaceTempView("regularite")
    spark.read.parquet(path("silver", "departure_station_traffic_2025")).createOrReplaceTempView("departure_traffic")

    # Per year and service, plus an 'All' service. complete_year is false for a year with fewer than 12 months.
    # Cause shares: each row's six cause percentages are first divided by their sum (pct_cause_total, computed in
    # silver), because the six percentages of a row do not always add up to 100 (the 2018 shares added up to 97.1%).
    # They are then weighted by the late arrivals of the row. Rows whose causes are all empty (total 0) are left out
    # of both the numerator and the denominator, so the six shares of a year add up to 100.
    yearly = spark.sql("""
        WITH measures AS (
            SELECT year, month, service, trains_scheduled, trains_cancelled, trains_operated, trains_late_arrival,
                   late_over_15, late_over_30, late_over_60,
                   IF(pct_cause_total > 0, trains_late_arrival, 0) AS late_with_causes,
                   IF(pct_cause_total > 0, COALESCE(pct_cause_external, 0) / pct_cause_total, 0) AS w_external,
                   IF(pct_cause_total > 0, COALESCE(pct_cause_infrastructure, 0) / pct_cause_total, 0) AS w_infrastructure,
                   IF(pct_cause_total > 0, COALESCE(pct_cause_traffic_management, 0) / pct_cause_total, 0) AS w_traffic_management,
                   IF(pct_cause_total > 0, COALESCE(pct_cause_rolling_stock, 0) / pct_cause_total, 0) AS w_rolling_stock,
                   IF(pct_cause_total > 0, COALESCE(pct_cause_station_management, 0) / pct_cause_total, 0) AS w_station_management,
                   IF(pct_cause_total > 0, COALESCE(pct_cause_passenger_handling, 0) / pct_cause_total, 0) AS w_passenger_handling
            FROM regularite
        ), all_services AS (
            SELECT * FROM measures
            UNION ALL
            SELECT year, month, 'All' AS service, trains_scheduled, trains_cancelled, trains_operated, trains_late_arrival,
                   late_over_15, late_over_30, late_over_60, late_with_causes,
                   w_external, w_infrastructure, w_traffic_management, w_rolling_stock, w_station_management, w_passenger_handling
            FROM measures
        )
        SELECT year, service,
               COUNT(DISTINCT month) = 12 AS complete_year,
               SUM(trains_scheduled) AS trains_scheduled,
               SUM(trains_operated) AS trains_operated,
               SUM(trains_late_arrival) AS late_arrivals,
               ROUND(100.0 * SUM(trains_late_arrival) / NULLIF(SUM(trains_operated), 0), 2) AS pct_late,
               SUM(trains_cancelled) AS cancellations,
               ROUND(100.0 * SUM(trains_cancelled) / NULLIF(SUM(trains_scheduled), 0), 2) AS pct_cancelled,
               SUM(late_over_15) AS late_over_15, SUM(late_over_30) AS late_over_30, SUM(late_over_60) AS late_over_60,
               ROUND(100.0 * SUM(w_external * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_external,
               ROUND(100.0 * SUM(w_infrastructure * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_infrastructure,
               ROUND(100.0 * SUM(w_traffic_management * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_traffic_management,
               ROUND(100.0 * SUM(w_rolling_stock * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_rolling_stock,
               ROUND(100.0 * SUM(w_station_management * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_station_management,
               ROUND(100.0 * SUM(w_passenger_handling * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_passenger_handling
        FROM all_services
        GROUP BY year, service
        ORDER BY service, year
    """)
    save(yearly, "yearly_punctuality")

    routes = spark.sql(f"""
        WITH per_route AS (
            SELECT route, departure_station, arrival_station,
                   SUM(trains_operated) AS trains_operated,
                   SUM(trains_late_arrival) AS late_arrivals,
                   100.0 * SUM(trains_late_arrival) / SUM(trains_operated) AS pct_late,
                   SUM(avg_delay_arrival_late_min * trains_late_arrival) / NULLIF(SUM(trains_late_arrival), 0) AS avg_delay_late_trains_min
            FROM regularite
            WHERE year = 2025 AND service = 'National'
            GROUP BY route, departure_station, arrival_station
            HAVING SUM(trains_operated) >= {MIN_TRAINS}
        )
        SELECT RANK() OVER (ORDER BY pct_late DESC) AS rank, route, departure_station, arrival_station,
               trains_operated, late_arrivals, ROUND(pct_late, 2) AS pct_late,
               ROUND(avg_delay_late_trains_min, 1) AS avg_delay_late_trains_min
        FROM per_route
        ORDER BY rank
    """)
    save(routes, "routes_2025")

    # Unrounded statistics per departure station; the correlation below uses them, the saved table is rounded.
    spark.sql("""
        SELECT r.departure_station,
               SUM(r.trains_operated) AS trains_operated,
               SUM(r.trains_late_arrival) AS late_arrivals,
               100.0 * SUM(r.trains_late_arrival) / SUM(r.trains_operated) AS pct_late,
               FIRST(t.total_voyageurs_2025) AS total_voyageurs_2025,
               FIRST(t.match_method) AS match_method,
               FIRST(t.matched_stations) AS matched_stations
        FROM regularite r
        LEFT JOIN departure_traffic t ON r.departure_station = t.aqst_station
        WHERE r.year = 2025 AND r.service = 'National'
        GROUP BY r.departure_station
    """).createOrReplaceTempView("station_stats")
    stations = spark.sql("""
        SELECT departure_station, trains_operated, late_arrivals, ROUND(pct_late, 2) AS pct_late,
               total_voyageurs_2025, match_method, matched_stations
        FROM station_stats
        ORDER BY pct_late DESC
    """)
    save(stations, "departure_stations_2025")

    # Stations with at least MIN_TRAINS operated trains and a known traffic. Spearman = Pearson on ranks; tied values
    # get the average of their ranks. t = r * sqrt((n - 2) / (1 - r^2)) tests r = 0; |t| above T_CRITICAL_5PCT means
    # significant at 5%. Only the displayed columns are rounded.
    correlation = spark.sql(f"""
        WITH matched AS (
            SELECT total_voyageurs_2025 AS traffic, pct_late
            FROM station_stats
            WHERE match_method <> 'unmatched' AND total_voyageurs_2025 IS NOT NULL AND trains_operated >= {MIN_TRAINS}
        ), ranked AS (
            SELECT traffic, pct_late,
                   RANK() OVER (ORDER BY traffic) + (COUNT(*) OVER (PARTITION BY traffic) - 1) / 2.0 AS rank_traffic,
                   RANK() OVER (ORDER BY pct_late) + (COUNT(*) OVER (PARTITION BY pct_late) - 1) / 2.0 AS rank_late
            FROM matched
        ), coefficients AS (
            SELECT COUNT(*) AS n,
                   CORR(traffic, pct_late) AS pearson,
                   CORR(LN(traffic), pct_late) AS pearson_log_traffic,
                   CORR(rank_traffic, rank_late) AS spearman
            FROM ranked
        ), tests AS (
            SELECT *, pearson * SQRT((n - 2) / (1 - pearson * pearson)) AS t_pearson,
                      spearman * SQRT((n - 2) / (1 - spearman * spearman)) AS t_spearman
            FROM coefficients
        )
        SELECT n AS n_stations,
               ROUND(pearson, 3) AS pearson, ROUND(t_pearson, 2) AS t_pearson,
               ABS(t_pearson) > {T_CRITICAL_5PCT} AS significant_5pct_pearson,
               ROUND(spearman, 3) AS spearman, ROUND(t_spearman, 2) AS t_spearman,
               ABS(t_spearman) > {T_CRITICAL_5PCT} AS significant_5pct_spearman,
               ROUND(pearson_log_traffic, 3) AS pearson_log_traffic
        FROM tests
    """)
    save(correlation, "traffic_delay_correlation_2025")
    spark.stop()


if __name__ == "__main__":
    main()
