"""Silver -> gold: the three analytical tables that answer the research question (Spark SQL).

  gold/yearly_punctuality               share of late trains per year and service, with cause shares
  gold/routes_2025                      national routes of 2025 ranked from least to most punctual
  gold/departure_stations_2025          national departure stations of 2025 with their passenger counts
  gold/traffic_delay_correlation_2025   Pearson and Spearman correlation between traffic and pct_late

Definitions: a late train is one counted in nb_train_retard_arrivee (late arrival) in the SNCF file;
pct_late = 100 * late arrivals / operated trains, operated = scheduled - cancelled.

Run: spark-submit --driver-memory 512m --master local[2] src/spark/gold.py
"""

from common import get_spark, path

MIN_TRAINS_ROUTE = 500  # a route needs 500 operated trains in 2025 (about 1.4 per day) to be ranked: below, pct_late is too noisy


def save(df, name):
    print(f"\n=== gold/{name}")
    df.show(60, truncate=False)
    df.coalesce(1).write.mode("overwrite").parquet(path("gold", name))


def main():
    spark = get_spark("project-gold")
    spark.read.parquet(path("silver", "regularite_tgv")).createOrReplaceTempView("regularite")
    spark.read.parquet(path("silver", "departure_station_traffic_2025")).createOrReplaceTempView("departure_traffic")

    # Per year and service, plus an 'All' service. complete_year is false for a year with fewer than 12 months.
    # Cause shares are the cause percentages weighted by the number of late arrivals of each row.
    yearly = spark.sql("""
        WITH measures AS (
            SELECT year, month, service, trains_scheduled, trains_cancelled, trains_operated, trains_late_arrival,
                   late_over_15, late_over_30, late_over_60,
                   pct_cause_external, pct_cause_infrastructure, pct_cause_traffic_management,
                   pct_cause_rolling_stock, pct_cause_station_management, pct_cause_passenger_handling
            FROM regularite
        ), all_services AS (
            SELECT * FROM measures
            UNION ALL
            SELECT year, month, 'All' AS service, trains_scheduled, trains_cancelled, trains_operated, trains_late_arrival,
                   late_over_15, late_over_30, late_over_60,
                   pct_cause_external, pct_cause_infrastructure, pct_cause_traffic_management,
                   pct_cause_rolling_stock, pct_cause_station_management, pct_cause_passenger_handling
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
               ROUND(SUM(pct_cause_external * trains_late_arrival) / NULLIF(SUM(trains_late_arrival), 0), 1) AS cause_external,
               ROUND(SUM(pct_cause_infrastructure * trains_late_arrival) / NULLIF(SUM(trains_late_arrival), 0), 1) AS cause_infrastructure,
               ROUND(SUM(pct_cause_traffic_management * trains_late_arrival) / NULLIF(SUM(trains_late_arrival), 0), 1) AS cause_traffic_management,
               ROUND(SUM(pct_cause_rolling_stock * trains_late_arrival) / NULLIF(SUM(trains_late_arrival), 0), 1) AS cause_rolling_stock,
               ROUND(SUM(pct_cause_station_management * trains_late_arrival) / NULLIF(SUM(trains_late_arrival), 0), 1) AS cause_station_management,
               ROUND(SUM(pct_cause_passenger_handling * trains_late_arrival) / NULLIF(SUM(trains_late_arrival), 0), 1) AS cause_passenger_handling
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
            HAVING SUM(trains_operated) >= {MIN_TRAINS_ROUTE}
        )
        SELECT RANK() OVER (ORDER BY pct_late DESC) AS rank, route, departure_station, arrival_station,
               trains_operated, late_arrivals, ROUND(pct_late, 2) AS pct_late,
               ROUND(avg_delay_late_trains_min, 1) AS avg_delay_late_trains_min
        FROM per_route
        ORDER BY rank
    """)
    save(routes, "routes_2025")

    stations = spark.sql("""
        SELECT r.departure_station,
               SUM(r.trains_operated) AS trains_operated,
               SUM(r.trains_late_arrival) AS late_arrivals,
               ROUND(100.0 * SUM(r.trains_late_arrival) / SUM(r.trains_operated), 2) AS pct_late,
               FIRST(t.total_voyageurs_2025) AS total_voyageurs_2025,
               FIRST(t.match_method) AS match_method,
               FIRST(t.matched_stations) AS matched_stations
        FROM regularite r
        LEFT JOIN departure_traffic t ON r.departure_station = t.aqst_station
        WHERE r.year = 2025 AND r.service = 'National'
        GROUP BY r.departure_station
        ORDER BY pct_late DESC
    """)
    stations.createOrReplaceTempView("departure_stations_2025")
    save(stations, "departure_stations_2025")

    # Spearman = Pearson on ranks; tied values get the average of their ranks.
    correlation = spark.sql("""
        WITH matched AS (
            SELECT departure_station, total_voyageurs_2025 AS traffic, pct_late
            FROM departure_stations_2025
            WHERE match_method <> 'unmatched' AND total_voyageurs_2025 IS NOT NULL
        ), ranked AS (
            SELECT traffic, pct_late,
                   RANK() OVER (ORDER BY traffic) + (COUNT(*) OVER (PARTITION BY traffic) - 1) / 2.0 AS rank_traffic,
                   RANK() OVER (ORDER BY pct_late) + (COUNT(*) OVER (PARTITION BY pct_late) - 1) / 2.0 AS rank_late
            FROM matched
        )
        SELECT COUNT(*) AS n_stations,
               ROUND(CORR(traffic, pct_late), 3) AS pearson,
               ROUND(CORR(LN(traffic), pct_late), 3) AS pearson_log_traffic,
               ROUND(CORR(rank_traffic, rank_late), 3) AS spearman
        FROM ranked
    """)
    save(correlation, "traffic_delay_correlation_2025")
    spark.stop()


if __name__ == "__main__":
    main()
