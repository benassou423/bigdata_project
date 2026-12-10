"""Silver -> gold: the four analytical tables that answer the research question (Spark SQL).

  gold/yearly_punctuality               share of late trains per year and service, with cause shares
                                        (late_over_30/60 without the rows flagged in silver; rows_excluded_late30_60 = how many)
  gold/routes_2025                      national routes of 2025 ranked from least to most punctual (rank), and again with one
                                        uniform 15-minute threshold (late_over_15, pct_late_over_15, rank_over_15)
  gold/departure_stations_2025          national departure stations of 2025 with their passenger counts
  gold/traffic_delay_correlation_2025   Pearson and Spearman correlation between traffic and pct_late, with a t-test
                                        (t_critical_5pct: two-sided 5% Student t value for n - 2 degrees of freedom); traffic =
                                        station passengers (columns pearson, spearman...) and TGV trains_operated (columns *_trains),
                                        against pct_late and against pct_late_over_15 (one 15-minute threshold for every station:
                                        columns *_over15)

Definitions: a late train is one counted in nb_train_retard_arrivee (late arrival) in the SNCF file;
pct_late = 100 * late arrivals / operated trains, operated = scheduled - cancelled.

Run: src/run_pipeline.sh gold (Kubernetes Job), or spark-submit --master local[2] src/spark/gold.py
"""

import math
import os

from common import get_spark, path

# A route or a station needs this many operated trains in 2025 (500 = about 1.4 per day) to be ranked: below, pct_late is too noisy.
# Single source: MIN_TRAINS in src/env.sh (ConfigMap project-config in the Jobs), the DuckDB scripts get the same value.
MIN_TRAINS = int(os.environ.get("MIN_TRAINS", "500"))


def _beta_cf(a, b, x):
    """Continued fraction of the incomplete beta function (modified Lentz, Numerical Recipes betacf)."""
    tiny = 1e-300
    qab, qap, qam = a + b, a + 1, a - 1
    c, d = 1.0, 1 - qab * x / qap
    d = 1 / (d if abs(d) > tiny else tiny)
    h = d
    for m in range(1, 500):
        for aa in (m * (b - m) * x / ((qam + 2 * m) * (a + 2 * m)), -(a + m) * (qab + m) * x / ((a + 2 * m) * (qap + 2 * m))):
            d = 1 + aa * d
            d = 1 / (d if abs(d) > tiny else tiny)
            c = 1 + aa / c
            c = c if abs(c) > tiny else tiny
            h *= d * c
        if abs(d * c - 1) < 1e-14:
            break
    return h


def _beta_inc(a, b, x):
    """Regularized incomplete beta function I_x(a, b)."""
    front = math.exp(math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log1p(-x))
    if x < (a + 1) / (a + b + 2):
        return front * _beta_cf(a, b, x) / a
    return 1 - front * _beta_cf(b, a, 1 - x) / b


def _t_critical_bisection(df):
    """Two-sided 5% critical value of Student's t: P(|T| > t) = I_x(df/2, 1/2) with x = df / (df + t^2), decreasing in t."""
    low, high = 0.0, 1000.0
    for _ in range(200):
        mid = (low + high) / 2
        if _beta_inc(df / 2, 0.5, df / (df + mid * mid)) > 0.05:
            low = mid
        else:
            high = mid
    return (low + high) / 2


def t_critical_5pct(df):
    """scipy when the image has it, else the pure Python bisection above; both are checked at df = 47 (2.0117)."""
    try:
        from scipy.stats import t as student_t

        value = float(student_t.ppf(0.975, df))
    except ImportError:
        value = _t_critical_bisection(df)
    assert abs(_t_critical_bisection(47) - 2.0117) < 0.0005, "t critical value self-check failed"
    return round(value, 4)


def save(df, name):
    print(f"\n=== gold/{name}")
    df.show(60, truncate=False)
    df.coalesce(1).write.mode("overwrite").parquet(path("gold", name))


def compare_rankings(spark):
    """Validity check of the route ranking: how many of the official top 10 stay in the top 10 under the uniform 15-minute
    threshold, and the Spearman correlation between rank and rank_over_15 (Pearson on average ranks, as for the stations).
    The overlap is computed on the base routes only (no ' #k' arrival suffix added by src/scale/scale_csv.py): the scale copies
    tie with their base route, so on all rows the top 10 would hold only the tied copies of the first rank (0/10 at x10 and x100).
    The base routes are ranked again among themselves (RANK on rank, a copy ties with its base route, so at 1x this is rank itself).
    The Spearman stays on all rows."""
    spark.read.parquet(path("gold", "routes_2025")).createOrReplaceTempView("routes_2025")
    n, copies, kept, top10, rho = spark.sql("""
        WITH flagged AS (
            SELECT rank, rank_over_15, route RLIKE ' #[0-9]+$' AS is_copy,
                   rank + (COUNT(*) OVER (PARTITION BY rank) - 1) / 2.0 AS avg_rank,
                   rank_over_15 + (COUNT(*) OVER (PARTITION BY rank_over_15) - 1) / 2.0 AS avg_rank_over_15
            FROM routes_2025
        ), base AS (
            SELECT RANK() OVER (ORDER BY rank) AS base_rank, RANK() OVER (ORDER BY rank_over_15) AS base_rank_over_15
            FROM flagged WHERE NOT is_copy
        )
        SELECT (SELECT COUNT(*) FROM flagged), (SELECT COUNT_IF(is_copy) FROM flagged),
               COUNT_IF(base_rank <= 10 AND base_rank_over_15 <= 10), COUNT_IF(base_rank <= 10),
               (SELECT CORR(avg_rank, avg_rank_over_15) FROM flagged)
        FROM base
    """).first()
    if copies == 0:  # 1x: no scaled copy, the base top 10 must be exactly 10 routes (no tie across the 10th place)
        assert top10 == 10 and 0 <= kept <= 10, f"top 10 check failed: {kept}/{top10}"
    print(f"uniform 15-min threshold: {kept}/{top10} of the official top 10 stay in the top 10; "
          f"Spearman(rank, rank_over_15) = {rho:.3f} over {n} routes")


def main():
    spark = get_spark("project-gold")
    spark.read.parquet(path("silver", "regularite_tgv")).createOrReplaceTempView("regularite")
    spark.read.parquet(path("silver", "departure_station_traffic_2025")).createOrReplaceTempView("departure_traffic")

    # Per year and service, plus an 'All' service. complete_year is false for a year with fewer than 12 months.
    # Cause shares: each row's six cause percentages are first divided by their sum (pct_cause_total, computed in
    # silver), because the six percentages of a row do not always add up to 100 (the 2018 shares added up to 97.1%).
    # They are then weighted by the late arrivals of the row. Rows whose causes are all empty (total 0) are left out
    # of both the numerator and the denominator, so the six shares of a year add up to 100.
    # late_over_30 and late_over_60 leave out the rows flagged dq_late60_gt_late30 or dq_negative_late30 (inconsistent counts);
    # rows_excluded_late30_60 counts them. late_arrivals and pct_late keep every row.
    yearly = spark.sql("""
        WITH measures AS (
            SELECT year, month, service, trains_scheduled, trains_cancelled, trains_operated, trains_late_arrival,
                   late_over_15, late_over_30, late_over_60,
                   COALESCE(dq_late60_gt_late30, FALSE) OR COALESCE(dq_negative_late30, FALSE) AS excluded_30_60,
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
                   late_over_15, late_over_30, late_over_60, excluded_30_60, late_with_causes,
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
               SUM(late_over_15) AS late_over_15, SUM(IF(excluded_30_60, NULL, late_over_30)) AS late_over_30, SUM(IF(excluded_30_60, NULL, late_over_60)) AS late_over_60,
               ROUND(100.0 * SUM(w_external * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_external,
               ROUND(100.0 * SUM(w_infrastructure * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_infrastructure,
               ROUND(100.0 * SUM(w_traffic_management * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_traffic_management,
               ROUND(100.0 * SUM(w_rolling_stock * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_rolling_stock,
               ROUND(100.0 * SUM(w_station_management * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_station_management,
               ROUND(100.0 * SUM(w_passenger_handling * late_with_causes) / NULLIF(SUM(late_with_causes), 0), 2) AS cause_passenger_handling,
               SUM(CAST(excluded_30_60 AS INT)) AS rows_excluded_late30_60
        FROM all_services
        GROUP BY year, service
        ORDER BY service, year
    """)
    save(yearly, "yearly_punctuality")

    # AQST counts a train as late from 5, 10 or 15 minutes depending on the trip length, so the official rank compares routes
    # with different thresholds. rank_over_15 ranks the same routes on the trains more than 15 minutes late (one threshold
    # for all, same tie rule: RANK on the unrounded percentage); the comparison is printed right after the table is saved.
    routes = spark.sql(f"""
        WITH per_route AS (
            SELECT route, departure_station, arrival_station,
                   SUM(trains_operated) AS trains_operated,
                   SUM(trains_late_arrival) AS late_arrivals,
                   100.0 * SUM(trains_late_arrival) / SUM(trains_operated) AS pct_late,
                   SUM(avg_delay_arrival_late_min * trains_late_arrival) / NULLIF(SUM(trains_late_arrival), 0) AS avg_delay_late_trains_min,
                   SUM(late_over_15) AS late_over_15,
                   100.0 * SUM(late_over_15) / SUM(trains_operated) AS pct_late_over_15
            FROM regularite
            WHERE year = 2025 AND service = 'National'
            GROUP BY route, departure_station, arrival_station
            HAVING SUM(trains_operated) >= {MIN_TRAINS}
        )
        SELECT RANK() OVER (ORDER BY pct_late DESC) AS rank, route, departure_station, arrival_station,
               trains_operated, late_arrivals, ROUND(pct_late, 2) AS pct_late,
               ROUND(avg_delay_late_trains_min, 1) AS avg_delay_late_trains_min,
               late_over_15, ROUND(pct_late_over_15, 2) AS pct_late_over_15,
               RANK() OVER (ORDER BY pct_late_over_15 DESC) AS rank_over_15
        FROM per_route
        ORDER BY rank
    """)
    save(routes, "routes_2025")
    compare_rankings(spark)

    # Unrounded statistics per departure station; the correlation below uses them, the saved table is rounded.
    spark.sql("""
        SELECT r.departure_station,
               SUM(r.trains_operated) AS trains_operated,
               SUM(r.trains_late_arrival) AS late_arrivals,
               100.0 * SUM(r.trains_late_arrival) / SUM(r.trains_operated) AS pct_late,
               SUM(r.late_over_15) AS late_over_15,
               100.0 * SUM(r.late_over_15) / SUM(r.trains_operated) AS pct_late_over_15,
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
               late_over_15, ROUND(pct_late_over_15, 2) AS pct_late_over_15, total_voyageurs_2025, match_method, matched_stations
        FROM station_stats
        ORDER BY pct_late DESC
    """)
    save(stations, "departure_stations_2025")

    # Stations with at least MIN_TRAINS operated trains and a known traffic. Spearman = Pearson on ranks; tied values
    # get the average of their ranks. t = r * sqrt((n - 2) / (1 - r^2)) tests r = 0; |t| above the critical value of
    # Student's t for n - 2 degrees of freedom (stored in t_critical_5pct) means significant at 5%.
    # Two measures of traffic against pct_late, same stations: the station passengers (all trains, suburban ones included)
    # and the TGV-only trains_operated of the station (columns *_trains). Each is also correlated with pct_late_over_15 (columns
    # *_over15): the station pct_late mixes the 5, 10 and 15-minute AQST thresholds (hubs serve long trips), the 15-minute share
    # is uniform. Only the displayed columns are rounded (Pearson to 4 decimals).
    n_stations = spark.sql(f"""
        SELECT COUNT(*) FROM station_stats
        WHERE match_method <> 'unmatched' AND total_voyageurs_2025 IS NOT NULL AND trains_operated >= {MIN_TRAINS}
    """).first()[0]
    t_critical = t_critical_5pct(n_stations - 2)
    print(f"n = {n_stations} stations, t critical (two-sided 5%, {n_stations - 2} degrees of freedom) = {t_critical}")
    correlation = spark.sql(f"""
        WITH matched AS (
            SELECT total_voyageurs_2025 AS traffic, trains_operated AS trains, pct_late, pct_late_over_15 AS late15
            FROM station_stats
            WHERE match_method <> 'unmatched' AND total_voyageurs_2025 IS NOT NULL AND trains_operated >= {MIN_TRAINS}
        ), ranked AS (
            SELECT traffic, trains, pct_late, late15,
                   RANK() OVER (ORDER BY traffic) + (COUNT(*) OVER (PARTITION BY traffic) - 1) / 2.0 AS rank_traffic,
                   RANK() OVER (ORDER BY trains) + (COUNT(*) OVER (PARTITION BY trains) - 1) / 2.0 AS rank_trains,
                   RANK() OVER (ORDER BY pct_late) + (COUNT(*) OVER (PARTITION BY pct_late) - 1) / 2.0 AS rank_late,
                   RANK() OVER (ORDER BY late15) + (COUNT(*) OVER (PARTITION BY late15) - 1) / 2.0 AS rank_late15
            FROM matched
        ), coefficients AS (
            SELECT COUNT(*) AS n,
                   CORR(traffic, pct_late) AS pearson,
                   CORR(LN(traffic), pct_late) AS pearson_log_traffic,
                   CORR(rank_traffic, rank_late) AS spearman,
                   CORR(trains, pct_late) AS pearson_trains,
                   CORR(rank_trains, rank_late) AS spearman_trains,
                   CORR(traffic, late15) AS pearson_over15,
                   CORR(rank_traffic, rank_late15) AS spearman_over15,
                   CORR(trains, late15) AS pearson_trains_over15,
                   CORR(rank_trains, rank_late15) AS spearman_trains_over15
            FROM ranked
        ), tests AS (
            SELECT *, pearson * SQRT((n - 2) / (1 - pearson * pearson)) AS t_pearson,
                      spearman * SQRT((n - 2) / (1 - spearman * spearman)) AS t_spearman,
                      pearson_trains * SQRT((n - 2) / (1 - pearson_trains * pearson_trains)) AS t_pearson_trains,
                      spearman_trains * SQRT((n - 2) / (1 - spearman_trains * spearman_trains)) AS t_spearman_trains,
                      pearson_over15 * SQRT((n - 2) / (1 - pearson_over15 * pearson_over15)) AS t_pearson_over15,
                      spearman_over15 * SQRT((n - 2) / (1 - spearman_over15 * spearman_over15)) AS t_spearman_over15,
                      pearson_trains_over15 * SQRT((n - 2) / (1 - pearson_trains_over15 * pearson_trains_over15)) AS t_pearson_trains_over15,
                      spearman_trains_over15 * SQRT((n - 2) / (1 - spearman_trains_over15 * spearman_trains_over15)) AS t_spearman_trains_over15
            FROM coefficients
        )
        SELECT n AS n_stations,
               ROUND(pearson, 4) AS pearson, ROUND(t_pearson, 2) AS t_pearson,
               ABS(t_pearson) > {t_critical} AS significant_5pct_pearson,
               ROUND(spearman, 3) AS spearman, ROUND(t_spearman, 2) AS t_spearman,
               ABS(t_spearman) > {t_critical} AS significant_5pct_spearman,
               ROUND(pearson_log_traffic, 3) AS pearson_log_traffic,
               CAST({t_critical} AS DOUBLE) AS t_critical_5pct,
               ROUND(pearson_trains, 4) AS pearson_trains, ROUND(t_pearson_trains, 2) AS t_pearson_trains,
               ABS(t_pearson_trains) > {t_critical} AS significant_5pct_pearson_trains,
               ROUND(spearman_trains, 3) AS spearman_trains, ROUND(t_spearman_trains, 2) AS t_spearman_trains,
               ABS(t_spearman_trains) > {t_critical} AS significant_5pct_spearman_trains,
               ROUND(pearson_over15, 4) AS pearson_over15, ROUND(t_pearson_over15, 2) AS t_pearson_over15,
               ABS(t_pearson_over15) > {t_critical} AS significant_5pct_pearson_over15,
               ROUND(spearman_over15, 3) AS spearman_over15, ROUND(t_spearman_over15, 2) AS t_spearman_over15,
               ABS(t_spearman_over15) > {t_critical} AS significant_5pct_spearman_over15,
               ROUND(pearson_trains_over15, 4) AS pearson_trains_over15, ROUND(t_pearson_trains_over15, 2) AS t_pearson_trains_over15,
               ABS(t_pearson_trains_over15) > {t_critical} AS significant_5pct_pearson_trains_over15,
               ROUND(spearman_trains_over15, 3) AS spearman_trains_over15, ROUND(t_spearman_trains_over15, 2) AS t_spearman_trains_over15,
               ABS(t_spearman_trains_over15) > {t_critical} AS significant_5pct_spearman_trains_over15
        FROM tests
    """)
    save(correlation, "traffic_delay_correlation_2025")
    # the same figures on four lines (the table above is wider than a terminal): station passengers, then TGV trains, each against
    # pct_late (mixed 5/10/15-minute thresholds) and against pct_late_over_15 (uniform threshold)
    c = correlation.first()
    sig = lambda flag: "significant" if flag else "not significant"
    for label, suffix in (("passengers", ""), ("TGV trains", "_trains"), ("passengers, late>15", "_over15"), ("TGV trains, late>15", "_trains_over15")):
        print(f"correlation {label} (n={c['n_stations']}): Pearson {c['pearson' + suffix]:.4f} (t {c['t_pearson' + suffix]:.2f}, "
              f"{sig(c['significant_5pct_pearson' + suffix])}), Spearman {c['spearman' + suffix]:.3f} (t {c['t_spearman' + suffix]:.2f}, "
              f"{sig(c['significant_5pct_spearman' + suffix])})")
    spark.stop()


if __name__ == "__main__":
    main()
