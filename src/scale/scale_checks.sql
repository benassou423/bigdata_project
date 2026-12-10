-- Scale test, check 1 of 2 (DuckDB, reads the gold and silver Parquet only): the gold tables written by the REAL silver and gold
-- Jobs on the xN copy (s3://<bucket>/scale_xN/) against the tables of the project run (1x). Copy k of the input differs only by
-- ' #k' on the arrival station (scale_csv.py), so every count is exactly N times the 1x count and every ratio is unchanged.
-- Variables set by run_scale.sh: proj (s3://<bucket>/project), scale (s3://<bucket>/scale_xN), factor (N), min_trains.
-- Output: one line "SCALE CHECK <name>: OK (...)" per check, then "SCALE CHECKS OK xN"; any difference makes the last statement fail.
SET TimeZone = 'UTC';
SET threads = 2;
SET memory_limit = '700MB';  -- the vscode pod has a 2000Mi limit and code-server already uses about 1 GB

CREATE OR REPLACE MACRO differs(a, b, tol) AS coalesce(abs(a - b) > tol, a IS DISTINCT FROM b);
CREATE OR REPLACE MACRO g(base, name) AS base || '/gold/' || name || '/*.parquet';

-- 1. Yearly punctuality: every total N times the 1x total, every percentage unchanged (rounded to 2 decimals by Spark)
CREATE OR REPLACE TEMP TABLE diff_yearly AS
SELECT coalesce(s.year, p.year) || ' ' || coalesce(s.service, p.service) AS key
FROM read_parquet(g(getvariable('proj'), 'yearly_punctuality')) p
FULL OUTER JOIN read_parquet(g(getvariable('scale'), 'yearly_punctuality')) s ON p.year = s.year AND p.service = s.service
WHERE p.year IS NULL OR s.year IS NULL
   OR s.trains_scheduled <> getvariable('factor') * p.trains_scheduled OR s.trains_operated <> getvariable('factor') * p.trains_operated
   OR s.late_arrivals <> getvariable('factor') * p.late_arrivals OR s.cancellations <> getvariable('factor') * p.cancellations
   OR s.late_over_15 <> getvariable('factor') * p.late_over_15 OR s.late_over_30 <> getvariable('factor') * p.late_over_30
   OR s.late_over_60 <> getvariable('factor') * p.late_over_60 OR s.complete_year IS DISTINCT FROM p.complete_year
   OR differs(s.pct_late, p.pct_late, 0.0001) OR differs(s.pct_cancelled, p.pct_cancelled, 0.0001)
   OR differs(s.cause_external, p.cause_external, 0.02) OR differs(s.cause_infrastructure, p.cause_infrastructure, 0.02)
   OR differs(s.cause_traffic_management, p.cause_traffic_management, 0.02) OR differs(s.cause_rolling_stock, p.cause_rolling_stock, 0.02)
   OR differs(s.cause_station_management, p.cause_station_management, 0.02) OR differs(s.cause_passenger_handling, p.cause_passenger_handling, 0.02);

-- 2. Routes: N x the routes of the 1x run; every 1x route (name without ' #k') appears exactly N times, with its 1x figures
CREATE OR REPLACE TEMP TABLE diff_routes AS
WITH s AS (
    SELECT regexp_replace(route, ' #[0-9]+$', '') AS base_route, count(*) AS n, count(DISTINCT route) AS n_names,
           min(trains_operated) AS t_min, max(trains_operated) AS t_max, min(late_arrivals) AS l_min, max(late_arrivals) AS l_max,
           min(late_over_15) AS l15_min, max(late_over_15) AS l15_max, min(pct_late) AS p_min, max(pct_late) AS p_max
    FROM read_parquet(g(getvariable('scale'), 'routes_2025')) GROUP BY 1)
SELECT coalesce(s.base_route, p.route) AS key
FROM s FULL OUTER JOIN read_parquet(g(getvariable('proj'), 'routes_2025')) p ON s.base_route = p.route
WHERE s.base_route IS NULL OR p.route IS NULL OR s.n <> getvariable('factor') OR s.n_names <> getvariable('factor')
   OR s.t_min <> p.trains_operated OR s.t_max <> p.trains_operated OR s.l_min <> p.late_arrivals OR s.l_max <> p.late_arrivals
   OR s.l15_min IS DISTINCT FROM p.late_over_15 OR s.l15_max IS DISTINCT FROM p.late_over_15
   OR differs(s.p_min, p.pct_late, 0.0001) OR differs(s.p_max, p.pct_late, 0.0001);

-- 3. Departure stations (the departure column is not suffixed): trains, late arrivals and late_over_15 N times, same pct_late, same traffic link
CREATE OR REPLACE TEMP TABLE diff_stations AS
SELECT coalesce(s.departure_station, p.departure_station) AS key
FROM read_parquet(g(getvariable('proj'), 'departure_stations_2025')) p
FULL OUTER JOIN read_parquet(g(getvariable('scale'), 'departure_stations_2025')) s ON s.departure_station = p.departure_station
WHERE p.departure_station IS NULL OR s.departure_station IS NULL
   OR s.trains_operated <> getvariable('factor') * p.trains_operated OR s.late_arrivals <> getvariable('factor') * p.late_arrivals
   OR s.late_over_15 <> getvariable('factor') * p.late_over_15 OR differs(s.pct_late_over_15, p.pct_late_over_15, 0.0001)
   OR differs(s.pct_late, p.pct_late, 0.0001) OR s.total_voyageurs_2025 IS DISTINCT FROM p.total_voyageurs_2025
   OR s.match_method IS DISTINCT FROM p.match_method OR s.matched_stations IS DISTINCT FROM p.matched_stations;

-- 4. Silver and quarantine: N times the rows of the 1x run (silver's deduplication keeps every row of every copy)
CREATE OR REPLACE TEMP TABLE diff_counts AS
SELECT 'silver rows' AS key, 'scale=' || s || ' expected=' || getvariable('factor') * p AS detail
FROM (SELECT (SELECT count(*) FROM read_parquet(getvariable('scale') || '/silver/regularite_tgv/*/*.parquet')) AS s,
             (SELECT count(*) FROM read_parquet(getvariable('proj') || '/silver/regularite_tgv/*/*.parquet')) AS p)
WHERE s <> getvariable('factor') * p
UNION ALL
SELECT 'quarantine rows', 'scale=' || s || ' expected=' || getvariable('factor') * p
FROM (SELECT (SELECT count(*) FROM read_parquet(getvariable('scale') || '/quarantine/regularite_tgv/*.parquet')) AS s,
             (SELECT count(*) FROM read_parquet(getvariable('proj') || '/quarantine/regularite_tgv/*.parquet')) AS p)
WHERE s <> getvariable('factor') * p;

-- 5. Correlation traffic / pct_late. The 1x stations are scaled (trains x N, same pct_late, same traffic), but gold keeps only the
-- stations with >= min_trains operated trains, so a station with 50 to 499 trains at 1x enters the sample at x10: r is NOT
-- unchanged when that happens. The expected value is therefore recomputed from the 1x stations with the threshold applied to
-- N x trains (pct_late unrounded, from the 1x silver), and compared with the table written by the xN gold Job; the 1x value is shown.
CREATE OR REPLACE TEMP TABLE pts AS
WITH st AS (
    SELECT departure_station, sum(trains_operated) AS trains, 100.0 * sum(trains_late_arrival) / sum(trains_operated) AS pct_late
    FROM read_parquet(getvariable('proj') || '/silver/regularite_tgv/*/*.parquet', hive_partitioning = true)
    WHERE year = 2025 AND service = 'National' GROUP BY departure_station),
base AS (
    SELECT st.trains, st.pct_late, p.total_voyageurs_2025 AS traffic
    FROM st JOIN read_parquet(g(getvariable('proj'), 'departure_stations_2025')) p USING (departure_station)
    WHERE p.match_method <> 'unmatched' AND p.total_voyageurs_2025 IS NOT NULL)
SELECT '1x' AS k, traffic, pct_late FROM base WHERE trains >= getvariable('min_trains')
UNION ALL
SELECT 'scale', traffic, pct_late FROM base WHERE trains * getvariable('factor') >= getvariable('min_trains');

CREATE OR REPLACE TEMP TABLE corr_values AS
WITH ranked AS (
    SELECT k, traffic, pct_late,
           rank() OVER (PARTITION BY k ORDER BY traffic) + (count(*) OVER (PARTITION BY k, traffic) - 1) / 2.0 AS rank_traffic,
           rank() OVER (PARTITION BY k ORDER BY pct_late) + (count(*) OVER (PARTITION BY k, pct_late) - 1) / 2.0 AS rank_late
    FROM pts)
SELECT k, count(*) AS n, corr(traffic, pct_late) AS pearson, corr(rank_traffic, rank_late) AS spearman FROM ranked GROUP BY k;

CREATE OR REPLACE TEMP TABLE diff_corr AS
SELECT 'correlation' AS key
FROM corr_values d, read_parquet(g(getvariable('scale'), 'traffic_delay_correlation_2025')) s
WHERE d.k = 'scale' AND (d.n <> s.n_stations OR differs(d.pearson, s.pearson, 0.001) OR differs(d.spearman, s.spearman, 0.001));

SELECT 'SCALE CORRELATION n/pearson/spearman 1x: ' || a.n || '/' || round(a.pearson, 3) || '/' || round(a.spearman, 3)
       || ', x' || getvariable('factor') || ': ' || s.n_stations || '/' || s.pearson || '/' || s.spearman
       || CASE WHEN a.n = s.n_stations THEN ' (same stations, r unchanged)'
               ELSE ' (more stations reach ' || getvariable('min_trains') || ' trains, r changes)' END AS line
FROM corr_values a, read_parquet(g(getvariable('scale'), 'traffic_delay_correlation_2025')) s WHERE a.k = '1x';

CREATE OR REPLACE TEMP TABLE checks AS
SELECT 1 AS n, 'yearly_punctuality' AS name, (SELECT count(*) FROM read_parquet(g(getvariable('proj'), 'yearly_punctuality'))) AS compared,
       (SELECT count(*) FROM diff_yearly) AS differing, (SELECT min(key) FROM diff_yearly) AS first_difference
UNION ALL SELECT 2, 'routes_2025 (N x 104 routes)', (SELECT count(*) FROM read_parquet(g(getvariable('scale'), 'routes_2025'))), (SELECT count(*) FROM diff_routes), (SELECT min(key) FROM diff_routes)
UNION ALL SELECT 3, 'departure_stations_2025', (SELECT count(*) FROM read_parquet(g(getvariable('scale'), 'departure_stations_2025'))), (SELECT count(*) FROM diff_stations), (SELECT min(key) FROM diff_stations)
UNION ALL SELECT 4, 'silver_and_quarantine_rows', 2, (SELECT count(*) FROM diff_counts), (SELECT min(key || ' ' || detail) FROM diff_counts)
UNION ALL SELECT 5, 'correlation', 1, (SELECT count(*) FROM diff_corr), (SELECT min(key) FROM diff_corr);

SELECT 'SCALE CHECK ' || name || ': ' || CASE WHEN differing = 0 AND compared > 0 THEN 'OK (' || compared || ' rows compared)'
       ELSE 'FAILED, ' || differing || ' differing, first: ' || coalesce(first_difference, 'nothing compared') END AS line
FROM checks ORDER BY n;

SELECT CASE WHEN (SELECT bool_and(differing = 0 AND compared > 0) FROM checks)
            THEN 'SCALE CHECKS OK x' || getvariable('factor') || ' (' || (SELECT count(*) FROM checks) || ' checks)'
            ELSE error('SCALE CHECKS FAILED x' || getvariable('factor')) END AS validation;
