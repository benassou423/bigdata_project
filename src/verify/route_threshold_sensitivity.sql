-- Recompute the 2025 national route ranking from Silver.
CREATE TEMP TABLE route_totals AS
SELECT route,
       sum(trains_operated) AS trains_operated,
       sum(trains_late_arrival) AS late_arrivals
FROM read_parquet(
    getvariable('base') || '/silver/regularite_tgv/*/*.parquet',
    hive_partitioning = true
)
WHERE year = 2025 AND service = 'National'
GROUP BY route;

CREATE TEMP TABLE ranking_at_500 AS
WITH eligible AS (
    SELECT *, 100.0 * late_arrivals / trains_operated AS pct_late
    FROM route_totals
    WHERE trains_operated >= getvariable('min_trains')  -- MIN_TRAINS of src/env.sh (500 by default; the name ranking_at_500 is historical)
)
SELECT route, trains_operated, late_arrivals,
       rank() OVER (ORDER BY pct_late DESC) AS route_rank,
       CAST(round(pct_late, 2) AS DECIMAL(5, 2)) AS pct_late
FROM eligible;

CREATE TEMP TABLE ranking_differences AS
SELECT coalesce(d.route, s.route) AS route,
       d.route_rank AS duckdb_rank, s.rank AS spark_rank,
       d.trains_operated AS duckdb_trains, s.trains_operated AS spark_trains,
       d.late_arrivals AS duckdb_late, s.late_arrivals AS spark_late,
       d.pct_late AS duckdb_pct, s.pct_late AS spark_pct
FROM ranking_at_500 AS d
FULL OUTER JOIN read_parquet(
    getvariable('base') || '/gold/routes_2025/*.parquet'
) AS s USING (route)
WHERE d.route IS NULL OR s.route IS NULL
   OR d.route_rank IS DISTINCT FROM s.rank
   OR d.trains_operated IS DISTINCT FROM s.trains_operated
   OR d.late_arrivals IS DISTINCT FROM s.late_arrivals
   OR d.pct_late IS DISTINCT FROM CAST(s.pct_late AS DECIMAL(5, 2));

SELECT
    (SELECT count(*) FROM ranking_at_500) AS routes_compared,
    (SELECT count(*) FROM ranking_differences) AS differences;

SELECT * FROM ranking_differences ORDER BY route;

SELECT * FROM ranking_at_500 ORDER BY route_rank, route LIMIT 5;

SELECT CASE
    WHEN (SELECT count(*) FROM ranking_at_500) > 0
     AND (SELECT count(*) FROM ranking_at_500)
         = (SELECT count(*) FROM read_parquet(getvariable('base') || '/gold/routes_2025/*.parquet'))
     AND NOT EXISTS (SELECT 1 FROM ranking_differences)
    THEN 'RANKING CHECK OK'
    ELSE error('Expected as many routes as Spark Gold (gold/routes_2025) and zero differences')
END AS validation;

-- Compare route rankings and traffic coverage at three minimum train counts.
CREATE TEMP VIEW threshold_routes AS
WITH thresholds(minimum_trains) AS (VALUES (500), (1000), (3000))
SELECT t.minimum_trains, r.route, r.trains_operated, r.late_arrivals,
       100.0 * r.late_arrivals / r.trains_operated AS pct_late
FROM thresholds AS t
JOIN route_totals AS r ON r.trains_operated >= t.minimum_trains;

WITH national_traffic AS (
    SELECT sum(trains_operated) AS total_trains FROM route_totals
)
SELECT minimum_trains, count(*) AS eligible_routes,
       sum(trains_operated) AS covered_trains, total_trains,
       round(100.0 * sum(trains_operated) / total_trains, 2) AS coverage_pct
FROM threshold_routes
CROSS JOIN national_traffic
GROUP BY minimum_trains, total_trains
ORDER BY minimum_trains;

WITH ranked AS (
    SELECT *,
        row_number() OVER (
            PARTITION BY minimum_trains ORDER BY pct_late DESC, route
        ) AS position
    FROM threshold_routes
)
SELECT minimum_trains, position, route, trains_operated, late_arrivals,
       round(pct_late, 2) AS pct_late
FROM ranked
WHERE position <= 5
ORDER BY minimum_trains, position;

-- The report states that the top five is the same at 1,000 trains as at 500: check it.
WITH top_five AS (
    SELECT minimum_trains, route,
           row_number() OVER (
               PARTITION BY minimum_trains ORDER BY pct_late DESC, route
           ) AS position
    FROM threshold_routes
)
SELECT count(*) = 5 AS top5_unchanged_at_1000
FROM top_five AS a
JOIN top_five AS b ON b.route = a.route AND b.position = a.position
WHERE a.minimum_trains = 500 AND b.minimum_trains = 1000 AND a.position <= 5;
