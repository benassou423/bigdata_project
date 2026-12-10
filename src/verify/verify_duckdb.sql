-- The 26-column CSV map below is copied on purpose in report_facts.sql and bench/duckdb_pipeline.sql: each DuckDB
-- script stays readable on its own and independent of the Spark code; keep the copies identical.
-- Independent check of the Spark gold tables: recompute the results with DuckDB directly from the RAW bronze CSV
-- (not from silver), re-implementing the data quality rules, the station matching and the statistics in SQL,
-- then compare with the Spark Parquet files. One line "CHECK <name>: OK (<n> rows compared)" per check, then
-- "VERIFICATION OK" only if every check passes. Spark rounds pct_late, pct_cancelled and cause shares to 2 decimals,
-- hence the tolerance of 0.01 point; correlations are rounded to 3 or 4 decimals (tolerance 0.001).
-- Variables set by run_verify.sh: base (e.g. s3://my-bucket/project), min_trains (MIN_TRAINS of src/env.sh, 500 by default) and mapping (path of station_mapping_manual.csv,
-- configuration shared with Spark; the name matching itself is done again here).
-- S3 access: the temporary secret created by run_verify.sh before this file.

SET TimeZone = 'UTC';

-- differs(a, b, tol): true when two numbers are further apart than tol, or when only one of them is null
CREATE OR REPLACE MACRO differs(a, b, tol) AS coalesce(abs(a - b) > tol, a IS DISTINCT FROM b);
-- norm(x): upper case, no accents, letters and digits separated by one space, SAINT -> ST
CREATE OR REPLACE MACRO norm(x) AS trim(regexp_replace(regexp_replace(upper(strip_accents(x)), '[^A-Z0-9]+', ' ', 'g'), '\bSAINT\b', 'ST', 'g'));

-- 1. Raw file, explicit columns and types. DuckDB skips the UTF-8 BOM by itself; the header line is skipped
-- because header = true. Quotes and doubled quotes are handled (some comments contain line breaks).
CREATE OR REPLACE TEMP VIEW raw AS
SELECT * FROM read_csv(
    getvariable('base') || '/bronze/regularite_tgv/regularite-mensuelle-tgv-aqst.csv',
    delim = ';', header = true, quote = '"', escape = '"',
    columns = {
        'date': 'VARCHAR', 'service': 'VARCHAR', 'gare_depart': 'VARCHAR', 'gare_arrivee': 'VARCHAR',
        'duree_moyenne': 'DOUBLE', 'nb_train_prevu': 'INTEGER', 'nb_annulation': 'INTEGER',
        'commentaire_annulation': 'VARCHAR', 'nb_train_depart_retard': 'INTEGER',
        'retard_moyen_depart': 'DOUBLE', 'retard_moyen_tous_trains_depart': 'DOUBLE',
        'commentaire_retards_depart': 'VARCHAR', 'nb_train_retard_arrivee': 'INTEGER',
        'retard_moyen_arrivee': 'DOUBLE', 'retard_moyen_tous_trains_arrivee': 'DOUBLE',
        'commentaires_retard_arrivee': 'VARCHAR', 'nb_train_retard_sup_15': 'INTEGER',
        'retard_moyen_trains_retard_sup15': 'DOUBLE', 'nb_train_retard_sup_30': 'INTEGER',
        'nb_train_retard_sup_60': 'INTEGER', 'prct_cause_externe': 'DOUBLE', 'prct_cause_infra': 'DOUBLE',
        'prct_cause_gestion_trafic': 'DOUBLE', 'prct_cause_materiel_roulant': 'DOUBLE',
        'prct_cause_gestion_gare': 'DOUBLE', 'prct_cause_prise_en_charge_voyageurs': 'DOUBLE'
    });

SELECT count(*) AS raw_rows, min(date) AS first_month, max(date) AS last_month FROM raw;

-- 2. Same rules as silver.py. Rows kept: no null count, scheduled trains > 0, cancellations <= scheduled,
-- late arrivals <= operated. Then one row per (month, service, departure, arrival): the one with the most scheduled
-- trains, then fewest cancellations, then most late arrivals, then largest mean delay.
-- c1..c6 = the 6 cause percentages (missing = 0), cause_total = their sum, used to normalise them.
CREATE OR REPLACE TEMP TABLE valid_rows AS
SELECT date, CAST(left(date, 4) AS INTEGER) AS year, service,
       upper(trim(gare_depart)) AS departure_station, upper(trim(gare_arrivee)) AS arrival_station,
       nb_train_prevu AS scheduled, nb_annulation AS cancelled, nb_train_prevu - nb_annulation AS operated,
       nb_train_retard_arrivee AS late, nb_train_retard_sup_15 AS late15, nb_train_retard_sup_30 AS late30, nb_train_retard_sup_60 AS late60, retard_moyen_arrivee,
       coalesce(prct_cause_externe, 0) AS c1, coalesce(prct_cause_infra, 0) AS c2,
       coalesce(prct_cause_gestion_trafic, 0) AS c3, coalesce(prct_cause_materiel_roulant, 0) AS c4,
       coalesce(prct_cause_gestion_gare, 0) AS c5, coalesce(prct_cause_prise_en_charge_voyageurs, 0) AS c6
FROM raw
WHERE nb_train_prevu IS NOT NULL AND nb_annulation IS NOT NULL AND nb_train_retard_arrivee IS NOT NULL
  AND nb_train_prevu > 0
  AND nb_annulation <= nb_train_prevu
  AND nb_train_retard_arrivee <= nb_train_prevu - nb_annulation;

CREATE OR REPLACE TEMP TABLE clean AS
SELECT *, c1 + c2 + c3 + c4 + c5 + c6 AS cause_total,
       coalesce(late60 > late30 OR late30 < 0, false) AS excluded_30_60,  -- silver flags dq_late60_gt_late30, dq_negative_late30
       CASE WHEN c1 + c2 + c3 + c4 + c5 + c6 > 0 THEN late END AS late_with_causes  -- null: row left out of the shares
FROM valid_rows
QUALIFY row_number() OVER (
    PARTITION BY date, service, departure_station, arrival_station
    ORDER BY scheduled DESC, cancelled ASC, late DESC, retard_moyen_arrivee DESC NULLS LAST) = 1;

SELECT (SELECT count(*) FROM valid_rows) AS valid_rows, count(*) AS clean_rows FROM clean;

-- 3. Yearly punctuality per service and for all services (grouping sets). Cause shares: each row's causes divided by
-- their sum, weighted by the late arrivals of the row, rows with a cause total of 0 left out of both sides.
CREATE OR REPLACE TEMP TABLE duck_yearly AS
SELECT year, coalesce(service, 'All') AS service,
       count(DISTINCT date) = 12 AS complete_year,
       sum(operated) AS trains_operated, sum(late) AS late_arrivals,
       sum(late15) AS late_over_15, sum(CASE WHEN NOT excluded_30_60 THEN late30 END) AS late_over_30, sum(CASE WHEN NOT excluded_30_60 THEN late60 END) AS late_over_60,
       sum(excluded_30_60::INTEGER) AS rows_excluded_late30_60,
       100.0 * sum(late) / sum(operated) AS pct_late,
       100.0 * sum(cancelled) / sum(scheduled) AS pct_cancelled,
       100.0 * sum(c1 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_external,
       100.0 * sum(c2 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_infrastructure,
       100.0 * sum(c3 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_traffic_management,
       100.0 * sum(c4 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_rolling_stock,
       100.0 * sum(c5 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_station_management,
       100.0 * sum(c6 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_passenger_handling
FROM clean GROUP BY GROUPING SETS ((year, service), (year));

CREATE OR REPLACE TEMP TABLE spark_yearly AS
SELECT year, service, complete_year, trains_operated, late_arrivals, late_over_15, late_over_30, late_over_60, rows_excluded_late30_60,
       pct_late, pct_cancelled, cause_external, cause_infrastructure,
       cause_traffic_management, cause_rolling_stock, cause_station_management, cause_passenger_handling
FROM read_parquet(getvariable('base') || '/gold/yearly_punctuality/*.parquet');

CREATE OR REPLACE TEMP TABLE diff_yearly AS
SELECT coalesce(d.year, s.year) || ' ' || coalesce(d.service, s.service) AS key,
       'duckdb=' || CAST(d AS VARCHAR) || ' spark=' || CAST(s AS VARCHAR) AS detail
FROM duck_yearly d FULL OUTER JOIN spark_yearly s ON d.year = s.year AND d.service = s.service
WHERE d.year IS NULL OR s.year IS NULL
   OR d.trains_operated <> s.trains_operated OR d.late_arrivals <> s.late_arrivals
   OR d.complete_year IS DISTINCT FROM s.complete_year OR d.late_over_15 IS DISTINCT FROM s.late_over_15
   OR d.late_over_30 IS DISTINCT FROM s.late_over_30 OR d.late_over_60 IS DISTINCT FROM s.late_over_60
   OR d.rows_excluded_late30_60 IS DISTINCT FROM s.rows_excluded_late30_60
   OR differs(d.pct_late, s.pct_late, 0.01) OR differs(d.pct_cancelled, s.pct_cancelled, 0.01)
   OR differs(d.cause_external, s.cause_external, 0.01) OR differs(d.cause_infrastructure, s.cause_infrastructure, 0.01)
   OR differs(d.cause_traffic_management, s.cause_traffic_management, 0.01)
   OR differs(d.cause_rolling_stock, s.cause_rolling_stock, 0.01)
   OR differs(d.cause_station_management, s.cause_station_management, 0.01)
   OR differs(d.cause_passenger_handling, s.cause_passenger_handling, 0.01);

-- 4. National routes of 2025 with at least min_trains operated trains: all of them, rank, pct_late and mean delay of the late trains
-- (Spark rounds it to 1 decimal: tolerance 0.05), and the same ranking
-- on the trains more than 15 minutes late (late_over_15, pct_late_over_15, rank_over_15: one threshold for every route,
-- because AQST counts a train as late from 5, 10 or 15 minutes depending on the trip length)
CREATE OR REPLACE TEMP TABLE duck_routes AS
SELECT rank() OVER (ORDER BY pct_late DESC) AS rank, route, trains_operated, pct_late, avg_delay_late_trains_min,
       late_over_15, pct_late_over_15, rank() OVER (ORDER BY pct_late_over_15 DESC) AS rank_over_15
FROM (
    SELECT departure_station || ' - ' || arrival_station AS route,
           sum(operated) AS trains_operated, 100.0 * sum(late) / sum(operated) AS pct_late,
           sum(retard_moyen_arrivee * late) / nullif(sum(late), 0) AS avg_delay_late_trains_min,
           sum(late15) AS late_over_15, 100.0 * sum(late15) / sum(operated) AS pct_late_over_15
    FROM clean WHERE year = 2025 AND service = 'National'
    GROUP BY route HAVING sum(operated) >= getvariable('min_trains'));

CREATE OR REPLACE TEMP TABLE diff_routes AS
SELECT coalesce(d.route, s.route) AS key,
       'duckdb=' || CAST(d AS VARCHAR) || ' spark=' || CAST(s AS VARCHAR) AS detail
FROM duck_routes d
FULL OUTER JOIN (SELECT rank, route, trains_operated, pct_late, avg_delay_late_trains_min, late_over_15, pct_late_over_15, rank_over_15
                 FROM read_parquet(getvariable('base') || '/gold/routes_2025/*.parquet')) s ON d.route = s.route
WHERE d.route IS NULL OR s.route IS NULL OR d.rank <> s.rank OR d.trains_operated <> s.trains_operated
   OR differs(d.pct_late, s.pct_late, 0.01) OR differs(d.avg_delay_late_trains_min, s.avg_delay_late_trains_min, 0.05)
   OR d.late_over_15 IS DISTINCT FROM s.late_over_15 OR d.rank_over_15 IS DISTINCT FROM s.rank_over_15
   OR differs(d.pct_late_over_15, s.pct_late_over_15, 0.01);

-- 5. National departure stations of 2025
CREATE OR REPLACE TEMP TABLE duck_stations AS
SELECT departure_station, sum(operated) AS trains_operated, sum(late) AS late_arrivals,
       100.0 * sum(late) / sum(operated) AS pct_late, sum(late15) AS late_over_15, 100.0 * sum(late15) / sum(operated) AS pct_late_over_15
FROM clean WHERE year = 2025 AND service = 'National' GROUP BY departure_station;

CREATE OR REPLACE TEMP TABLE spark_stations AS
SELECT * FROM read_parquet(getvariable('base') || '/gold/departure_stations_2025/*.parquet');

CREATE OR REPLACE TEMP TABLE diff_stations AS
SELECT coalesce(d.departure_station, s.departure_station) AS key,
       'duckdb=' || CAST(d AS VARCHAR) || ' spark=' || CAST(s.trains_operated AS VARCHAR) || '/' || CAST(s.pct_late AS VARCHAR) AS detail
FROM duck_stations d FULL OUTER JOIN spark_stations s ON d.departure_station = s.departure_station
WHERE d.departure_station IS NULL OR s.departure_station IS NULL OR d.trains_operated <> s.trains_operated
   OR d.late_arrivals <> s.late_arrivals OR differs(d.pct_late, s.pct_late, 0.01)
   OR d.late_over_15 IS DISTINCT FROM s.late_over_15 OR differs(d.pct_late_over_15, s.pct_late_over_15, 0.01);

-- 6. Link between departure stations and the attendance file. Manual mapping first (configuration file), else
-- match on the normalised name. Each attendance station may be linked to one departure station only.
CREATE OR REPLACE TEMP TABLE attendance AS
SELECT nom_gare AS name, CAST(trunc(total_voyageurs_2025) AS BIGINT) AS total
FROM read_csv(
    getvariable('base') || '/bronze/frequentation_gares/frequentation-gares.csv',
    delim = ';', header = true, quote = '"', escape = '"',
    columns = {
        'nom_gare': 'VARCHAR', 'code_uic_complet': 'VARCHAR', 'code_postal': 'VARCHAR',
        'direction_regionale_gares': 'VARCHAR', 'segmentation_drg': 'VARCHAR', 'segmentation_marketing': 'VARCHAR',
        'total_voyageurs_2025': 'DOUBLE', 'total_voyageurs_non_voyageurs_2025': 'DOUBLE'
    });

CREATE OR REPLACE TEMP TABLE manual_map AS
SELECT * FROM read_csv(getvariable('mapping'), delim = ';', header = true);

CREATE OR REPLACE TEMP TABLE links AS
WITH deps AS (SELECT DISTINCT departure_station FROM duck_stations),
manual AS (
    SELECT d.departure_station, a.name, a.total, 'manual' AS method
    FROM deps d
    JOIN manual_map m ON m.aqst_station = d.departure_station
    JOIN attendance a ON a.name = m.frequentation_station
)
SELECT * FROM manual
UNION ALL
SELECT d.departure_station, a.name, a.total, 'auto'
FROM deps d JOIN attendance a ON norm(a.name) = norm(d.departure_station)
WHERE d.departure_station NOT IN (SELECT departure_station FROM manual);

CREATE OR REPLACE TEMP TABLE duck_traffic AS
SELECT s.departure_station, coalesce(min(l.method), 'unmatched') AS match_method,
       string_agg(l.name, ' + ' ORDER BY l.name) AS matched_stations, sum(l.total) AS total_voyageurs_2025
FROM duck_stations s LEFT JOIN links l ON l.departure_station = s.departure_station
GROUP BY s.departure_station;

CREATE OR REPLACE TEMP TABLE diff_mapping AS
SELECT d.departure_station AS key,
       'duckdb=' || CAST(d AS VARCHAR) || ' spark=' || CAST(s.matched_stations AS VARCHAR) || '/' || CAST(s.match_method AS VARCHAR) || '/' || CAST(s.total_voyageurs_2025 AS VARCHAR) AS detail
FROM duck_traffic d JOIN spark_stations s ON d.departure_station = s.departure_station
WHERE d.match_method <> s.match_method OR d.matched_stations IS DISTINCT FROM s.matched_stations
   OR d.total_voyageurs_2025 IS DISTINCT FROM s.total_voyageurs_2025;

-- the mapping file must only name stations that exist, and no attendance station may be used twice
CREATE OR REPLACE TEMP TABLE diff_mapping_rules AS
SELECT name AS key, 'attendance station linked to several departure stations' AS detail
FROM links GROUP BY name HAVING count(DISTINCT departure_station) > 1
UNION ALL
SELECT aqst_station, 'aqst_station is not a departure station of the AQST file' FROM manual_map
WHERE aqst_station NOT IN (SELECT departure_station FROM clean)
UNION ALL
SELECT frequentation_station, 'frequentation_station is not in the attendance file' FROM manual_map
WHERE frequentation_station NOT IN (SELECT name FROM attendance);

-- 7. Correlation between traffic and pct_late, and between traffic and pct_late_over_15 (uniform 15-minute threshold: the station
-- pct_late mixes the 5, 10 and 15-minute AQST thresholds), traffic = station passengers, then the TGV trains_operated of the station, over the stations with >= min_trains operated trains and a known traffic.
-- The critical t value is the one stored by gold (t_critical_5pct, Student t for n - 2 degrees of freedom): it must lie in [1.96, 2.2]
-- (1.96 = normal limit, 2.2 = 11 degrees of freedom), and the significance flags are compared with it.
-- Average rank of a value = (number of smaller values) + (number of equal values + 1) / 2.
CREATE OR REPLACE TEMP TABLE points AS
SELECT t.total_voyageurs_2025 AS traffic, s.trains_operated AS trains, s.pct_late, s.pct_late_over_15 AS late15
FROM duck_stations s JOIN duck_traffic t ON t.departure_station = s.departure_station
WHERE t.match_method <> 'unmatched' AND t.total_voyageurs_2025 IS NOT NULL AND s.trains_operated >= getvariable('min_trains');

CREATE OR REPLACE TEMP TABLE duck_corr AS
WITH ranked AS (
    SELECT traffic, trains, pct_late, late15,
           (SELECT count(*) FROM points q WHERE q.traffic < p.traffic)
             + ((SELECT count(*) FROM points q WHERE q.traffic = p.traffic) + 1) / 2.0 AS rank_traffic,
           (SELECT count(*) FROM points q WHERE q.trains < p.trains)
             + ((SELECT count(*) FROM points q WHERE q.trains = p.trains) + 1) / 2.0 AS rank_trains,
           (SELECT count(*) FROM points q WHERE q.pct_late < p.pct_late)
             + ((SELECT count(*) FROM points q WHERE q.pct_late = p.pct_late) + 1) / 2.0 AS rank_late,
           (SELECT count(*) FROM points q WHERE q.late15 < p.late15)
             + ((SELECT count(*) FROM points q WHERE q.late15 = p.late15) + 1) / 2.0 AS rank_late15
    FROM points p
), r AS (
    SELECT count(*) AS n, corr(traffic, pct_late) AS pearson, corr(rank_traffic, rank_late) AS spearman,
           corr(trains, pct_late) AS pearson_trains, corr(rank_trains, rank_late) AS spearman_trains,
           corr(traffic, late15) AS pearson_over15, corr(rank_traffic, rank_late15) AS spearman_over15,
           corr(trains, late15) AS pearson_trains_over15, corr(rank_trains, rank_late15) AS spearman_trains_over15 FROM ranked
)
SELECT n, pearson, spearman, pearson_trains, spearman_trains, pearson_over15, spearman_over15, pearson_trains_over15, spearman_trains_over15,
       pearson * sqrt((n - 2) / (1 - pearson * pearson)) AS t_pearson,
       spearman * sqrt((n - 2) / (1 - spearman * spearman)) AS t_spearman,
       pearson_trains * sqrt((n - 2) / (1 - pearson_trains * pearson_trains)) AS t_pearson_trains,
       spearman_trains * sqrt((n - 2) / (1 - spearman_trains * spearman_trains)) AS t_spearman_trains,
       pearson_over15 * sqrt((n - 2) / (1 - pearson_over15 * pearson_over15)) AS t_pearson_over15,
       spearman_over15 * sqrt((n - 2) / (1 - spearman_over15 * spearman_over15)) AS t_spearman_over15,
       pearson_trains_over15 * sqrt((n - 2) / (1 - pearson_trains_over15 * pearson_trains_over15)) AS t_pearson_trains_over15,
       spearman_trains_over15 * sqrt((n - 2) / (1 - spearman_trains_over15 * spearman_trains_over15)) AS t_spearman_trains_over15
FROM r;

CREATE OR REPLACE TEMP TABLE diff_corr AS
SELECT 'correlation' AS key, 'duckdb=' || CAST(d AS VARCHAR) || ' spark=' || CAST(s AS VARCHAR) AS detail
FROM duck_corr d, read_parquet(getvariable('base') || '/gold/traffic_delay_correlation_2025/*.parquet') s
WHERE d.n <> s.n_stations
   OR differs(d.pearson, s.pearson, 0.001) OR differs(d.spearman, s.spearman, 0.001)
   OR differs(d.t_pearson, s.t_pearson, 0.01) OR differs(d.t_spearman, s.t_spearman, 0.01)
   OR differs(d.pearson_trains, s.pearson_trains, 0.001) OR differs(d.spearman_trains, s.spearman_trains, 0.001)
   OR differs(d.t_pearson_trains, s.t_pearson_trains, 0.01) OR differs(d.t_spearman_trains, s.t_spearman_trains, 0.01)
   OR differs(d.pearson_over15, s.pearson_over15, 0.001) OR differs(d.spearman_over15, s.spearman_over15, 0.001)
   OR differs(d.t_pearson_over15, s.t_pearson_over15, 0.01) OR differs(d.t_spearman_over15, s.t_spearman_over15, 0.01)
   OR differs(d.pearson_trains_over15, s.pearson_trains_over15, 0.001) OR differs(d.spearman_trains_over15, s.spearman_trains_over15, 0.001)
   OR differs(d.t_pearson_trains_over15, s.t_pearson_trains_over15, 0.01) OR differs(d.t_spearman_trains_over15, s.t_spearman_trains_over15, 0.01)
   OR coalesce(NOT (s.t_critical_5pct BETWEEN 1.96 AND 2.2), true)
   OR (abs(d.t_pearson) > s.t_critical_5pct) <> s.significant_5pct_pearson
   OR (abs(d.t_spearman) > s.t_critical_5pct) <> s.significant_5pct_spearman
   OR (abs(d.t_pearson_trains) > s.t_critical_5pct) <> s.significant_5pct_pearson_trains
   OR (abs(d.t_spearman_trains) > s.t_critical_5pct) <> s.significant_5pct_spearman_trains
   OR (abs(d.t_pearson_over15) > s.t_critical_5pct) <> s.significant_5pct_pearson_over15
   OR (abs(d.t_spearman_over15) > s.t_critical_5pct) <> s.significant_5pct_spearman_over15
   OR (abs(d.t_pearson_trains_over15) > s.t_critical_5pct) <> s.significant_5pct_pearson_trains_over15
   OR (abs(d.t_spearman_trains_over15) > s.t_critical_5pct) <> s.significant_5pct_spearman_trains_over15;

-- 8. Row counts of silver and quarantine against the rules re-implemented above
CREATE OR REPLACE TEMP TABLE diff_counts AS
SELECT 'silver rows' AS key, 'duckdb=' || (SELECT count(*) FROM clean) || ' spark=' || s AS detail
FROM (SELECT count(*) AS s FROM read_parquet(getvariable('base') || '/silver/regularite_tgv/*/*.parquet')) WHERE s <> (SELECT count(*) FROM clean)
UNION ALL
SELECT 'quarantine rows', 'duckdb=' || ((SELECT count(*) FROM raw) - (SELECT count(*) FROM valid_rows)) || ' spark=' || s
FROM (SELECT count(*) AS s FROM read_parquet(getvariable('base') || '/quarantine/regularite_tgv/*.parquet'))
WHERE s <> (SELECT count(*) FROM raw) - (SELECT count(*) FROM valid_rows);

-- 9. Report
SELECT year, service, round(pct_late, 2) AS pct_late, round(pct_cancelled, 2) AS pct_cancelled, round(cause_external, 2) AS external,
       round(cause_infrastructure, 2) AS infrastructure, round(cause_traffic_management, 2) AS traffic_management,
       round(cause_rolling_stock, 2) AS rolling_stock, round(cause_station_management, 2) AS station_management,
       round(cause_passenger_handling, 2) AS passenger_handling
FROM duck_yearly WHERE service = 'All' ORDER BY year;
SELECT n, round(pearson, 4) AS pearson, round(spearman, 3) AS spearman, round(t_pearson, 2) AS t_pearson, round(t_spearman, 2) AS t_spearman,
       round(pearson_trains, 4) AS pearson_trains, round(spearman_trains, 3) AS spearman_trains,
       round(t_pearson_trains, 2) AS t_pearson_trains, round(t_spearman_trains, 2) AS t_spearman_trains FROM duck_corr;
-- same, against pct_late_over_15 (uniform 15-minute threshold)
SELECT n, round(pearson_over15, 4) AS pearson_over15, round(spearman_over15, 3) AS spearman_over15,
       round(t_pearson_over15, 2) AS t_pearson_over15, round(t_spearman_over15, 2) AS t_spearman_over15,
       round(pearson_trains_over15, 4) AS pearson_trains_over15, round(spearman_trains_over15, 3) AS spearman_trains_over15,
       round(t_pearson_trains_over15, 2) AS t_pearson_trains_over15, round(t_spearman_trains_over15, 2) AS t_spearman_trains_over15 FROM duck_corr;
-- validity of the route ranking (same figures as the line printed by gold.py): top 10 kept under the uniform 15-minute
-- threshold, Spearman = Pearson on average ranks (rank() gives the smallest rank of a tie group, + (group size - 1) / 2)
-- The top 10 overlap is computed on the base routes (no ' #k' suffix of src/scale/scale_csv.py), ranked again among themselves:
-- the scale copies tie with their base route and would fill the top 10 with tied copies of the first rank. Spearman: all rows.
WITH avg_ranks AS (
    SELECT rank + (count(*) OVER (PARTITION BY rank) - 1) / 2.0 AS avg_rank,
           rank_over_15 + (count(*) OVER (PARTITION BY rank_over_15) - 1) / 2.0 AS avg_rank_over_15
    FROM duck_routes),
base AS (
    SELECT rank() OVER (ORDER BY rank) AS base_rank, rank() OVER (ORDER BY rank_over_15) AS base_rank_over_15
    FROM duck_routes WHERE NOT regexp_matches(route, ' #[0-9]+$'))
SELECT 'UNIFORM15 ' || (SELECT count(*) FILTER (WHERE base_rank <= 10 AND base_rank_over_15 <= 10) FROM base) || '/'
       || (SELECT count(*) FILTER (WHERE base_rank <= 10) FROM base)
       || ' of the official top 10 stay in the top 10 under the uniform 15-min threshold, Spearman(rank, rank_over_15) = '
       || round(corr(avg_rank, avg_rank_over_15), 3) || ' over ' || count(*) || ' routes' AS line
FROM avg_ranks;

CREATE OR REPLACE TEMP TABLE checks AS
SELECT 1 AS n, 'yearly_punctuality' AS name, (SELECT count(*) FROM duck_yearly) AS compared, (SELECT count(*) FROM diff_yearly) AS differing,
       (SELECT string_agg(key || ': ' || detail, E'\n    ') FROM diff_yearly) AS detail
UNION ALL SELECT 2, 'routes_2025', (SELECT count(*) FROM duck_routes), (SELECT count(*) FROM diff_routes), (SELECT string_agg(key || ': ' || detail, E'\n    ') FROM diff_routes)
UNION ALL SELECT 3, 'departure_stations_2025', (SELECT count(*) FROM duck_stations), (SELECT count(*) FROM diff_stations), (SELECT string_agg(key || ': ' || detail, E'\n    ') FROM diff_stations)
UNION ALL SELECT 4, 'station_mapping', (SELECT count(*) FROM duck_traffic), (SELECT count(*) FROM diff_mapping), (SELECT string_agg(key || ': ' || detail, E'\n    ') FROM diff_mapping)
UNION ALL SELECT 5, 'mapping_rules', (SELECT count(*) FROM manual_map) + (SELECT count(*) FROM links), (SELECT count(*) FROM diff_mapping_rules), (SELECT string_agg(key || ': ' || detail, E'\n    ') FROM diff_mapping_rules)
UNION ALL SELECT 6, 'traffic_delay_correlation_2025', (SELECT count(*) FROM duck_corr), (SELECT count(*) FROM diff_corr), (SELECT string_agg(key || ': ' || detail, E'\n    ') FROM diff_corr)
UNION ALL SELECT 7, 'row_counts', 2, (SELECT count(*) FROM diff_counts), (SELECT string_agg(key || ': ' || detail, E'\n    ') FROM diff_counts);

SELECT line FROM (
    SELECT n, 'CHECK ' || name || ': ' ||
           CASE WHEN differing = 0 AND compared > 0 THEN 'OK (' || compared || ' rows compared)'
                WHEN compared = 0 THEN 'FAILED, nothing compared'
                ELSE 'FAILED, ' || differing || ' differing rows' || E'\n    ' || detail END AS line
    FROM checks
    UNION ALL
    SELECT 99, CASE WHEN (SELECT bool_and(differing = 0 AND compared > 0) FROM checks)
                    THEN 'VERIFICATION OK' ELSE 'VERIFICATION FAILED' END
) ORDER BY n;
