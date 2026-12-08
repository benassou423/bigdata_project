-- Independent check of the Spark gold tables: recompute the main results with DuckDB directly from the RAW
-- bronze CSV (not from silver), re-implementing the data quality rules in SQL, then compare with the Spark Parquet.
-- Expects the variable 'base' (e.g. s3://my-bucket/project), set by run_verify.sh with SET VARIABLE base = '...'.
-- The S3 access comes from the persistent DuckDB secret s3_onyxia_connection (see run_verify.sh).

SET TimeZone = 'UTC';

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

-- 2. Same rules as silver.py: keep rows with scheduled trains, cancellations <= scheduled, late arrivals <= operated;
-- one row per (month, service, departure, arrival), the one with the most scheduled trains then fewest cancellations
-- then most late arrivals then largest mean delay.
CREATE OR REPLACE TEMP TABLE clean AS
SELECT CAST(left(date, 4) AS INTEGER) AS year,
       service,
       upper(trim(gare_depart)) AS departure_station,
       upper(trim(gare_arrivee)) AS arrival_station,
       nb_train_prevu AS scheduled,
       nb_annulation AS cancelled,
       nb_train_prevu - nb_annulation AS operated,
       nb_train_retard_arrivee AS late
FROM raw
WHERE nb_train_prevu > 0
  AND nb_annulation <= nb_train_prevu
  AND nb_train_retard_arrivee <= nb_train_prevu - nb_annulation
QUALIFY row_number() OVER (
    PARTITION BY date, service, upper(trim(gare_depart)), upper(trim(gare_arrivee))
    ORDER BY nb_train_prevu DESC, nb_annulation ASC, nb_train_retard_arrivee DESC, retard_moyen_arrivee DESC NULLS LAST) = 1;

SELECT count(*) AS clean_rows FROM clean;

-- 3. Yearly punctuality, all services
CREATE OR REPLACE TEMP TABLE duck_yearly AS
SELECT year, 100.0 * sum(late) / sum(operated) AS pct_late, sum(operated) AS trains_operated
FROM clean GROUP BY year;

-- 4. Worst national routes of 2025 (at least 500 operated trains), same threshold as gold.py
CREATE OR REPLACE TEMP TABLE duck_routes AS
SELECT rank() OVER (ORDER BY pct_late DESC) AS rank, route, pct_late, trains_operated
FROM (
    SELECT departure_station || ' - ' || arrival_station AS route,
           100.0 * sum(late) / sum(operated) AS pct_late, sum(operated) AS trains_operated
    FROM clean WHERE year = 2025 AND service = 'National'
    GROUP BY route HAVING sum(operated) >= 500)
QUALIFY rank <= 10;

-- 5. Compare with the Spark gold Parquet (tolerance 0.01 point on pct_late, which Spark rounds to 2 decimals)
CREATE OR REPLACE TEMP TABLE diff_yearly AS
SELECT coalesce(d.year, s.year) AS year, d.pct_late AS duckdb_pct_late, s.pct_late AS spark_pct_late,
       d.trains_operated AS duckdb_operated, s.trains_operated AS spark_operated
FROM duck_yearly d
FULL OUTER JOIN (
    SELECT year, pct_late, trains_operated
    FROM read_parquet(getvariable('base') || '/gold/yearly_punctuality/*.parquet') WHERE service = 'All') s
  ON d.year = s.year
WHERE d.year IS NULL OR s.year IS NULL
   OR abs(d.pct_late - s.pct_late) > 0.01 OR d.trains_operated <> s.trains_operated;

CREATE OR REPLACE TEMP TABLE diff_routes AS
SELECT coalesce(d.route, s.route) AS route, d.rank AS duckdb_rank, s.rank AS spark_rank,
       d.pct_late AS duckdb_pct_late, s.pct_late AS spark_pct_late
FROM duck_routes d
FULL OUTER JOIN (
    SELECT rank, route, pct_late
    FROM read_parquet(getvariable('base') || '/gold/routes_2025/*.parquet') WHERE rank <= 10) s
  ON d.route = s.route
WHERE d.route IS NULL OR s.route IS NULL OR d.rank <> s.rank OR abs(d.pct_late - s.pct_late) > 0.01;

-- 6. Report
SELECT year, round(pct_late, 2) AS duckdb_pct_late FROM duck_yearly ORDER BY year;
SELECT rank, route, round(pct_late, 2) AS pct_late, trains_operated FROM duck_routes ORDER BY rank;
SELECT 'DIFFERENCES yearly_punctuality' AS check, * FROM diff_yearly;
SELECT 'DIFFERENCES routes_2025 top 10' AS check, * FROM diff_routes;
SELECT CASE WHEN (SELECT count(*) FROM diff_yearly) + (SELECT count(*) FROM diff_routes) = 0
            THEN 'VERIFICATION OK' ELSE 'VERIFICATION FAILED' END AS result;
