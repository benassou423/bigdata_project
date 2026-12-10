-- Scale test, check 2 of 2 (timed by run_scale.sh): DuckDB recomputes the whole yearly table from the RAW xN CSV (blocking rules,
-- deduplication on (month, service, departure, arrival), cause shares, grouping sets, same rules as verify/verify_duckdb.sql section 3)
-- and compares it with the gold table written by the Spark Jobs of the xN copy. This is the "DuckDB on the raw file" time.
-- Variables set by run_scale.sh: src (the xN CSV on S3) and out (scale_xN/gold/yearly_punctuality).
SET TimeZone = 'UTC';
SET threads = 2;
SET memory_limit = '700MB';  -- the vscode pod has a 2000Mi limit and code-server already uses about 1 GB

CREATE OR REPLACE MACRO differs(a, b, tol) AS coalesce(abs(a - b) > tol, a IS DISTINCT FROM b);

CREATE TEMP TABLE valid AS
SELECT date, CAST(left(date, 4) AS INTEGER) AS year, service, nb_train_prevu AS scheduled, nb_annulation AS cancelled,
       nb_train_prevu - nb_annulation AS operated, nb_train_retard_arrivee AS late,
       coalesce(prct_cause_externe, 0) AS c1, coalesce(prct_cause_infra, 0) AS c2, coalesce(prct_cause_gestion_trafic, 0) AS c3,
       coalesce(prct_cause_materiel_roulant, 0) AS c4, coalesce(prct_cause_gestion_gare, 0) AS c5,
       coalesce(prct_cause_prise_en_charge_voyageurs, 0) AS c6
FROM read_csv(
    getvariable('src'),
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
    })
WHERE nb_train_prevu IS NOT NULL AND nb_annulation IS NOT NULL AND nb_train_retard_arrivee IS NOT NULL
  AND nb_train_prevu > 0 AND nb_annulation <= nb_train_prevu AND nb_train_retard_arrivee <= nb_train_prevu - nb_annulation
QUALIFY row_number() OVER (
    PARTITION BY date, service, upper(trim(gare_depart)), upper(trim(gare_arrivee))
    ORDER BY nb_train_prevu DESC, nb_annulation ASC, nb_train_retard_arrivee DESC, retard_moyen_arrivee DESC NULLS LAST) = 1;

CREATE TEMP TABLE clean AS
SELECT *, c1 + c2 + c3 + c4 + c5 + c6 AS cause_total,
       CASE WHEN c1 + c2 + c3 + c4 + c5 + c6 > 0 THEN late END AS late_with_causes  -- null: row left out of the shares
FROM valid;

CREATE TEMP TABLE duck_yearly AS
SELECT year, coalesce(service, 'All') AS service, sum(operated) AS trains_operated, sum(late) AS late_arrivals,
       100.0 * sum(late) / sum(operated) AS pct_late, 100.0 * sum(cancelled) / sum(scheduled) AS pct_cancelled,
       100.0 * sum(c1 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_external,
       100.0 * sum(c2 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_infrastructure,
       100.0 * sum(c3 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_traffic_management,
       100.0 * sum(c4 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_rolling_stock,
       100.0 * sum(c5 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_station_management,
       100.0 * sum(c6 / cause_total * late_with_causes) / sum(late_with_causes) AS cause_passenger_handling
FROM clean GROUP BY GROUPING SETS ((year, service), (year));

SELECT year, trains_operated, late_arrivals FROM duck_yearly WHERE service = 'All' ORDER BY year;

CREATE TEMP TABLE differences AS
SELECT coalesce(d.year, s.year) || ' ' || coalesce(d.service, s.service) AS key
FROM duck_yearly d FULL OUTER JOIN read_parquet(getvariable('out') || '/*.parquet') s ON d.year = s.year AND d.service = s.service
WHERE d.year IS NULL OR s.year IS NULL OR d.trains_operated <> s.trains_operated OR d.late_arrivals <> s.late_arrivals
   OR differs(d.pct_late, s.pct_late, 0.011) OR differs(d.pct_cancelled, s.pct_cancelled, 0.011)
   OR differs(d.cause_external, s.cause_external, 0.011) OR differs(d.cause_infrastructure, s.cause_infrastructure, 0.011)
   OR differs(d.cause_traffic_management, s.cause_traffic_management, 0.011) OR differs(d.cause_rolling_stock, s.cause_rolling_stock, 0.011)
   OR differs(d.cause_station_management, s.cause_station_management, 0.011) OR differs(d.cause_passenger_handling, s.cause_passenger_handling, 0.011);

SELECT CASE WHEN (SELECT count(*) FROM duck_yearly) > 0 AND NOT EXISTS (SELECT 1 FROM differences)
            THEN 'DUCKDB SCALE CHECK OK: ' || (SELECT count(*) FROM duck_yearly) || ' yearly rows recomputed from the raw file, same as the Spark gold table'
            ELSE error('DuckDB and Spark disagree on the yearly table of the scaled file') END AS validation;
