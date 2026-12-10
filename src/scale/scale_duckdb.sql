-- Scale test, DuckDB side: the yearly totals of the 100x file (read from S3, same columns and blocking rules as
-- bench/duckdb_pipeline.sql and silver.py), compared with what the Spark Job wrote to scale_x100/gold_yearly.
-- Variables set by run_scale.sh: src (the 100x CSV on S3) and out (scale_x100/gold_yearly, Parquet).
SET TimeZone = 'UTC';
SET threads = 2;
SET memory_limit = '700MB';  -- the vscode pod has a 2000Mi limit and code-server already uses about 1 GB

CREATE TEMP TABLE duck AS
SELECT CAST(left(trim(date), 4) AS INTEGER) AS year,
       sum(nb_train_prevu - nb_annulation) AS trains_operated,
       sum(nb_train_retard_arrivee) AS late_arrivals,
       count(*) AS rows_read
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
WHERE nb_train_prevu > 0
  AND nb_annulation <= nb_train_prevu
  AND nb_train_retard_arrivee <= nb_train_prevu - nb_annulation
GROUP BY year;

SELECT year, trains_operated, late_arrivals FROM duck ORDER BY year;

CREATE TEMP TABLE differences AS
SELECT coalesce(d.year, s.year) AS year, d.trains_operated AS duckdb_trains, s.trains_operated AS spark_trains,
       d.late_arrivals AS duckdb_late, s.late_arrivals AS spark_late
FROM duck d FULL OUTER JOIN read_parquet(getvariable('out') || '/*.parquet') s ON d.year = s.year
WHERE d.year IS NULL OR s.year IS NULL
   OR d.trains_operated <> s.trains_operated OR d.late_arrivals <> s.late_arrivals;

SELECT CASE WHEN (SELECT count(*) FROM duck) > 0 AND NOT EXISTS (SELECT 1 FROM differences)
            THEN 'DUCKDB SCALE CHECK OK: same yearly totals as the Spark Job'
            ELSE error('DuckDB and Spark disagree on the 100x yearly totals') END AS validation;
