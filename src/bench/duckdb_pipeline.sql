-- DuckDB-only version of the pipeline, for the engine benchmark (bench_engines.sh): reads the raw bronze CSV,
-- applies the same blocking data quality rules as silver.py and writes the yearly punctuality table as Parquet.
-- It does less work than the Spark pipeline (no silver, quarantine, stations or other gold tables).
-- The placeholder __BASE__ (e.g. s3://my-bucket/project) is replaced by sed in bench_engines.sh, because COPY ... TO
-- needs a literal path. Deduplication is left out: there is no duplicate key in this data (see silver.py).

SET TimeZone = 'UTC';

COPY (
    SELECT CAST(left(date, 4) AS INTEGER) AS year,
           sum(nb_train_prevu - nb_annulation) AS trains_operated,
           sum(nb_train_retard_arrivee) AS late_arrivals,
           round(100.0 * sum(nb_train_retard_arrivee) / sum(nb_train_prevu - nb_annulation), 2) AS pct_late
    FROM read_csv(
        '__BASE__/bronze/regularite_tgv/regularite-mensuelle-tgv-aqst.csv',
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
    GROUP BY year
    ORDER BY year
) TO '__BASE__/bench_duckdb/yearly_punctuality.parquet' (FORMAT parquet);
