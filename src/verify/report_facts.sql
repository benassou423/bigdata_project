-- Figures quoted in report/report.html that no log under evidence/logs/ shows: recomputed with DuckDB from the RAW
-- bronze CSV, one line "FACT <name> = <value>" per figure (the report value is given in the comment of each block).
-- Same conventions as verify_duckdb.sql (explicit columns, BOM skipped by DuckDB, ';' delimiter, quote/escape ").
-- Variables set by run_facts.sh: regularite (path or S3 URL of the raw AQST file) and mapping (station_mapping_manual.csv).

SET TimeZone = 'UTC';

CREATE OR REPLACE TEMP TABLE raw AS  -- read once, used by every fact
SELECT * FROM read_csv(
    getvariable('regularite'),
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

-- Same blocking rules and dedup key as silver.py / verify_duckdb.sql (quarantine = raw minus clean).
CREATE OR REPLACE TEMP TABLE clean AS
SELECT date, CAST(left(date, 4) AS INTEGER) AS year, service,
       upper(trim(gare_depart)) AS departure_station, upper(trim(gare_arrivee)) AS arrival_station,
       nb_train_prevu AS scheduled, nb_annulation AS cancelled, nb_train_prevu - nb_annulation AS operated,
       nb_train_retard_arrivee AS late, retard_moyen_arrivee
FROM raw
WHERE nb_train_prevu IS NOT NULL AND nb_annulation IS NOT NULL AND nb_train_retard_arrivee IS NOT NULL
  AND nb_train_prevu > 0 AND nb_annulation <= nb_train_prevu
  AND nb_train_retard_arrivee <= nb_train_prevu - nb_annulation
QUALIFY row_number() OVER (
    PARTITION BY date, service, departure_station, arrival_station
    ORDER BY scheduled DESC, cancelled ASC, late DESC, retard_moyen_arrivee DESC NULLS LAST) = 1;

-- Raw route-months that share (month, departure, arrival) with another row: apparent duplicates (report: 42 pairs, 84 rows).
CREATE OR REPLACE TEMP TABLE shared_route_month AS
SELECT date, upper(trim(gare_depart)) AS dep, upper(trim(gare_arrivee)) AS arr,
       count(*) AS n_rows, count(DISTINCT service) AS n_services
FROM raw GROUP BY ALL HAVING count(*) > 1;

-- National routes of 2025 with at least min_trains operated trains (variable set by run_facts.sh), ranked from the least punctual (as gold/routes_2025).
CREATE OR REPLACE TEMP TABLE routes_2025 AS
SELECT rank() OVER (ORDER BY pct_late DESC) AS rank, route, trains_operated, pct_late
FROM (SELECT departure_station || ' - ' || arrival_station AS route, sum(operated) AS trains_operated,
             100.0 * sum(late) / sum(operated) AS pct_late
      FROM clean WHERE year = 2025 AND service = 'National' GROUP BY route HAVING sum(operated) >= getvariable('min_trains'));

CREATE OR REPLACE TEMP TABLE cancelled_2018 AS
SELECT right(date, 2) AS month, sum(cancelled) AS cancelled FROM clean WHERE year = 2018 GROUP BY month;

-- National route-months of 2026 with a cause sum > 0, six cause shares normalised to 100 (as gold.py); used by the 2026 series-break facts.
CREATE OR REPLACE TEMP TABLE causes_2026 AS
SELECT date, nb_train_retard_arrivee AS late,
       (coalesce(prct_cause_infra, 0) + coalesce(prct_cause_gestion_trafic, 0)) / cs AS infra_traffic,
       coalesce(prct_cause_gestion_gare, 0) / cs AS station
FROM (SELECT *, coalesce(prct_cause_externe, 0) + coalesce(prct_cause_infra, 0) + coalesce(prct_cause_gestion_trafic, 0)
             + coalesce(prct_cause_materiel_roulant, 0) + coalesce(prct_cause_gestion_gare, 0)
             + coalesce(prct_cause_prise_en_charge_voyageurs, 0) AS cs
      FROM raw WHERE service = 'National' AND left(date, 4) = '2026')
WHERE cs > 0;

SELECT 'FACT ' || name || ' = ' || value AS line FROM (
    -- section 3, quality table: 12,907 rows, 351 multi-line comments, 73 quarantined of which 50 in April 2020
    SELECT 1 AS n, 'raw_rows' AS name, CAST(count(*) AS VARCHAR) AS value FROM raw
    UNION ALL SELECT 2, 'multiline_comment_rows', CAST(count(*) AS VARCHAR) FROM raw
      WHERE regexp_matches(coalesce(commentaire_annulation, '') || coalesce(commentaire_retards_depart, '')
                           || coalesce(commentaires_retard_arrivee, ''), '[\r\n]')
    UNION ALL SELECT 3, 'quarantined_rows', CAST((SELECT count(*) FROM raw) - (SELECT count(*) FROM clean) AS VARCHAR)
    UNION ALL SELECT 4, 'quarantined_rows_2020_04', CAST(count(*) AS VARCHAR) FROM raw
      WHERE date = '2020-04' AND nb_train_prevu = 0
    UNION ALL SELECT 5, 'example_2020_04_PARIS_MONTPARNASSE_ST_MALO_scheduled_cancelled',
      coalesce(string_agg(nb_train_prevu || ' scheduled, ' || nb_annulation || ' cancelled', '; '), 'not found') FROM raw
      WHERE date = '2020-04' AND upper(trim(gare_depart)) = 'PARIS MONTPARNASSE' AND upper(trim(gare_arrivee)) = 'ST MALO'
    -- apparent duplicates: 42 pairs (month, route) in 2025-07/08/09, one National and one International row each
    UNION ALL SELECT 6, 'apparent_duplicate_pairs', CAST(count(*) AS VARCHAR) FROM shared_route_month
    UNION ALL SELECT 7, 'apparent_duplicate_rows', CAST(coalesce(sum(n_rows), 0) AS VARCHAR) FROM shared_route_month
    UNION ALL SELECT 8, 'apparent_duplicate_months', string_agg(DISTINCT date, ' ' ORDER BY date) FROM shared_route_month
    UNION ALL SELECT 9, 'apparent_duplicate_pairs_with_two_services', CAST(count(*) AS VARCHAR) FROM shared_route_month
      WHERE n_services = n_rows
    UNION ALL SELECT 10, 'duplicate_rows_on_key_month_service_route', CAST(count(*) AS VARCHAR) FROM (
      SELECT 1 FROM raw GROUP BY date, service, upper(trim(gare_depart)), upper(trim(gare_arrivee)) HAVING count(*) > 1)
    UNION ALL SELECT 11, 'example_2025_07_PARIS_LYON_DIJON_VILLE_trains_by_service',
      coalesce(string_agg(service || ' ' || nb_train_prevu, ', ' ORDER BY service), 'not found') FROM raw
      WHERE date = '2025-07' AND upper(trim(gare_depart)) = 'PARIS LYON' AND upper(trim(gare_arrivee)) = 'DIJON VILLE'
    -- section 4: cancellations of 2018 (peak April-June, 11,841 cancelled trains in April)
    UNION ALL SELECT 12, 'cancelled_trains_2018_04', CAST(coalesce(max(cancelled) FILTER (WHERE month = '04'), 0) AS VARCHAR) FROM cancelled_2018
    UNION ALL SELECT 13, 'cancelled_trains_2018_05', CAST(coalesce(max(cancelled) FILTER (WHERE month = '05'), 0) AS VARCHAR) FROM cancelled_2018
    UNION ALL SELECT 14, 'cancelled_trains_2018_06', CAST(coalesce(max(cancelled) FILTER (WHERE month = '06'), 0) AS VARCHAR) FROM cancelled_2018
    UNION ALL SELECT 15, 'cancelled_trains_2018_peak_month', arg_max(month, cancelled) FROM cancelled_2018
    UNION ALL SELECT 16, 'cancelled_trains_april_other_years_max_year_value', arg_max(year, c) || ' ' || max(c)
      FROM (SELECT year, sum(cancelled) AS c FROM clean WHERE right(date, 2) = '04' AND year <> 2018 GROUP BY year)
    -- 2025 routes: best of the 104 ranked routes (report: STRASBOURG -> NANTES 7.88 %)
    UNION ALL SELECT 17, 'routes_2025_ranked', CAST(count(*) AS VARCHAR) FROM routes_2025
    UNION ALL SELECT 18, 'routes_2025_best_route', arg_min(route, pct_late) FROM routes_2025
    UNION ALL SELECT 19, 'routes_2025_best_route_pct_late', CAST(round(min(pct_late), 2) AS VARCHAR) FROM routes_2025
    UNION ALL SELECT 20, 'routes_2025_worst_route', arg_max(route, pct_late) FROM routes_2025
    UNION ALL SELECT 21, 'routes_2025_worst_route_pct_late', CAST(round(max(pct_late), 2) AS VARCHAR) FROM routes_2025
    -- cause percentages: late-weighted sum of the six raw percentages in 2018, without normalisation (report: 97.1 %)
    UNION ALL SELECT 22, 'cause_percentages_weighted_sum_2018_pct_without_normalisation', CAST(round(
        sum((coalesce(prct_cause_externe, 0) + coalesce(prct_cause_infra, 0) + coalesce(prct_cause_gestion_trafic, 0)
             + coalesce(prct_cause_materiel_roulant, 0) + coalesce(prct_cause_gestion_gare, 0)
             + coalesce(prct_cause_prise_en_charge_voyageurs, 0)) * nb_train_retard_arrivee) / sum(nb_train_retard_arrivee), 1) AS VARCHAR)
      FROM raw WHERE left(date, 4) = '2018' AND nb_train_prevu > 0 AND nb_annulation <= nb_train_prevu
        AND nb_train_retard_arrivee <= nb_train_prevu - nb_annulation
    -- examples of the quality table
    UNION ALL SELECT 23, 'example_2018_03_MARSEILLE_ST_CHARLES_TOURCOING_causes_sum',
      coalesce(string_agg(CAST(coalesce(prct_cause_externe, 0) + coalesce(prct_cause_infra, 0) + coalesce(prct_cause_gestion_trafic, 0)
        + coalesce(prct_cause_materiel_roulant, 0) + coalesce(prct_cause_gestion_gare, 0)
        + coalesce(prct_cause_prise_en_charge_voyageurs, 0) AS VARCHAR), '; '), 'not found') FROM raw
      WHERE date = '2018-03' AND upper(trim(gare_depart)) = 'MARSEILLE ST CHARLES' AND upper(trim(gare_arrivee)) = 'TOURCOING'
    UNION ALL SELECT 24, 'example_2018_01_GRENOBLE_PARIS_LYON_late_over_15_vs_late',
      coalesce(string_agg(nb_train_retard_sup_15 || ' vs ' || nb_train_retard_arrivee, '; '), 'not found') FROM raw
      WHERE date = '2018-01' AND upper(trim(gare_depart)) = 'GRENOBLE' AND upper(trim(gare_arrivee)) = 'PARIS LYON'
    UNION ALL SELECT 25, 'example_2019_11_NIMES_PARIS_LYON_mean_delay_late_trains_min',
      coalesce(string_agg(CAST(round(retard_moyen_arrivee, 1) AS VARCHAR), '; '), 'not found') FROM raw
      WHERE date = '2019-11' AND upper(trim(gare_depart)) = 'NIMES' AND upper(trim(gare_arrivee)) = 'PARIS LYON'
    UNION ALL SELECT 26, 'months_in_2026', CAST(count(DISTINCT date) AS VARCHAR) FROM raw WHERE left(date, 4) = '2026'
    -- station mapping: 14 stations listed, PARIS VAUGIRARD without 2025 national departure
    UNION ALL SELECT 27, 'mapping_file_distinct_stations', CAST(count(DISTINCT aqst_station) AS VARCHAR)
      FROM read_csv(getvariable('mapping'), delim = ';', header = true)
    UNION ALL SELECT 28, 'PARIS_VAUGIRARD_national_departures_2025', CAST(count(*) AS VARCHAR) FROM clean
      WHERE departure_station = 'PARIS VAUGIRARD' AND year = 2025 AND service = 'National'
    -- section 4, 2026 series break (report: infrastructure + traffic management 41.2 % of late trains in 2026-01..04, 9.5 % in 2026-05..09; station 9.0 -> 26.3 %)
    UNION ALL SELECT 29, 'national_2026_infra_plus_traffic_share_pct_months_01_to_04', CAST(round(100 * sum(infra_traffic * late) / sum(late), 1) AS VARCHAR)
      FROM causes_2026 WHERE date <= '2026-04'
    UNION ALL SELECT 30, 'national_2026_infra_plus_traffic_share_pct_months_05_to_09', CAST(round(100 * sum(infra_traffic * late) / sum(late), 1) AS VARCHAR)
      FROM causes_2026 WHERE date >= '2026-05'
    UNION ALL SELECT 31, 'national_2026_station_share_pct_months_01_to_04_vs_05_to_09',
      (SELECT CAST(round(100 * sum(station * late) / sum(late), 1) AS VARCHAR) FROM causes_2026 WHERE date <= '2026-04') || ' vs '
      || (SELECT CAST(round(100 * sum(station * late) / sum(late), 1) AS VARCHAR) FROM causes_2026 WHERE date >= '2026-05')
    -- National 2026 rows whose six causes sum to 0 or not to 100 (+-1): 12 (3 at 0)
    UNION ALL SELECT 32, 'national_2026_rows_causes_sum_not_100', CAST(count(*) AS VARCHAR) FROM raw
      WHERE service = 'National' AND left(date, 4) = '2026'
        AND abs(coalesce(prct_cause_externe, 0) + coalesce(prct_cause_infra, 0) + coalesce(prct_cause_gestion_trafic, 0)
              + coalesce(prct_cause_materiel_roulant, 0) + coalesce(prct_cause_gestion_gare, 0)
              + coalesce(prct_cause_prise_en_charge_voyageurs, 0) - 100) > 1
    -- inconsistent threshold counts of the raw file (all raw rows): late_over_60 > late_over_30 (report: 354 rows, 2025-01..03) and a negative late_over_30 (43 rows)
    UNION ALL SELECT 33, 'rows_late_over_60_greater_than_late_over_30', CAST(count(*) AS VARCHAR) FROM raw
      WHERE nb_train_retard_sup_60 > nb_train_retard_sup_30
    UNION ALL SELECT 34, 'rows_late_over_60_greater_than_late_over_30_months', coalesce(string_agg(DISTINCT date, ' ' ORDER BY date), 'none') FROM raw
      WHERE nb_train_retard_sup_60 > nb_train_retard_sup_30
    UNION ALL SELECT 35, 'rows_negative_late_over_30', CAST(count(*) AS VARCHAR) FROM raw
      WHERE nb_train_retard_sup_30 < 0
    UNION ALL SELECT 36, 'rows_negative_late_over_30_months', coalesce(string_agg(DISTINCT date, ' ' ORDER BY date), 'none') FROM raw
      WHERE nb_train_retard_sup_30 < 0
    UNION ALL SELECT 37, 'example_2025_01_FRANCFORT_PARIS_EST_late_over_15_30_60',
      coalesce(string_agg('over15 ' || nb_train_retard_sup_15 || ', over30 ' || nb_train_retard_sup_30 || ', over60 ' || nb_train_retard_sup_60, '; '), 'not found') FROM raw
      WHERE date = '2025-01' AND upper(trim(gare_depart)) = 'FRANCFORT' AND upper(trim(gare_arrivee)) = 'PARIS EST'
    UNION ALL SELECT 38, 'example_2025_01_LAUSANNE_PARIS_LYON_late_over_15_30_60',
      coalesce(string_agg('over15 ' || nb_train_retard_sup_15 || ', over30 ' || nb_train_retard_sup_30 || ', over60 ' || nb_train_retard_sup_60, '; '), 'not found') FROM raw
      WHERE date = '2025-01' AND upper(trim(gare_depart)) = 'LAUSANNE' AND upper(trim(gare_arrivee)) = 'PARIS LYON'
    -- International rows per year, and how many have late arrivals = late_over_15 (2021-2024 and 2026: all of them; 2018-2020 and 2025: only some)
    UNION ALL SELECT 100 + year - 2018, 'international_rows_late_equals_late_over_15_' || year, rows || ' rows, ' || equal || ' with late = late_over_15'
      FROM (SELECT CAST(left(date, 4) AS INTEGER) AS year, count(*) AS rows,
                   count(*) FILTER (WHERE nb_train_retard_arrivee = nb_train_retard_sup_15) AS equal
            FROM raw WHERE service = 'International' GROUP BY year)
) ORDER BY n;
