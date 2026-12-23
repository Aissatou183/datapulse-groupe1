-- DDL Iceberg du catalogue lake (JDBC sur PostgreSQL).
-- Référence extraite du code : les jobs créent ces tables eux-mêmes au démarrage.

CREATE NAMESPACE IF NOT EXISTS lake.bronze;
CREATE NAMESPACE IF NOT EXISTS lake.silver;
CREATE NAMESPACE IF NOT EXISTS lake.gold;

-- Batch : ingestion/era5/charger_bronze.py, spark/batch/bronze_to_silver.py, silver_to_gold.py
CREATE TABLE IF NOT EXISTS lake.bronze.era5_horaire (
departement STRING, latitude DOUBLE, longitude DOUBLE,
heure_iso STRING,
temperature_2m DOUBLE, relative_humidity_2m DOUBLE, precipitation DOUBLE,
soil_moisture_0_to_7cm DOUBLE, et0_fao_evapotranspiration DOUBLE,
fichier_source STRING, date_ingestion STRING, annee INT)
USING iceberg
PARTITIONED BY (annee);

CREATE TABLE IF NOT EXISTS lake.silver.era5_horaire (
departement STRING, latitude DOUBLE, longitude DOUBLE,
heure TIMESTAMP,
temperature_2m DOUBLE, relative_humidity_2m DOUBLE, precipitation DOUBLE,
soil_moisture_0_to_7cm DOUBLE, et0_fao_evapotranspiration DOUBLE,
fichier_source STRING, date_ingestion DATE, annee INT)
USING iceberg
PARTITIONED BY (annee);

CREATE TABLE IF NOT EXISTS lake.silver.quarantaine (
departement STRING, latitude DOUBLE, longitude DOUBLE,
heure_iso STRING,
temperature_2m DOUBLE, relative_humidity_2m DOUBLE, precipitation DOUBLE,
soil_moisture_0_to_7cm DOUBLE, et0_fao_evapotranspiration DOUBLE,
fichier_source STRING, date_ingestion DATE, annee INT,
motif_rejet STRING, date_rejet DATE)
USING iceberg
PARTITIONED BY (annee);

CREATE TABLE IF NOT EXISTS lake.gold.dim_temps (
heure TIMESTAMP, date DATE, annee INT, mois INT, jour INT,
heure_du_jour INT, saison STRING)
USING iceberg;

CREATE TABLE IF NOT EXISTS lake.gold.fait_meteo_horaire (
id_departement INT, heure TIMESTAMP, annee INT,
temperature_2m DOUBLE, relative_humidity_2m DOUBLE, precipitation DOUBLE,
soil_moisture_0_to_7cm DOUBLE, et0_fao_evapotranspiration DOUBLE)
USING iceberg
PARTITIONED BY (annee);

CREATE TABLE IF NOT EXISTS lake.gold.quarantaine (
departement STRING, heure TIMESTAMP, annee INT, date_ingestion DATE,
motif_rejet STRING, date_rejet DATE)
USING iceberg
PARTITIONED BY (annee);

-- Recréées à chaque exécution (createOrReplace) : dimensions et indicateurs batch
CREATE TABLE IF NOT EXISTS lake.gold.dim_region (
    id_region INT, nom_region STRING
) USING iceberg;

CREATE TABLE IF NOT EXISTS lake.gold.dim_departement (
    id_departement INT, nom_departement STRING, latitude DOUBLE, longitude DOUBLE, id_region INT
) USING iceberg;

CREATE TABLE IF NOT EXISTS lake.gold.ind_temperature_mensuelle (
    region STRING, annee INT, mois INT, periode DATE, temp_moy DOUBLE, normale DOUBLE, ecart DOUBLE, nb_annees INT
) USING iceberg;

CREATE TABLE IF NOT EXISTS lake.gold.ind_pluie_hivernage (
    region STRING, annee INT, debut DATE, cumul_mm DOUBLE, moyenne_mm DOUBLE, ecart_mm DOUBLE, ecart_pct DOUBLE, nb_annees INT
) USING iceberg;

CREATE TABLE IF NOT EXISTS lake.gold.ind_forte_chaleur (
    region STRING, decennie INT, jours_forte_chaleur INT, jours_observes INT, jours_par_an DOUBLE, debut DATE
) USING iceberg;

-- Temps réel : spark/streaming/streaming.py
CREATE TABLE IF NOT EXISTS lake.bronze.kafka_brut (
    topic STRING, partition INT, offset BIGINT, cle STRING, value STRING, horodatage_kafka TIMESTAMP
) USING iceberg
PARTITIONED BY (topic, days(horodatage_kafka));

CREATE TABLE IF NOT EXISTS lake.silver.capteurs (
    id_parcelle STRING, code_region STRING, region STRING, horodatage TIMESTAMP, humidite_sol DOUBLE
) USING iceberg
PARTITIONED BY (days(horodatage));

CREATE TABLE IF NOT EXISTS lake.silver.previsions (
    code_region STRING, region STRING, collecte TIMESTAMP, heure_prevue TIMESTAMP, temperature_prevue DOUBLE, precipitation_mm DOUBLE, pluie_passee MAP<STRING, DOUBLE>
) USING iceberg
PARTITIONED BY (days(collecte));

CREATE TABLE IF NOT EXISTS lake.gold.humidite_parcelle_15min (
    debut TIMESTAMP, fin TIMESTAMP, id_parcelle STRING, code_region STRING, region STRING, humidite_moyenne DOUBLE, nb_mesures BIGINT, alerte_stress BOOLEAN, doc_id STRING
) USING iceberg
PARTITIONED BY (days(debut));

CREATE TABLE IF NOT EXISTS lake.gold.humidite_region_15min (
    debut TIMESTAMP, fin TIMESTAMP, code_region STRING, region STRING, humidite_moyenne DOUBLE, nb_mesures BIGINT, doc_id STRING
) USING iceberg
PARTITIONED BY (days(debut));

CREATE TABLE IF NOT EXISTS lake.gold.temperature_max_1h (
    debut TIMESTAMP, fin TIMESTAMP, code_region STRING, region STRING, temperature_max DOUBLE, nb_mesures BIGINT, doc_id STRING
) USING iceberg
PARTITIONED BY (days(debut));

CREATE TABLE IF NOT EXISTS lake.gold.ecart_temperature (
    code_region STRING, region STRING, heure_prevue TIMESTAMP, collecte TIMESTAMP, temperature_prevue DOUBLE, normale DOUBLE, ecart DOUBLE, nb_annees INT, doc_id STRING
) USING iceberg
PARTITIONED BY (days(heure_prevue));

CREATE TABLE IF NOT EXISTS lake.gold.pluie_hivernage (
    code_region STRING, region STRING, date_comparaison DATE, collecte TIMESTAMP, cumul_mm DOUBLE, moyenne_mm DOUBLE, ecart_mm DOUBLE, ecart_pct DOUBLE, situation STRING, nb_annees INT, complet BOOLEAN, doc_id STRING
) USING iceberg
PARTITIONED BY (years(date_comparaison));
