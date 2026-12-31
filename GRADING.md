# GRADING – Groupe 1 – Thème T2 (Climat et agriculture au Sénégal)

Plateforme partagée de l'UASZ : https://10.158.31.80/ (réseau interne de l'université uniquement).
Sur ce serveur, le DAG `g1_batch_quotidien` a réussi ses 9 tâches le 31 décembre 2026.
Le tableau de bord et `verify.sh` ont été validés sur la version locale (Docker), pas sur le serveur.
Les identifiants sont dans le fichier séparé `BigData_G1_Identifiants.pdf`.
Vidéo (version locale) : https://youtu.be/DlUiVL4gW5s

## Accès

| Interface | URL | Compte | Rubriques |
|-----------|-----|--------|-----------|
| Airflow (serveur) | https://10.158.31.80/airflow/dags/g1_batch_quotidien | g1 | R2, R8 |
| Grafana (serveur, tableau de bord non validé sur ce serveur) | https://10.158.31.80/grafana/ | g1e1 à g1e4 | R9 |
| JupyterHub (serveur) | https://10.158.31.80/jupyter/ | g1e1 à g1e4 | R4, R5 |
| Journaux (serveur) | https://10.158.31.80/logs/ | g1 | R3, R6 |

Version locale : `python generer_env.py`, `docker compose build`, puis `docker compose up -d` (voir README.md).
Les requêtes et les index ci-dessous concernent la version locale.

## Dernière sortie de verify.sh (version locale, 28 décembre 2026)

```
DataPulse verify.sh - 2026-12-28T21:42:16Z
== 1. Services Docker ==
  [OK] namenode
  [OK] datanode
  [OK] kafka
  [OK] kafdrop
  [OK] spark-master
  [OK] spark-worker
  [OK] spark-streaming
  [OK] producteur
  [OK] postgres
  [OK] airflow
  [OK] elasticsearch
  [OK] grafana
== 2. Kafka (offsets de fin cumulés et dernier message d'une partition) ==
  [OK] capteurs-parcelles : 917350 messages produits au total
       dernier message (partition 0) : {"id_parcelle": "P164", "code_region": "SL", "region": "Saint-Louis", "horodatage": "2026-12-28T21:42:34.754242 […]
  [OK] previsions-meteo : 1134 messages produits au total
       dernier message (partition 0) : {"code_region": "TC", "region": "Tambacounda", "collecte": "2026-12-28T21:16:22Z", "heure_prevue": "2026-12-28T […]
== 3. Lignes par zone Iceberg (catalogue lake) ==
  [OK] bronze  era5_horaire                             14885232 lignes
  [OK] bronze  kafka_brut                               901572 lignes
  [OK] silver  era5_horaire                             14885232 lignes
  [OK] silver  quarantaine                              0 lignes
  [OK] silver  capteurs                                 900452 lignes
  [OK] silver  previsions                               1106 lignes
  [OK] gold    ind_forte_chaleur                        56 lignes
  [OK] gold    temperature_max_1h                       406 lignes
  [OK] gold    dim_region                               14 lignes
  [OK] gold    quarantaine                              0 lignes
  [OK] gold    humidite_region_15min                    1330 lignes
  [OK] gold    dim_departement                          46 lignes
  [OK] gold    ind_temperature_mensuelle                6202 lignes
  [OK] gold    humidite_parcelle_15min                  27885 lignes
  [OK] gold    ind_pluie_hivernage                      518 lignes
  [OK] gold    dim_temps                                323592 lignes
  [OK] gold    ecart_temperature                        420 lignes
  [OK] gold    pluie_hivernage                          14 lignes
  [OK] gold    fait_meteo_horaire                       14885232 lignes
== 4. Airflow (dernier run par DAG) ==
  ingestion_era5 | running | en cours
  supervision_streaming | success | 2026-12-28 21:40:04
  [OK] aucun dernier run en échec
== 5. Fraîcheur de la restitution (Elasticsearch) ==
  [OK] datapulse-temperature-1h : 420 docs, dernier debut=2026-12-28T21:00:00.000Z (écart 2595s, seuil 4200s)
  [OK] datapulse-humidite-region : 1344 docs, dernier debut=2026-12-28T21:30:00.000Z (écart 796s, seuil 1200s)
  [OK] datapulse-parcelles : 28380 docs, dernier debut=2026-12-28T21:30:00.000Z (écart 796s, seuil 1200s)
  [OK] datapulse-ecart-temperature : 420 docs, dernier heure_prevue=2026-12-28T21:00:00.000Z (écart 2597s, seuil 4500s)
  [OK] datapulse-pluie-hivernage : 14 docs, dernier collecte=2026-12-28T21:16:22.000Z (écart 1615s, seuil 1800s)
  [OK] datapulse-batch-temperature-mensuelle : 6202 docs (batch)
  [OK] datapulse-batch-pluie-hivernage : 518 docs (batch)
  [OK] datapulse-batch-forte-chaleur : 56 docs (batch)
== 6. Grafana et accès public ==
  [OK] Grafana répond (local)
  [KO] https://dashboard.exemple.org ne répond pas comme Grafana
Durée : 69 s - anomalies : 1
RÉSULTAT : 1 POINT(S) À CORRIGER
```

## Requêtes de vérification (résultat attendu)

Les requêtes Spark SQL se lancent depuis le serveur (la sortie obtenue le jour du rendu figure
dans le rapport, chapitre 6, et dans la vidéo). Commande type :
`docker compose exec spark-master /opt/spark/bin/spark-sql -e "<requête>"`

1. `SHOW TABLES IN lake.gold;` → 13 tables dont `fait_meteo_horaire`, `dim_temps`, `dim_region`, `dim_departement` et les tables d'indicateurs.
2. `SELECT COUNT(*) FROM lake.gold.fait_meteo_horaire;` → 14 885 232 lignes (46 départements × 323 592 heures).
3. `SELECT * FROM lake.gold.fait_meteo_horaire.snapshots;` → au moins 2 instantanés
4. `SELECT COUNT(*) FROM lake.gold.fait_meteo_horaire VERSION AS OF <id>;` → time travel
5. Bronze ERA5 : `SELECT COUNT(*), COUNT(DISTINCT departement) FROM lake.bronze.era5_horaire;`
   → 14 885 232 lignes, 46 départements, 1990-01-01 au 2026-11-30, 0 doublon
6. Restitution NoSQL (index Elasticsearch, non exposé sur Internet) : la section 5 de `verify.sh` liste les 8 index `datapulse-*` (5 temps réel et 3 batch) avec leur fraîcheur. Seuils : 20 min pour les fenêtres de 15 min, 70 min pour la fenêtre d'une heure.
   Dernière sortie : voir ci-dessus.
   Le tableau de bord Grafana affiche ces mêmes données.

7. Demonstration time travel et evolution de schema : `docker compose exec spark-master /opt/spark/bin/spark-submit /opt/sql/demo_iceberg.py`

## Les 8 indicateurs

| N° | Indicateur | Type | Où le voir |
|----|-----------|------|-----------|
| 1 | Température moyenne par région et par mois + normale | Batch | Grafana |
| 2 | Cumul de pluie de l'hivernage par région et par année | Batch | Grafana |
| 3 | Jours de forte chaleur par région et par décennie | Batch | Grafana |
| 4 | Température prévue maximale par région (fenêtre 1 h) | Temps réel | `datapulse-temperature-1h` |
| 5 | Humidité du sol moyenne par région (fenêtre 15 min) | Temps réel | `datapulse-humidite-region` |
| 6 | Parcelles en alerte de stress hydrique | Temps réel | `datapulse-parcelles` |
| 7 | Écart température prévue / normale historique | Croisé | `datapulse-ecart-temperature` |
| 8 | Pluie de l'hivernage en cours vs moyenne historique | Croisé | `datapulse-pluie-hivernage` |

## Où trouver chaque exigence

| Exigence | Fichier(s) |
|----------|-----------|
| Étape 1 – ingestion batch | `airflow/dags/` (DAG `ingestion_era5`), `ingestion/era5/` |
| Étape 2 – producteur Kafka | `ingestion/producteur/` |
| Étape 3 – lakehouse Iceberg | `sql/ddl_iceberg.sql` (DDL), `infra/spark/` (catalogue JDBC) |
| Étape 4 – traitements batch | `spark/batch/`, `mapreduce/` |
| Étape 5 – temps réel | `spark/streaming/streaming.py` |
| Étape 6 – restitution | `serving/` (modèle Elasticsearch : `serving/README.md`) |
| Étape 7 – orchestration | `airflow/dags/` (dont `supervision_streaming`) |
| Étape 8 – visualisation | `dashboard/` (export JSON Grafana) |
| Étape 9 – vérification et tests | `verify.sh`, `tests/`, `.github/workflows/tests.yml` |
| Déploiement et sécurité | `docker-compose.yml`, `infra/proxy/Caddyfile`, `.env.example` |
