# GRADING – Groupe 1 – Thème T2 (Climat et agriculture au Sénégal)

Plateforme en ligne : **[À COMPLÉTER : date de mise en ligne]**, jusqu'à J+30 après la date limite de rendu.
Les identifiants sont dans l'annexe confidentielle du rapport (`BigData_G1_Identifiants.pdf`).
Remplacer `<domaine>` par le domaine indiqué dans le message de rendu.

## Accès

| Interface | URL | Compte | Droits | Rubriques |
|-----------|-----|--------|--------|-----------|
| Tableau de bord (Grafana) | https://dashboard.<domaine> | correcteur | lecture seule (Viewer) | R6, R7, R9 |
| Airflow | https://airflow.<domaine> | correcteur | lecture seule (Viewer) | R2, R8 |
| Kafka (Kafdrop) | https://kafka.<domaine> | correcteur | consultation ; création et suppression de topics désactivées dans l'interface | R3 |
| Spark master | https://spark.<domaine> | correcteur | consultation ; arrêt d'applications depuis l'interface désactivé | R5, R6 |
| Statut (verify.sh) | https://status.<domaine>/verify.txt | correcteur | lecture seule | R11 |
| API REST (bonus) | https://<domaine>/api/health (public) ; indicateurs : https://<domaine>/api/indicateurs/temperature-prevue, /parcelles-en-alerte, /pluie-hivernage | correcteur (indicateurs) | lecture seule | Bonus (+2) |

Aucun port d'administration (HDFS, Kafka, bases) n'est exposé sur Internet : seul le reverse proxy
Caddy est joignable, derrière un tunnel Cloudflare (HTTPS).

## Dernière sortie de verify.sh (horodatée)

À copier ici avant le rendu : `./verify.sh --publish`, puis coller le contenu de
`infra/proxy/status/verify.txt`. Version à jour en continu : https://status.<domaine>/verify.txt

```
<sortie de verify.sh : date, services, Kafka, lignes par zone, Airflow, fraîcheur>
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
   Dernière sortie : https://status.<domaine>/verify.txt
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
