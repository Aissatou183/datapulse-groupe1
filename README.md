# DataPulse - Groupe 1 - Thème T2

## Première installation
    py generer_env.py          # Linux : python3 generer_env.py
    docker compose config -q   # ne doit rien afficher
    docker compose build       # long la première fois (Hadoop : environ 500 Mo)

## Hébergement (12 Go ou plus) : tout démarrer
    docker compose up -d

## En local sur 8 Go : un groupe à la fois
| Groupe | Démarrer | Vérifier |
|---|---|---|
| 1. Kafka | `docker compose up -d kafdrop kafka-init` | http://localhost:9000 : 2 topics, 3 partitions |
| 2. HDFS + Spark | `docker compose up -d hdfs-init spark-worker` | http://localhost:9870 (1 DataNode), http://localhost:8081 (1 worker) |
| 3. Airflow | `docker compose up -d airflow` | http://localhost:8080 (admin) |
| 4. Restitution | `docker compose up -d elasticsearch grafana` | http://localhost:9200 (elastic), http://localhost:3000 (admin) |

Avant de changer de groupe : `docker compose down` (les données sont conservées).
Ne pas utiliser `down -v`, qui efface les volumes.
Les mots de passe sont dans le fichier `.env`.

## Test du catalogue Iceberg (groupe 2)
    docker compose exec spark-master /opt/spark/bin/spark-sql -e "CREATE NAMESPACE IF NOT EXISTS bronze; CREATE TABLE IF NOT EXISTS bronze.test (id INT) USING iceberg; INSERT INTO bronze.test VALUES (1); SELECT * FROM bronze.test; DROP TABLE bronze.test;"

## Mémoire (limites des services permanents)
| Service | mem_limit (Mio) |
|---|---|
| namenode / datanode | 768 / 640 |
| kafka / kafdrop | 1024 / 384 |
| spark-master / spark-worker | 896 / 2048 |
| postgres / airflow | 256 / 2304 |
| elasticsearch / grafana | 1536 / 256 |
| producteur / spark-streaming | 128 / 1024 |
| **Total** | **11264** |

Le total (11 Gio) dépasse la limite du sujet (moins de 11 Go, système compris). Il reste à arbitrer
(par exemple arrêter kafdrop hors démonstration, ou réduire Airflow) puis à mesurer avec `docker stats`.
Ces valeurs sont des plafonds : la consommation réelle est plus basse.
Reste à ajouter : le reverse proxy.

## À faire ensuite
Reverse proxy HTTPS, comptes en lecture seule (Grafana, Kafdrop), lancement de Spark depuis Airflow.

## Temps réel : producteur, streaming, Elasticsearch
    docker compose up -d --build producteur spark-streaming
    docker compose logs -f producteur spark-streaming

Vérifications (le mot de passe `elastic` est dans `.env`) :

    docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic previsions-meteo --from-beginning --max-messages 2
    curl -u elastic "http://localhost:9200/_cat/indices/datapulse-*?v"

| Indicateur | Index Elasticsearch | Champ de temps |
|---|---|---|
| 4 | datapulse-temperature-1h | debut |
| 5 | datapulse-humidite-region | debut |
| 6 | datapulse-parcelles (alerte_stress) | debut |
| 7 | datapulse-ecart-temperature | heure_prevue |
| 8 | datapulse-pluie-hivernage | collecte |

Indicateurs 7 et 8 : nécessitent la table `bronze.era5_horaire` (DAG `ingestion_era5`),
avec l'année en cours et des années passées. Les références sont relues une fois par jour :
après un nouveau chargement, `docker compose restart spark-streaming`.

Indicateurs batch (1 à 3), quand les tables gold existent :

    docker compose exec spark-streaming /opt/start.sh org.apache.spark.deploy.SparkSubmit --conf spark.cores.max=1 /opt/serving/publier_gold.py <table> <index> <colonnes clés>

Hypothèses de simulation : temps accéléré (`ACCELERATION=24`) et irrigation aléatoire (`IRRIGATION=1`).

Documentation des index Elasticsearch : `serving/README.md`.

### Mesurer la fraîcheur (objectif : vue rafraîchie en 60 s ou moins)
Le job écrit des lignes `MESURE` dans ses logs. Laisser tourner 10 min après le démarrage (le
rattrapage initial est lent), puis :

    docker compose logs --since 5m spark-streaming | Select-String "MESURE requete=(parcelles|humidite_region|temperature_1h) lot="

- `duree_s` : durée totale d'un lot (marqué `DEPASSE` au-delà de 30 s, le déclenchement étant toutes les 30 s).
- Lignes `etape=elasticsearch` : temps pour que le lot soit visible dans Grafana.
- Lignes `etape=gold_iceberg` : écriture Iceberg, fusionnée toutes les 5 min (`PERIODE_GOLD`, en secondes).

Délai de la vue = attente du déclenchement (30 s au plus) + `duree_s` + rafraîchissement du panneau Grafana
(à régler à 10 s).

Tests : `pip install pytest pyspark==3.5.10` puis `pytest tests/test_streaming.py`.
