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
| postgres / airflow | 256 / 1792 |
| elasticsearch / grafana | 1536 / 256 |
| **Total** | **9600** |

Restent à ajouter : le job de streaming et le reverse proxy. Le sujet demande moins de 11 Go,
système compris : à mesurer avec `docker stats`.

## À faire ensuite
Reverse proxy HTTPS, comptes en lecture seule (Grafana, Kafdrop), lancement de Spark depuis Airflow.
