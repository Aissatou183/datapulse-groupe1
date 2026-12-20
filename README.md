# DataPulse - Groupe 1 - Thème T2

## Première installation
    py generer_env.py          # Linux : python3 generer_env.py
    docker compose config -q   # ne doit rien afficher
    docker compose build       # long la première fois (Hadoop : environ 500 Mo)

## Hébergement (12 Go ou plus) : tout démarrer
    docker compose up -d

## Mise en ligne (profil public : Caddy + tunnel Cloudflare)
Sans configuration, `docker compose up -d` démarre toute la plateforme **sauf** Caddy et le tunnel (profil `public`). Pour l'exposer sur Internet :

1. Dans Cloudflare Zero Trust, créer un tunnel et copier son token. Ajouter des noms d'hôte publics `dashboard.<domaine>`, `airflow.<domaine>`, `kafka.<domaine>`, `spark.<domaine>`, `status.<domaine>` et `<domaine>`, tous vers `http://caddy:80`.
2. Dans `.env`, renseigner `DOMAINE` (domaine géré par Cloudflare) et `CLOUDFLARE_TUNNEL_TOKEN`, puis ajouter la ligne `COMPOSE_PROFILES=public`.
3. Lancer `docker compose up -d`.
4. Créer le compte Grafana en lecture seule : `bash infra/grafana/creer_correcteur.sh`
5. Publier l'état de la plateforme : `bash verify.sh --publish`

Le compte `correcteur` utilise un seul mot de passe, `CORRECTEUR_PASSWORD` (généré dans `.env` par `generer_env.py`). Il sert pour Airflow, Grafana, Kafdrop, Spark et la page de statut. Caddy calcule lui-même le hash au démarrage : rien n'est écrit dans le dépôt.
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

## Chargement des données ERA5 (ingestion batch)
Le téléchargement est automatisé par le DAG Airflow `ingestion_era5` (Open-Meteo, 46 départements).
Les fichiers JSON bruts vont dans `/datalake/bronze/era5/date=AAAA-MM-JJ/`, puis dans la table Iceberg
`lake.bronze.era5_horaire`.

1. Démarrer HDFS et Airflow : `docker compose up -d hdfs-init airflow`
2. Ouvrir http://localhost:8080 et activer le DAG `ingestion_era5`.
3. Lancer un lot d'années (exemple), depuis PowerShell :

       docker compose exec airflow airflow dags trigger ingestion_era5 --conf '{\"annees\":[2015,2016,2017]}' --logical-date 2026-12-10T12:00:00+00:00

   (sous Linux : `--conf '{"annees":[2015,2016,2017]}'`)
4. Le quota journalier de l'API impose environ 460 fichiers (10 années) par jour. Relancer la même
   commande est sans danger : les fichiers déjà présents sont ignorés et la table n'a pas de doublon (MERGE).
5. Vérifier : `docker compose exec airflow python /opt/airflow/ingestion/era5/verifier_bronze.py`
   Résultat atteint : 14 885 232 lignes, 46 départements, du 1990-01-01 au 2026-11-30, 0 doublon, 0 nul.

## Tests
    pip install -r requirements-dev.txt
    pytest tests/

Sans Python installé :

    docker run --rm -v "${PWD}:/app" -w /app python:3.12-slim-bookworm sh -c "apt-get update -qq && apt-get install -y -qq openjdk-17-jre-headless >/dev/null && pip install -q -r requirements-dev.txt && pytest tests/ -v"

Les tests s'exécutent aussi à chaque `push` (GitHub Actions, `.github/workflows/tests.yml`).

## Mémoire (limites des services permanents)
| Service | mem_limit (Mio) |
|---|---|
| namenode / datanode | 768 / 640 |
| kafka / kafdrop | 1024 / 384 |
| spark-master / spark-worker | 896 / 2048 |
| postgres / airflow | 256 / 1536 |
| elasticsearch / grafana | 1536 / 256 |
| caddy / cloudflared | 64 / 64 |
| api | 96 |
| producteur / spark-streaming | 128 / 1024 |
| **Total** | **10720** |

Ces valeurs sont des plafonds (`mem_limit`) des services permanents ; les conteneurs d'initialisation (`hdfs-init`, `kafka-init`, `airflow-init`) s'arrêtent après leur travail. La consommation réelle est plus basse : elle est mesurée avec `docker stats` (voir le rapport, chapitre 10). Le reverse proxy (Caddy) et le tunnel Cloudflare sont inclus.

## Sources et licences
- Open-Meteo Historical API (ERA5) : licence CC BY 4.0, attribution à Open-Meteo.
- Contient des informations modifiées du service Copernicus sur le changement climatique (C3S) 2026.
- Capteurs de parcelles : données simulées par le groupe.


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

## Supervision du streaming (étape 7)
Le DAG `supervision_streaming` vérifie toutes les 10 minutes que les index `datapulse-*` contiennent
des données récentes. Un index vide, périmé ou illisible fait échouer la tâche et écrit une ligne dans
`/opt/airflow/logs/alertes.log`. L'activer dans Airflow une fois le streaming démarré.

## API REST (bonus)
Petite API Flask qui lit Elasticsearch et expose 3 indicateurs (4, 6 et 8) ; elle démarre avec `docker compose up -d`.

    curl http://localhost:8000/api/health
    curl http://localhost:8000/api/indicateurs/temperature-prevue
    curl http://localhost:8000/api/indicateurs/parcelles-en-alerte
    curl http://localhost:8000/api/indicateurs/pluie-hivernage

Via le reverse proxy : `/api/health` est public (sonde), les indicateurs demandent le compte `correcteur`.
Tests : `pytest tests/test_api.py` (Elasticsearch simulé).
