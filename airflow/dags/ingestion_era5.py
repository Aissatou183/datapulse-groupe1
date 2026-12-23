"""DAG batch ERA5 (etapes 1, 4, 6 et 7) : API Open-Meteo -> HDFS (bronze) -> table Iceberg bronze
-> controles qualite -> bronze_to_silver -> silver_to_gold -> indicateurs batch (tables gold)
-> chargement des 3 indicateurs batch dans Elasticsearch.

Parametre `annees` : liste d'annees a ingerer. Vide = annee de la date d'execution.
Relance d'une date passee : Trigger DAG avec la date voulue ; relancer la meme date ne duplique rien
(ingestion idempotente, MERGE dans silver et dans gold, tables d'indicateurs recalculees en entier,
documents Elasticsearch remplaces par leur _id).
Sans date logique (declenchement manuel sans date), la date du jour (UTC) est utilisee.
Chargement historique : lancer le DAG avec par exemple {"annees": [1990, 1991, 1992]} jour apres jour,
a cause du quota quotidien de l'API.
Controles qualite (tache controler_qualite) : unicite des cles, colonnes obligatoires non nulles, fraicheur.
Les jobs Spark ne demarrent que si les controles passent.
Alerte : en cas d'echec definitif d'une tache, une ligne est ecrite dans les logs de la tache
et dans /opt/airflow/logs/alertes.log.
Chargement Elasticsearch : API HTTP _bulk (publier_es_bulk.py), mot de passe lu dans la variable
d'environnement ELASTIC_PASSWORD du conteneur (jamais ecrit dans le depot).
"""
import os
import subprocess
import sys
from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, task

from alertes import alerter_echec

sys.path.insert(0, "/opt/airflow/ingestion/era5")

# Scripts Spark montes dans le conteneur airflow (voir docker-compose.yml)
SPARK_BATCH = "/opt/airflow/spark_batch"


JARS = "/opt/jars/iceberg-spark-runtime-3.5_2.12-1.10.2.jar,/opt/jars/postgresql-42.7.8.jar"

# Indicateurs batch 1 a 3 : (table gold, index Elasticsearch, colonnes formant l'_id du document)
PUBLICATIONS = {
    "publier_temperature_mensuelle": ("lake.gold.ind_temperature_mensuelle",
                                      "datapulse-batch-temperature-mensuelle",
                                      ["region", "annee", "mois"]),
    "publier_pluie_hivernage": ("lake.gold.ind_pluie_hivernage",
                                "datapulse-batch-pluie-hivernage",
                                ["region", "annee"]),
    "publier_forte_chaleur": ("lake.gold.ind_forte_chaleur",
                              "datapulse-batch-forte-chaleur",
                              ["region", "decennie"]),
}


def lancer_script(chemin, date):
    """Lance un script Python avec la date en argument ; une erreur fait echouer la tache."""
    subprocess.run([sys.executable, chemin, date], check=True)


def lancer_spark(chemin, date, *arguments, memoire_driver="512m"):
    """Lance un job PySpark (bronze_to_silver, silver_to_gold, ...) en local dans le conteneur Airflow.

    Ces scripts ne configurent pas le catalogue Iceberg `lake` (ils comptent sur spark-defaults.conf
    des conteneurs Spark). On le fournit ici par PYSPARK_SUBMIT_ARGS, avec les memes reglages que
    charger_bronze.py, sans modifier les scripts : ils restent utilisables dans les conteneurs Spark.
    `arguments` : arguments supplementaires passes au script apres la date.
    """
    options = [
        "--master local[1]",
        f"--driver-memory {memoire_driver}",
        f"--jars {JARS}",
        "--conf spark.sql.shuffle.partitions=4",
        "--conf spark.hadoop.dfs.replication=1",
        "--conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog",
        "--conf spark.sql.catalog.lake.type=jdbc",
        "--conf spark.sql.catalog.lake.uri=jdbc:postgresql://postgres:5432/iceberg",
        "--conf spark.sql.catalog.lake.jdbc.user=iceberg",
        f"--conf spark.sql.catalog.lake.jdbc.password={os.environ['ICEBERG_DB_PASSWORD']}",
        "--conf spark.sql.catalog.lake.warehouse=hdfs://namenode:8020/datalake/warehouse",
        "pyspark-shell",
    ]
    env = {**os.environ, "PYSPARK_SUBMIT_ARGS": " ".join(options)}
    subprocess.run([sys.executable, chemin, date, *arguments], check=True, env=env)


@dag(
    dag_id="ingestion_era5",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={"annees": Param([], type="array", description="Annees a ingerer (vide = annee courante)")},
    default_args={"retries": 3, "retry_delay": timedelta(minutes=30),
                  "on_failure_callback": alerter_echec},
    tags=["era5", "bronze", "silver", "gold", "elasticsearch"],
)
def ingestion_era5():
    @task(execution_timeout=timedelta(hours=6))
    def deposer_hdfs(**context):
        import telecharger
        date = context.get("ds") or pendulum.now("UTC").to_date_string()
        annees = context["params"].get("annees") or [int(date[:4])]
        for annee in annees:
            telecharger.deposer_annee(int(annee), date)
        return date

    @task(execution_timeout=timedelta(hours=1), retries=2, retry_delay=timedelta(minutes=5))
    def charger_iceberg(date):
        lancer_script("/opt/airflow/ingestion/era5/charger_bronze.py", date)
        return date

    @task(execution_timeout=timedelta(minutes=30), retries=1, retry_delay=timedelta(minutes=2))
    def controler_qualite(date):
        lancer_script("/opt/airflow/ingestion/era5/controles_qualite.py", date)
        return date

    @task(execution_timeout=timedelta(hours=1), retries=2, retry_delay=timedelta(minutes=5))
    def bronze_to_silver(date):
        lancer_spark(f"{SPARK_BATCH}/bronze_to_silver.py", date)
        return date

    @task(execution_timeout=timedelta(hours=1), retries=2, retry_delay=timedelta(minutes=5))
    def silver_to_gold(date):
        lancer_spark(f"{SPARK_BATCH}/silver_to_gold.py", date)
        return date

    # Recalcule en entier les 3 tables d'indicateurs a partir de l'etoile (rejouable sans doublon).
    # Agregations sur tout l'historique : un peu plus de memoire pour le driver local.
    @task(execution_timeout=timedelta(hours=1), retries=1, retry_delay=timedelta(minutes=5))
    def indicateurs_batch(date):
        lancer_spark(f"{SPARK_BATCH}/indicateurs_batch.py", date, memoire_driver="768m")
        return date

    def publication(nom):
        table, index, cles = PUBLICATIONS[nom]

        @task(task_id=nom, execution_timeout=timedelta(minutes=30),
              retries=2, retry_delay=timedelta(minutes=5))
        def publier(date):
            lancer_spark(f"{SPARK_BATCH}/publier_es_bulk.py", date, table, index, *cles)
            return date

        return publier

    # Enchainement : depot -> bronze -> controles -> silver -> gold -> indicateurs -> Elasticsearch
    # Les trois chargements se suivent (un seul Spark local a la fois, memoire du conteneur limitee).
    date = silver_to_gold(bronze_to_silver(controler_qualite(charger_iceberg(deposer_hdfs()))))
    date = indicateurs_batch(date)
    for nom in PUBLICATIONS:
        date = publication(nom)(date)


# Version locale (Docker) seulement : sur la plateforme partagée, voir g1_batch.py
if "/groupes/" not in __file__:
    ingestion_era5()
