"""DAG d'ingestion batch ERA5 (étape 1) : API Open-Meteo -> HDFS (bronze) -> table Iceberg bronze.

Paramètre `annees` : liste d'années à ingérer. Vide = année de la date d'exécution.
Relance d'une date passée : Trigger DAG avec la date voulue ; relancer la même date ne duplique rien.
Chargement historique : lancer le DAG avec par exemple {"annees": [1990, 1991, 1992]} jour après jour,
à cause du quota quotidien de l'API.
"""
import subprocess
import sys
from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, task

sys.path.insert(0, "/opt/airflow/ingestion/era5")


@dag(
    dag_id="ingestion_era5",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={"annees": Param([], type="array", description="Années à ingérer (vide = année courante)")},
    default_args={"retries": 3, "retry_delay": timedelta(minutes=30)},
    tags=["era5", "bronze"],
)
def ingestion_era5():
    @task(execution_timeout=timedelta(hours=6))
    def deposer_hdfs(**context):
        import telecharger
        date = context["ds"]
        annees = context["params"].get("annees") or [int(date[:4])]
        for annee in annees:
            telecharger.deposer_annee(int(annee), date)
        return date

    @task(execution_timeout=timedelta(hours=1))
    def charger_iceberg(date):
        subprocess.run([sys.executable, "/opt/airflow/ingestion/era5/charger_bronze.py", date], check=True)

    charger_iceberg(deposer_hdfs())


ingestion_era5()
