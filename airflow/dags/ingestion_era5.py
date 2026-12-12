"""DAG d'ingestion batch ERA5 (etape 1) : API Open-Meteo -> HDFS (bronze) -> table Iceberg bronze -> controles qualite.

Parametre `annees` : liste d'annees a ingerer. Vide = annee de la date d'execution.
Relance d'une date passee : Trigger DAG avec la date voulue ; relancer la meme date ne duplique rien.
Sans date logique (declenchement manuel sans date), la date du jour (UTC) est utilisee.
Chargement historique : lancer le DAG avec par exemple {"annees": [1990, 1991, 1992]} jour apres jour,
a cause du quota quotidien de l'API.
Controles qualite (tache controler_qualite) : unicite des cles, colonnes obligatoires non nulles, fraicheur.
Alerte : en cas d'echec definitif d'une tache, une ligne est ecrite dans les logs de la tache
et dans /opt/airflow/logs/alertes.log.
"""
import subprocess
import sys
from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, task

sys.path.insert(0, "/opt/airflow/ingestion/era5")


def alerter_echec(context):
    """Appelee par Airflow quand une tache echoue (apres ses reprises)."""
    ti = context["task_instance"]
    message = (f"ECHEC dag={ti.dag_id} tache={ti.task_id} "
               f"date={context.get('ds')} essai={ti.try_number} "
               f"erreur={context.get('exception')}")
    print(message)
    with open("/opt/airflow/logs/alertes.log", "a", encoding="utf-8") as f:
        f.write(f"{pendulum.now('UTC').isoformat()} {message}\n")


@dag(
    dag_id="ingestion_era5",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={"annees": Param([], type="array", description="Annees a ingerer (vide = annee courante)")},
    default_args={"retries": 3, "retry_delay": timedelta(minutes=30),
                  "on_failure_callback": alerter_echec},
    tags=["era5", "bronze"],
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
        subprocess.run([sys.executable, "/opt/airflow/ingestion/era5/charger_bronze.py", date], check=True)
        return date

    @task(execution_timeout=timedelta(minutes=30), retries=1, retry_delay=timedelta(minutes=2))
    def controler_qualite(date):
        subprocess.run([sys.executable, "/opt/airflow/ingestion/era5/controles_qualite.py", date], check=True)

    controler_qualite(charger_iceberg(deposer_hdfs()))


ingestion_era5()