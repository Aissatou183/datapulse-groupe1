"""DAG de la plateforme partagée UASZ (Airflow) : ERA5 -> bronze -> contrôles -> silver -> gold.

Défini uniquement sur le serveur (fichier lu sous /opt/airflow/dags/gN/ ou /groupes/gN/). En local : voir ingestion_era5.py.
Paramètres :
  annees : années à télécharger (vide = année courante) ;
  depot  : date AAAA-MM-JJ d'un dossier déjà présent dans HDFS (aucun téléchargement).
La publication des indicateurs dans Elasticsearch sera ajoutée quand le moyen de fournir
le compte du groupe aux tâches Airflow sera connu.
"""
import re
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Param, task

# Sur le serveur, Airflow lit ce fichier sous /opt/airflow/dags/gN/ (et non plus sous
# /groupes/gN/). On accepte les deux formes ; en local (airflow/dags/g1_batch.py), aucune
# ne correspond, donc aucun DAG n'est créé.
TROUVE = re.search(r"/(?:groupes|dags)/(g\d)/", __file__)

if TROUVE:
    G = TROUVE.group(1)
    # Racine du dépôt cloné par le serveur (fiche des conventions, section 4.3) :
    # /opt/datapulse/groupes/gN. Si le fichier est encore lu depuis le dépôt lui-même
    # (.../groupes/gN/airflow/dags/), on remonte de deux dossiers comme avant.
    _CHEMIN = Path(__file__).resolve()
    if f"/groupes/{G}/" in _CHEMIN.as_posix():
        RACINE = _CHEMIN.parents[2]
    else:
        RACINE = Path("/opt/datapulse/groupes") / G
    DATE = "{{ ti.xcom_pull(task_ids='deposer_hdfs') }}"

    def alerter(context):
        ti = context["task_instance"]
        print(f"ECHEC dag={ti.dag_id} tache={ti.task_id} essai={ti.try_number} "
              f"erreur={context.get('exception')}")

    with DAG(f"{G}_batch_quotidien", start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
             schedule="0 1 * * *", catchup=False, max_active_runs=1, tags=[G],
             params={"annees": Param([], type="array"), "depot": Param("", type="string")},
             default_args={"retries": 2, "retry_delay": timedelta(minutes=10),
                           "on_failure_callback": alerter}) as dag:

        @task(task_id="deposer_hdfs", execution_timeout=timedelta(hours=6))
        def deposer_hdfs(**context):
            if context["params"]["depot"]:
                return context["params"]["depot"]
            sys.path.insert(0, str(RACINE / "ingestion" / "era5"))
            import telecharger
            telecharger.RACINE_BRONZE = f"/datalake/{G}/bronze/era5"
            telecharger.HDFS_USER = G
            date = context.get("ds") or pendulum.now("UTC").to_date_string()
            for annee in context["params"]["annees"] or [int(date[:4])]:
                telecharger.deposer_annee(int(annee), date)
            return date

        def spark(nom, fichier):
            return SparkSubmitOperator(
                task_id=nom, application=str(RACINE / fichier), application_args=[DATE],
                name=f"{G}_{nom}", pool="spark", conf={"spark.hadoop.dfs.replication": "1"},
                execution_timeout=timedelta(hours=2))

        depot = deposer_hdfs()
        chaine = [spark("charger_iceberg", "ingestion/era5/charger_bronze.py"),
                  spark("controler_qualite", "ingestion/era5/controles_qualite.py"),
                  spark("bronze_to_silver", "spark/batch/bronze_to_silver.py"),
                  spark("silver_to_gold", "spark/batch/silver_to_gold.py"),
                  spark("indicateurs_batch", "spark/batch/indicateurs_batch.py")]
        precedente = depot
        for tache in chaine:
            precedente >> tache
            precedente = tache
