"""DAG de la plateforme partagée UASZ (Airflow) : ERA5 -> bronze -> contrôles -> silver -> gold.

Défini uniquement sur le serveur (fichier lu sous /opt/airflow/dags/gN/ ou /groupes/gN/). En local : voir ingestion_era5.py.
Paramètres :
  annees : années à télécharger (vide = année courante) ;
  depot  : date AAAA-MM-JJ d'un dossier déjà présent dans HDFS (aucun téléchargement).
Les trois tables d'indicateurs sont ensuite publiées dans Elasticsearch (index g1-batch-*),
avec le compte du groupe lu dans les variables Airflow gN_es_username / gN_es_password.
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

        # Réglages Spark communs à toutes les tâches.
        # - dfs.replication=1 : un seul exemplaire des fichiers dans HDFS (plateforme partagée).
        # - rowLevelOperationGroupFilter désactivé : avec Spark 4.1.1 + Iceberg, un MERGE INTO
        #   (ou DELETE/UPDATE) en mode copy-on-write ajoute une sous-requête de filtrage sur la
        #   table source ; Spark n'arrive pas à la planifier et plante avec
        #   « [INTERNAL_ERROR] ... No plan for TableReference[...] lake.g1_bronze.era5_horaire ».
        #   Sans ce filtre, le MERGE donne exactement le même résultat ; il réécrit seulement
        #   un peu plus de fichiers (sans importance vu la taille de nos tables).
        CONF_SPARK = {
            "spark.hadoop.dfs.replication": "1",
            "spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled": "false",
        }

        def spark(nom, fichier, arguments=None, env=None):
            # arguments : paramètres du script (par défaut, la date du dépôt HDFS).
            # env : variables d'environnement transmises au driver Spark (secrets compris).
            return SparkSubmitOperator(
                task_id=nom, application=str(RACINE / fichier),
                application_args=arguments if arguments is not None else [DATE],
                name=f"{G}_{nom}", pool="spark", conf=CONF_SPARK,
                env_vars=env, execution_timeout=timedelta(hours=2))

        # Compte Elasticsearch du groupe (section 4 de la fiche des conventions). Les valeurs
        # sont lues par Airflow au lancement de la tâche et masquées dans les journaux.
        # Les accolades sont doublées car on est dans une f-string : Airflow reçoit
        # « {{ var.value.g1_es_password }} ».
        ES = {
            "ES_BULK": "1",                                   # API _bulk (voir ecriture_es.py)
            "ELASTICSEARCH_URL": "http://elasticsearch:9200",
            "ES_INDEX_PREFIX": f"{G}-",                       # datapulse-... devient g1-...
            "ES_USERNAME": f"{{{{ var.value.{G}_es_username }}}}",
            "ES_PASSWORD": f"{{{{ var.value.{G}_es_password }}}}",
        }

        def publier(nom, table, index, *cles):
            # serving/publier_gold.py <table> <index> <colonnes clés> : une ligne de la table
            # devient un document, identifié par ses colonnes clés (pas de doublon si on relance).
            return spark(nom, "serving/publier_gold.py",
                         [f"lake.{G}_gold.{table}", index, *cles], ES)

        depot = deposer_hdfs()
        chaine = [spark("charger_iceberg", "ingestion/era5/charger_bronze.py"),
                  spark("controler_qualite", "ingestion/era5/controles_qualite.py"),
                  spark("bronze_to_silver", "spark/batch/bronze_to_silver.py"),
                  spark("silver_to_gold", "spark/batch/silver_to_gold.py"),
                  spark("indicateurs_batch", "spark/batch/indicateurs_batch.py"),
                  # Publication dans Elasticsearch, l'une après l'autre pour ne prendre
                  # qu'une place du pool spark partagé par les six groupes.
                  publier("publier_temperature_mensuelle", "ind_temperature_mensuelle",
                          "datapulse-batch-temperature-mensuelle", "region", "annee", "mois"),
                  publier("publier_pluie_hivernage", "ind_pluie_hivernage",
                          "datapulse-batch-pluie-hivernage", "region", "annee"),
                  publier("publier_forte_chaleur", "ind_forte_chaleur",
                          "datapulse-batch-forte-chaleur", "region", "decennie")]
        precedente = depot
        for tache in chaine:
            precedente >> tache
            precedente = tache
