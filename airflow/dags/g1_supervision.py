"""Supervision du streaming sur la plateforme partagée (Airflow).

Toutes les 10 minutes, on lit par WebHDFS la date du dernier lot validé dans le point de
reprise du streaming. Aucun mot de passe n'est nécessaire.
"""
import re
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, task

# Sur le serveur, Airflow lit ce fichier sous /opt/airflow/dags/gN/ (et non plus sous
# /groupes/gN/). On accepte les deux formes ; en local (airflow/dags/g1_batch.py), aucune
# ne correspond, donc aucun DAG n'est créé.
TROUVE = re.search(r"/(?:groupes|dags)/(g\d)/", __file__)
AGE_MAXIMAL_MIN = 15

if TROUVE:
    G = TROUVE.group(1)

    with DAG(f"{G}_supervision_streaming", start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
             schedule="*/10 * * * *", catchup=False, max_active_runs=1, tags=[G],
             default_args={"retries": 1, "retry_delay": timedelta(minutes=2)}) as dag:

        @task(execution_timeout=timedelta(minutes=5))
        def verifier_fraicheur():
            import requests
            url = (f"http://namenode:9870/webhdfs/v1/datalake/{G}/_checkpoints/streaming/"
                   f"silver_capteurs/commits?op=LISTSTATUS&user.name={G}")
            reponse = requests.get(url, timeout=30)
            reponse.raise_for_status()
            fichiers = reponse.json()["FileStatuses"]["FileStatus"]
            dernier = max(f["modificationTime"] for f in fichiers)
            age = (pendulum.now("UTC").timestamp() - dernier / 1000) / 60
            print(f"Dernier lot validé il y a {age:.0f} min (maximum {AGE_MAXIMAL_MIN})")
            if age > AGE_MAXIMAL_MIN:
                raise RuntimeError("Le streaming ne produit plus de données récentes")

        verifier_fraicheur()
