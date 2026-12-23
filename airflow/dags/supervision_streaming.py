"""DAG de supervision du streaming (etape 7) : toutes les 10 minutes, verifie dans
Elasticsearch que des donnees recentes arrivent. En cas d'echec, une ligne est ecrite
dans /opt/airflow/logs/alertes.log.
"""
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from alertes import alerter_echec


@dag(
    dag_id="supervision_streaming",
    schedule="*/10 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2),
                  "on_failure_callback": alerter_echec},
    tags=["streaming", "supervision"],
)
def supervision_streaming():
    @task(execution_timeout=timedelta(minutes=5))
    def verifier_fraicheur():
        import verif_streaming
        verif_streaming.verifier()

    verifier_fraicheur()


if "/groupes/" not in __file__:
    supervision_streaming()
