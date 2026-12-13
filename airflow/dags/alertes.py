"""Alerte commune aux DAG : appelee par Airflow quand une tache echoue (apres ses reprises)."""
import pendulum


def alerter_echec(context):
    ti = context["task_instance"]
    message = (f"ECHEC dag={ti.dag_id} tache={ti.task_id} "
               f"date={context.get('ds')} essai={ti.try_number} "
               f"erreur={context.get('exception')}")
    print(message)
    with open("/opt/airflow/logs/alertes.log", "a", encoding="utf-8") as f:
        f.write(f"{pendulum.now('UTC').isoformat()} {message}\n")
