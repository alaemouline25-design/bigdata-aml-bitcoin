from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


def tache(nom, commande):
    return BashOperator(task_id=nom, bash_command="/usr/local/bin/python " + commande,
                        cwd="/workspaces/bigdata-aml-bitcoin")


with DAG("controle_messages", schedule="@daily", catchup=False, max_active_runs=1):
    kafka = tache("controle_kafka", "producer/consommateur_controle.py --tolerer-doublons")
    alertes = tache("controle_alertes", "-m streaming.controle_alertes")

    kafka >> alertes
