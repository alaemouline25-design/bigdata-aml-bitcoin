from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG("controle_messages", schedule="@daily", catchup=False, max_active_runs=1):
    BashOperator(
        task_id="controle_kafka",
        bash_command="/usr/local/bin/python producer/consommateur_controle.py --tolerer-doublons",
        cwd="/workspaces/bigdata-aml-bitcoin",
    )
