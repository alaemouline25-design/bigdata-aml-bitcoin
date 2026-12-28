from datetime import timedelta

from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator

PROJET = "/workspaces/bigdata-aml-bitcoin"
PYTHON = "/usr/local/bin/python"

with DAG(
    "collecte",
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    params={"panne": Param(False, type="boolean")},
):
    direct = BashOperator(
        task_id="direct",
        bash_command=(
            "{% if params.panne %}HTTPS_PROXY=http://127.0.0.1:9 {% endif %}"
            + PYTHON
            + " -m producer.producer_live --sortie kafka --duree 300"
        ),
        cwd=PROJET,
        retries=1,
        retry_delay=timedelta(seconds=30),
    )

    rejeu = BashOperator(
        task_id="rejeu",
        bash_command=PYTHON + " producer/replay.py --sortie kafka --source csv --pas-min 35 --limite 1000",
        cwd=PROJET,
        trigger_rule="all_failed",  # seulement si le direct a échoué
    )

    direct >> rejeu