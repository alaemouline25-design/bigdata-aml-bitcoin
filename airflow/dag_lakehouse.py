from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


def tache(nom, module):
    return BashOperator(
        task_id=nom,
        bash_command=f"/usr/local/bin/python -m {module}",
        cwd="/workspaces/bigdata-aml-bitcoin",
        retries=1,
        env={"SPARK_DRIVER_MEMORY": "2g"},
        append_env=True,
    )


with DAG("lakehouse", schedule="@daily", catchup=False, max_active_runs=1):
    bronze = tache("bronze", "lakehouse.bronze")
    silver = tache("silver", "lakehouse.silver")
    controle = tache("controle_qualite", "lakehouse.quality_checks")
    gold = tache("gold", "lakehouse.gold")

    bronze >> silver >> controle >> gold