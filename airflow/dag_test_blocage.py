from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


def tache(nom, module):
    return BashOperator(
        task_id=nom,
        bash_command=f"/usr/local/bin/python -m {module}",
        cwd="/workspaces/bigdata-aml-bitcoin",
        env={"AML_RACINE": "/tmp/aml_test", "SPARK_DRIVER_MEMORY": "2g"},
        append_env=True,
        retries=0,
    )


with DAG("test_blocage", schedule=None, max_active_runs=1):
    bronze = tache("bronze", "lakehouse.bronze")
    silver = tache("silver", "lakehouse.silver")
    controle = tache("controle_qualite", "lakehouse.quality_checks")
    gold = tache("gold", "lakehouse.gold")

    bronze >> silver >> controle >> gold