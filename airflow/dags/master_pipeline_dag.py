from pendulum import datetime
from airflow.decorators import dag
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator


@dag(
    dag_id="master_pipeline",
    schedule="50 11 * * *",
    start_date=datetime(2025, 7, 11, tz="Asia/Kathmandu"),
    catchup=False,
    tags=["master", "orchestrator", "nepse"],
)
def master_pipeline():

    trigger_ingestion = TriggerDagRunOperator(
        task_id="trigger_companies_ingestion",
        trigger_dag_id="companies_ingestion",
        wait_for_completion=True,
        poke_interval=15,
        reset_dag_run=True,
    )

    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt_pipeline",
        trigger_dag_id="dbt_pipeline",
        wait_for_completion=True,
        poke_interval=15,
        reset_dag_run=True,
    )

    trigger_ingestion >> trigger_dbt


dag = master_pipeline()
