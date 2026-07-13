from airflow.decorators import dag
from airflow.operators.empty import EmptyOperator
from pendulum import datetime

@dag(
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
)
def test_dag():
    EmptyOperator(task_id="start")

dag = test_dag()