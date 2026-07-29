from pendulum import datetime

from airflow.decorators import dag

from cosmos import DbtTaskGroup
from cosmos.config import ProjectConfig, ProfileConfig, RenderConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping


@dag(
    dag_id="dbt_pipeline",
    start_date=datetime(2026, 7, 12, tz="Asia/Kathmandu"),
    schedule=None,
    catchup=False,
)
def dbt_pipeline():

    dbt = DbtTaskGroup(
        group_id="dbt",

        project_config=ProjectConfig(
            "/opt/airflow/dbt"
        ),

        profile_config=ProfileConfig(
            profile_name="dbt_project",
            target_name="dev",

            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="postgres_dwh",
                profile_args={
                    "schema": "staging",
                },
            ),
        ),

        render_config=RenderConfig(
            select=["path:snapshots", "path:models"],
        ),
    )



dag = dbt_pipeline()