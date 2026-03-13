"""
### Snowflake Tutorial DAG

This DAG demonstrates how to use the SQLExecuteQueryOperator,
SnowflakeSqlApiOperator and SQLColumnCheckOperator to interact with Snowflake.
"""

from airflow.sdk import dag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.operators.sql import SQLColumnCheckOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeSqlApiOperator
from airflow.sdk.bases.operator import chain
from pendulum import datetime, duration
import os

_SNOWFLAKE_CONN_ID = "snowflake"
_SNOWFLAKE_DB = "SNOWFLAKE_LEARNING_DB"
_SNOWFLAKE_SCHEMA = "PUBLIC"
_SNOWFLAKE_TABLE = "DEMO_TABLE"


@dag(
    dag_display_name="Snowflake Tutorial DAG ❄️",
    start_date=datetime(2024, 9, 1),
    schedule=None,
    catchup=False,
    default_args={"owner": "airflow", "retries": 1, "retry_delay": duration(seconds=5)},
    doc_md=__doc__,
    tags=["tutorial"],
    template_searchpath=[
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "../include/sql")
    ],  # path to the SQL templates
)
def my_snowflake_dag():

    # you can execute SQL queries directly using the SQLExecuteQueryOperator
    create_or_replace_table = SQLExecuteQueryOperator(
        task_id="create_or_replace_table",
        conn_id=_SNOWFLAKE_CONN_ID,
        database="SNOWFLAKE_LEARNING_DB",
        sql=f"""
            CREATE OR REPLACE TABLE {_SNOWFLAKE_SCHEMA}.{_SNOWFLAKE_TABLE} (
                ID INT,
                NAME VARCHAR
            )
        """,
    )


    chain(
        create_or_replace_table
    )


my_snowflake_dag()
