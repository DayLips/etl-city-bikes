from operators.create_obt_table_operator import CreateOBTTableOperator
from config.table_config import TABLE_CONFIG

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime


DEFAULT_ARGS = {
    'owner': 'admin',
    'retries': 2,
    'retry_delay': 600,
    'start_date': datetime(2026, 12, 4)
}

with DAG(
    dag_id="hdfs_to_clickhouse_processing_dag",
    tags=['1', 'admin'],
    default_args=DEFAULT_ARGS,
    description='DAG automated data tables OBT creation and data loading from hdfs in ClickHouse',
    schedule='@daily',
    max_active_runs=1,
    max_active_tasks=1,
    catchup=False
) as dag:
    start_dag = EmptyOperator(task_id='start_dag')
    end_dag = EmptyOperator(task_id='end_dag')

    create_obt_table_in_clickhouse = CreateOBTTableOperator(
        task_id='create_obt_table_in_clickhouse',
        table_name=TABLE_CONFIG['citybikes_obt']['table_name'],
        table_ddl=TABLE_CONFIG['citybikes_obt']['table_ddl'],
        conn_id='clickhouse_citybikes'
    )

    clickhouse_connection = BaseHook.get_connection("clickhouse_citybikes")
    load_data_spark_hdfs_to_clickhouse = SparkSubmitOperator(
        task_id="load_data_spark_hdfs_to_clickhouse",
        application="/opt/airflow/spark_jobs/hdfs_to_clickhouse.py",
        conn_id="spark_default",
        name="hdfs_to_clickhouse_job",
        verbose=True,
        env_vars={
            "HDFS_INPUT_PATH": "hdfs://namenode:9000/user/a_dengub/dm/citybikes_obt",
            "CH_HOST": clickhouse_connection.host,
            "CH_PORT": str(clickhouse_connection.port),
            "CH_DB": clickhouse_connection.schema,
            "CH_USER": clickhouse_connection.login,
            "CH_PASSWORD": clickhouse_connection.password,
            "CH_TABLE": TABLE_CONFIG['citybikes_obt']['table_name']
        }
    )

    start_dag >> create_obt_table_in_clickhouse >> load_data_spark_hdfs_to_clickhouse >> end_dag
