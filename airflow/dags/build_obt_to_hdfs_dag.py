from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.hooks.base import BaseHook
from datetime import datetime

postgres_connection = BaseHook.get_connection("postgres_citybikes")
jdbc_url = f"jdbc:postgresql://{postgres_connection.host}:{postgres_connection.port}/{postgres_connection.schema}"

DEFAULD_ARGS = {
    'owner': 'admin',
    'retries': 2,
    'retry_delay': 600,
    'start_date': datetime(2026, 12, 4)
}

with DAG(
    dag_id="build_obt_to_hdfs_processing_dag",
    tags=['1', 'admin'],
    default_args=DEFAULD_ARGS,
    description='DAG automated data table OBT in hdfs creation and data loading',
    schedule='@daily',
    max_active_runs=1,
    max_active_tasks=1,
    catchup=False
) as dag:
    start_dag = EmptyOperator(task_id='start_dag')
    end_dag = EmptyOperator(task_id='end_dag')

    build_obt_dag = SparkSubmitOperator(
        task_id="buid_obt_dag",
        application="/opt/airflow/spark_jobs/build_obt.py",
        conn_id="spark_default",
        jars="/opt/airflow/spark_jobs/postgresql-42.7.2.jar",
        name="citybikes_obt_job",
        verbose=True,
        env_vars={
            "PG_URL": jdbc_url,
            "PG_USER": postgres_connection.login,
            "PG_PASSWORD": postgres_connection.password
        }
    )

    trigger_hdfs_to_clickhouse = TriggerDagRunOperator(
        task_id='trigger_hdfs_to_clickhouse_dag',
        trigger_dag_id='hdfs_to_clickhouse_processing_dag',
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True
    )

    start_dag >> build_obt_dag >> end_dag >> trigger_hdfs_to_clickhouse