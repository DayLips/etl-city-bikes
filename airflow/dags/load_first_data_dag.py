from operators.create_table_operator import CreateTableOperator
from operators.load_table_operator import LoadTableOperator
from config.table_config import TABLE_CONFIG

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime

DEFAULT_ARGS = {
    'owner': 'admin',
    'retries': 2,
    'retry_delay': 600,
    'start_date': datetime(2026, 12, 4)
}

with DAG(
    dag_id="load_first_data_processing_dag",
    tags=['1', 'admin'],
    default_args=DEFAULT_ARGS,
    description='DAG automated data tables creation and data loading',
    schedule='@daily',
    max_active_runs=1,
    max_active_tasks=4,
    catchup=False
) as dag:
    start_dag = EmptyOperator(task_id='start_dag')
    end_dag = EmptyOperator(task_id='end_dag')

    create_table_a_dengub_networks = CreateTableOperator(
        task_id='create_table_a_dengub_networks',
        table_name=TABLE_CONFIG['networks']['table_name'],
        table_ddl=TABLE_CONFIG['networks']['table_ddl'],
        conn_id='postgres_citybikes'
    )

    create_table_a_dengub_stations = CreateTableOperator(
        task_id='create_table_a_dengub_stations',
        table_name=TABLE_CONFIG['stations']['table_name'],
        table_ddl=TABLE_CONFIG['stations']['table_ddl'],
        conn_id='postgres_citybikes'
    )

    load_networks = LoadTableOperator(
        task_id='load_networks',
        table_name=TABLE_CONFIG['networks']['table_name'],
        file_path='/opt/airflow/data/networks.json',
        columns=['id', 'name', 'latitude', 'longitude', 'city', 'country', 'href', 'company', 'gbfs_href', 'system', 'source', 'ebikes'],
        conflict_target=['id'],
        parser_type='networks',
        conn_id="postgres_citybikes"
    )

    load_stations = LoadTableOperator(
        task_id='load_stations',
        table_name=TABLE_CONFIG['stations']['table_name'],
        file_path='/opt/airflow/data/station_output',
        columns=['network_id', 'name', 'latitude', 'longitude', 'bikes', 'free', 'station_timestamp', 'extra'],
        conflict_target=['network_id', 'name'],
        parser_type='stations',
        conn_id='postgres_citybikes'
    )

    trigger_build_obt = TriggerDagRunOperator(
        task_id='trigger_build_obt',
        trigger_dag_id='build_obt_to_hdfs_processing_dag',
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True
    )
    
    start_dag >> create_table_a_dengub_networks >> load_networks >> end_dag
    start_dag >> create_table_a_dengub_stations >> load_stations >> end_dag
    end_dag >> trigger_build_obt