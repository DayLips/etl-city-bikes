from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import BaseOperator
from airflow.exceptions import AirflowException
import psycopg2 as pg

class CreateTableOperator(BaseOperator):
    template_fields = ('table_ddl',)

    def __init__(self, table_name: str, table_ddl: str, conn_id: str = 'postgres_citybikes', *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.table_name = table_name
        self.table_ddl = table_ddl
        self.conn_id = conn_id

    def execute(self, context):
        self.log.info(f"Creating table {self.table_name}")

        try:
            hook = PostgresHook(postgres_conn_id = self.conn_id)
            hook.run(self.table_ddl)
            self.log.info(f"Table {self.table_name} created successfully")
        except Exception as e:
            self.log.error(f"Failed to create table {self.table_name}: {str(e)}")
            raise AirflowException(f"Table creation failed: {str(e)}")