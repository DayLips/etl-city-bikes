from airflow.hooks.base import BaseHook
from airflow.models import BaseOperator
from airflow.exceptions import AirflowException
import clickhouse_connect

class CreateOBTTableOperator(BaseOperator):
    template_fields = ('table_ddl',)

    def __init__(self, table_name: str, table_ddl: str, conn_id: str = 'clickhouse_citybikes', *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.table_name = table_name
        self.table_ddl = table_ddl
        self.conn_id = conn_id

    def execute(self, context):
        self.log.info(f"Creating OBT table {self.table_name}")

        try:
            connection = BaseHook.get_connection(self.conn_id)
            client = clickhouse_connect.get_client(
                host=connection.host,
                port=connection.port,
                username=connection.login,
                password=connection.password,
                database=connection.schema
            )

            client.command(self.table_ddl)

            self.log.info(f"Truncating table {self.table_name} before loading new data...")
            client.command(f"TRUNCATE TABLE IF EXISTS {self.table_name}")

            client.close()

            self.log.info(f"Table {self.table_name} is ready and empty for new data")
        except Exception as e:
            self.log.error(f"Failed to create table {self.table_name}: {str(e)}")
            raise AirflowException(f"Table creation failed: {str(e)}")