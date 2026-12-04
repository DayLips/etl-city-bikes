from airflow.hooks import BaseHook
from airflow.models import BaseOperator
from airflow.exceptions import AirflowException
from airflow.sdk.definitions._internal.abstractoperator import DEFAULT_EMAIL_ON_FAILURE, DEFAULT_EMAIL_ON_RETRY, DEFAULT_IGNORE_FIRST_DEPENDS_ON_PAST, DEFAULT_OWNER, DEFAULT_POOL_SLOTS, DEFAULT_PRIORITY_WEIGHT, DEFAULT_QUEUE, DEFAULT_RETRIES, DEFAULT_RETRY_DELAY, DEFAULT_TRIGGER_RULE, DEFAULT_WAIT_FOR_PAST_DEPENDS_BEFORE_SKIPPING, DEFAULT_WEIGHT_RULE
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
        connection = BaseHook.get_connection(self.conn_id)

        try:
            with pg.connect(dbname='citybikes', user=connection.login, password=connection.password, host=connection.host, port=connection.port) as conn:
                cursor = conn.cursor()
                cursor.execute(self.table_ddl)
                conn.commit()

            self.log.info(f"Table {self.table_name} created successfully")
        except Exception as e:
            self.log.error(f"Failed to create table {self.table_name}: {str(e)}")
            raise AirflowException(f"Table creation failed: {str(e)}")