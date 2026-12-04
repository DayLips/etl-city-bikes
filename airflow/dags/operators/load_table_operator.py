from typing import List, Optional
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import BaseOperator
from airflow.exceptions import AirflowException
import psycopg2 as pg
import json
import os

class LoadTableOperator(BaseOperator):
    template_fields = ('table_dml',)

    def __init__(self, table_name: str, file_path: str, columns: List[str], conflict_target: List[str], parser_type: str, conn_id: str = 'postgres_citybikes', *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.table_name = table_name
        self.file_path = file_path
        self.columns = columns
        self.conflict_target = conflict_target
        self.parser_type = parser_type
        self.conn_id = conn_id

    def _parse_json(self):
        data_to_insert = []
        if os.path.isdir(self.file_path): files = [os.path.join(self.file_path, file) for file in os.listdir(self.file_path) if file.endswith(".json")]
        else: files = [self.file_path]

        for file_path in files:
            with open(file_path, "r", encoding="utf-8") as f:
                payload = json.load(f)

            if self.parser_type == 'networks':
                networks = payload.get("networks", []) if isinstance(payload, dict) else payload
                for network in networks:
                    location = network.get("location", {})
                    data_to_insert.append((
                        network.get("id"),
                        network.get("name"),
                        location.get("latitude"),
                        location.get("longitude"),
                        location.get("city"),
                        location.get("country"),
                        network.get("href"),
                        network.get("company", []),
                        network.get("gbfs_href"),
                        network.get("system"),
                        network.get("source"),
                        network.get("ebikes")
                    ))
            elif self.parser_type == 'stations':
                base_name = os.path.splitext(os.path.basename(file_path))[0]
                network_id = base_name.replace("stations_", "", 1)

                stations = payload.get("stations", []) if isinstance(payload, dict) else payload
                for station in stations:
                    extra = station.get("extra", {})
                    data_to_insert.append((
                        network_id,
                        station.get("name"),
                        station.get("latitude"),
                        station.get("longitude"),
                        station.get("bikes"),
                        station.get("free"),
                        station.get("timestamp"),
                        json.dumps(extra) if extra else None
                    ))

        return data_to_insert

    def execute(self, context):
        self.log.info(f"Reading data from {self.file_path} for table {self.table_name}")
        try:
            data = self._parse_json()
            if not data:
                self.log.warning("No data found to load")
                return
            
            hook = PostgresHook(postgres_conn_id = self.conn_id)
            self.log.info(f"Inserting {len(data)} rows")

            if self.conflict_target:
                hook.upsert_rows(
                    table=self.table_name,
                    rows=data,
                    target_fields=self.columns,
                    conflict_fields=self.conflict_target,
                    on_conflict_update=False,
                    commit_every=1000
                )
            else:
                hook.insert_rows(
                    table=self.table_name,
                    rows=data,
                    target_fields=self.columns,
                    commit_every=1000
                )

            self.log.info(f"Successfully loaded {len(data)} rows into {self.table_name}")  
        except Exception as e:
            self.log.error(f"Failed to load data into {self.table_name}: {str(e)}")
            raise AirflowException(f"Data loading failed: {str(e)}")