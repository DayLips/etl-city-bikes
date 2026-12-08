TABLE_CONFIG = {
    "networks": {
        "table_name": "a_dengub_networks",
        "table_ddl": """
            CREATE TABLE IF NOT EXISTS a_dengub_networks (
                id VARCHAR(255) PRIMARY KEY,
                name VARCHAR(255),
                latitude NUMERIC(9, 6),
                longitude NUMERIC(9, 6),
                city VARCHAR(255),
                country VARCHAR(255),
                href VARCHAR(255),
                company TEXT[],
                gbfs_href VARCHAR(255),
                system VARCHAR(255), 
                source VARCHAR(255),
                ebikes BOOLEAN
            )
        """
    },
    "stations": {
        "table_name": "a_dengub_stations",
        "table_ddl": """
            CREATE TABLE IF NOT EXISTS a_dengub_stations (
                id SERIAL PRIMARY KEY,
                network_id VARCHAR(255) REFERENCES a_dengub_networks(id),
                name VARCHAR(255),
                latitude NUMERIC(9, 6),
                longitude NUMERIC(9, 6),
                bikes INT,
                free INT,
                station_timestamp TIMESTAMP,
                extra JSONB,
                UNIQUE (network_id, name)
            )
        """
    },
    "citybikes_obt": {
        "table_name": "a_dengub_citybikes_obt",
        "table_ddl": """
            CREATE TABLE IF NOT EXISTS a_dengub_citybikes_obt (
                network_id String,
                network_name String,
                network_latitude Float64,
                network_longitude Float64,
                network_city String,
                network_country String,
                network_company Array(String),
                companies_count Int32,
                network_system String,
                station_name String,
                station_latitude Float64,
                station_longitude Float64,
                station_timestamp DateTime,
                station_free_bikes Int32,
                station_empty_slots Int32,
                station_extra_renting Nullable(Bool),
                station_extra_returning Nullable(Bool),
                station_extra_last_updated Nullable(DateTime),
                station_extra_slots Nullable(Int32),
                station_extra_ebikes Nullable(Int32),
                station_extra_has_ebikes Nullable(Bool),
                station_extra_payment Array(String),
                station_extra_payment_terminal Nullable(Bool),
                station_extra_address String,
                station_extra_post_code String,
                network_station String
            ) ENGINE = MergeTree()
            ORDER BY (network_id, station_name)
        """
    }
}