TABLE_CONFIG = [
    {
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
                    networks_id VARCHAR(255) REFERENCES a_dengub_networks(id),
                    name VARCHAR(255),
                    latitude NUMERIC(9, 6),
                    longitude NUMERIC(9, 6),
                    bikes INT,
                    free INT,
                    station_timestamp TIMESTAMP,
                    uid INT,
                    normal_bikes INT,
                    ebikes INT,
                    slots INT,
                    online BOOLEAN,
                    UNIQUE (networks_id, name)
                )
            """
        }
    }
]