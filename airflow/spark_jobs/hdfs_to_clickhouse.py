from pyspark.sql import SparkSession
import pandas as pd
import clickhouse_connect
import os

def main():
    spark = SparkSession.builder.appName("HDFS_to_ClickHouse").getOrCreate()

    df = spark.read.parquet(os.getenv("HDFS_INPUT_PATH"))
    pandas_df = df.toPandas()

    pandas_df['network_company'] = pandas_df['network_company'].apply(lambda x: x if isinstance(x, list) else [])
    pandas_df['station_extra_payment'] = pandas_df['station_extra_payment'].apply(lambda x: x if isinstance(x, list) else [])

    string_columns = ['network_system', 'station_extra_address', 'station_extra_post_code']
    for col in string_columns:
        if col in pandas_df.columns: pandas_df[col] = pandas_df[col].fillna("")

    if 'station_timestamp' in pandas_df.columns: pandas_df['station_timestamp'] = pd.to_datetime(pandas_df['station_timestamp'], errors='coerce')
    if 'station_extra_last_updated' in pandas_df.columns: pandas_df['station_extra_last_updated'] = pd.to_datetime(pandas_df['station_extra_last_updated'], errors='coerce')

    ch_host = os.getenv("CH_HOST")
    ch_port = int(os.getenv("CH_PORT"))
    ch_db = os.getenv("CH_DB")
    ch_user = os.getenv("CH_USER")
    ch_password = os.getenv("CH_PASSWORD")
    ch_table = os.getenv('CH_TABLE')

    client = clickhouse_connect.get_client(
        host=ch_host,
        port=ch_port,
        username=ch_user,
        password=ch_password,
        database=ch_db
    )

    client.insert_df(ch_table, pandas_df)
    client.close()
    
    spark.stop()

if __name__ == "__main__":
    main()