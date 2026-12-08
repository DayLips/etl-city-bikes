from pyspark.sql import SparkSession
import os

def main():
    spark = SparkSession.builder.appName("HDFS_to_ClickHouse").getOrCreate()

    df = spark.read.parquet(os.getenv("HDFS_INPUT_PATH"))

    ch_host = os.getenv("CH_HOST")
    ch_port = os.getenv("CH_PORT")
    ch_db = os.getenv("CH_DB")
    ch_user = os.getenv("CH_USER")
    ch_password = os.getenv("CH_PASSWORD")

    clickhouse_url = f"jdbc:clickhouse://{ch_host}:{ch_port}/{ch_db}"
    clickhouse_props = {
        "user": ch_user,
        "password": ch_password,
        "driver": "com.clickhouse.jdbc.ClickHouseDriver"
    }

    df.write.mode("append").option("batchsize", 10000).option("isolationLevel", "NONE").jdbc(url=clickhouse_url, table="citybikes_obt", properties=clickhouse_props)

    spark.stop()

if __name__ == "__main__":
    main()