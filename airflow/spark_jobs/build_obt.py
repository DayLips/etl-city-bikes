from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, BooleanType, ArrayType
import os

def main():
    spark = SparkSession.builder.appName("CityBikes_OBT").getOrCreate()

    PG_URL = os.getenv("PG_URL")
    PG_PROPS = {
        "user": os.getenv("PG_USER"),
        "password": os.getenv("PG_PASSWORD"),
        "driver": "org.postgresql.Driver"
    }

    df_networks = spark.read.jdbc(url=PG_URL, table="a_dengub_networks", properties=PG_PROPS)
    df_stations = spark.read.jdbc(url=PG_URL, table="a_dengub_stations", properties=PG_PROPS)

    extra_schema = StructType([
        StructField("renting", BooleanType(), True),
        StructField("returning", BooleanType(), True),
        StructField("last_updated", StringType(), True),
        StructField("slots", IntegerType(), True),
        StructField("ebikes", IntegerType(), True),
        StructField("has_ebikes", BooleanType(), True),
        StructField("payment", ArrayType(StringType()), True),
        StructField("payment-terminal", BooleanType(), True),
        StructField("address", StringType(), True),
        StructField("post_code", StringType(), True)
    ])

    df_stations = df_stations.withColumn("extra_parsed", f.from_json(f.col("extra"), extra_schema))
    df_joined = df_stations.alias("st").join(
        df_networks.alias("net"),
        f.col("st.network_id") == f.col("net.id"),
        "inner"
    )

    df_obt = df_joined.select(
        f.trim(f.col("net.id")).alias("network_id"),
        f.trim(f.col("net.name")).alias("network_name"),
        f.col(f.col("net.latitude")).cast("double").alias("network_latitude"),
        f.col(f.col("net.longitude")).cast("double").alias("network_longitude"),
        f.trim(f.col("net.city")).alias("network_city"),
        f.trim(f.col("net.country")).alias("network_country"),
        f.col(f.col("net.company")).alias("network_company"),
        f.size(f.col("net.company")).cast("int").alias("companies_count"),
        f.trim(f.col("net.system")).alias("network_system"),
        f.trim(f.col("st.name")).alias("station_name"),
        f.col(f.col("st.latitude")).cast("double").alias("station_latitude"),
        f.col(f.col("st.longitude")).cast("double").alias("station_longitude"),
        f.date_format(f.to_timestamp("st.station_timestamp"), "yyyy-MM-dd HH:mm:ss").alias("station_timestamp"),
        f.col("st.bikes").cast("int").alias("station_free_bikes"),
        f.col("st.free").cast("int").alias("station_empty_slots"),
        f.col("extra_parsed.renting").cast("boolean").alias("station_extra_renting"),
        f.col("extra_parsed.returning").cast("boolean").alias("station_extra_returning"),
        f.coalesce(
            f.date_format(f.to_timestamp("extra_parsed.last_updated", "yyyy-MM-dd HH:mm:ss"), "yyyy-MM-dd HH:mm:ss"),
            f.date_format(f.to_timestamp("extra_parsed.last_updated", "yyyy-MM-dd HH:mm:ss'Z'"), "yyyy-MM-dd HH:mm:ss"),
            f.date_format(f.to_timestamp("extra_parsed.last_updated", "yyyy-MM-dd HH:mm:ss.SSSSSS"), "yyyy-MM-dd HH:mm:ss")
        ).alias("station_extra_last_updated"),
        f.col("extra_parsed.slots").cast("int").alias("station_extra_slots"),
        f.col("extra_parsed.ebikes").cast("int").alias("station_extra_ebikes"),
        f.col("extra_parsed.has_ebikes").cast("boolean").alias("station_extra_has_ebikes"),
        f.col("extra_parsed.payment").alias("station_extra_payment"),
        f.col("extra_parsed.`payment-terminal`").cast("boolean").alias("station_extra_payment_terminal"),
        f.trim(f.col("extra_parsed.address")).alias("station_extra_address"),
        f.trim(f.col("extra_parsed.post_code")).alias("station_extra_post_code"),
        f.concat_ws("/", f.trim(f.col("net.name")), f.trim(f.col("st.name"))).alias("network_station")
    )

    output_path = "hdfs://namenode:9000/user/a_dengub/dm/citybikes_obt"
    df_obt.write.mode("overwrite").parquet(output_path)

    spark.stop()

if __name__ == "__main__":
    main()