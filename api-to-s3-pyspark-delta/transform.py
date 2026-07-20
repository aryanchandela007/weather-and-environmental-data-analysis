import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, current_timestamp
from delta import configure_spark_with_delta_pip
from dotenv import load_dotenv  

# Tracks down the .env file in the exact same directory this script lives in


load_dotenv()

# 1. Spark Session Initialization with Delta Extensions
# Update your package configuration block to this:
spark = SparkSession.builder \
    .appName("Jaipur-Weather-Delta-Pipeline") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.4.0,io.delta:delta-spark_2.13:4.0.1") \
    .getOrCreate()

# 2. Attach Environment Variables for S3 Access
sc = spark.sparkContext
sc._jsc.hadoopConfiguration().set("fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID"))
sc._jsc.hadoopConfiguration().set("fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY"))
sc._jsc.hadoopConfiguration().set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

bucket_name = "weather-data-lake-bucket"
bronze_path = f"s3a://{bucket_name}/bronze/*/*/*/*.json"

print(f"Reading raw JSON logs from landing path: {bronze_path}")
df_raw = spark.read.json(bronze_path)
print(df_raw.show(5, truncate=False))
# 3. Flattening and Cleaning (Silver Layer Realization)
# We navigate the nested metadata from Open-Meteo
df_silver = df_raw.select(
    col("latitude").cast("double"),
    col("longitude").cast("double"),
    col("timezone").cast("string"),
    col("current.time").cast("string").alias("reading_time"),
    col("current.temperature_2m").cast("double").alias("temperature"),
    col("current.relative_humidity_2m").cast("int").alias("humidity"),
    col("current.apparent_temperature").cast("double").alias("feels_like"),
    col("current.wind_speed_10m").cast("double").alias("wind_speed")
).withColumn("reading_date", to_date(col("reading_time"), "yyyy-MM-dd'T'HH:mm"))


print("\n=== [SILVER LAYER] DAILY WEATHER METRICS ===")

print(df_silver.show())
# 4. Compiling Aggregations (Gold Layer Realization)
# Building a structural daily profile tracking global metrics
df_gold = df_silver.groupBy("reading_date", "timezone").agg(
    {"temperature": "max", "feels_like": "mean", "humidity": "avg"}
).withColumnRenamed("max(temperature)", "max_temperature") \
 .withColumnRenamed("avg(humidity)", "avg_humidity") \
 .withColumnRenamed("avg(feels_like)", "avg_apparent_temp") \
 .withColumn("updated_at", current_timestamp())


print("\n=== [GOLD LAYER] AGGREGATED DAILY WEATHER METRICS ===")
df_gold.show(truncate=False)


# 5. Commit to Delta Storage Destination
gold_path = f"s3a://{bucket_name}/gold/daily_weather_metrics"
print(f"Writing optimized Delta files out to: {gold_path}")

df_gold.write \
    .format("delta") \
    .mode("overwrite") \
    .save(gold_path)


print("Pipeline cycle run complete. Delta log metadata updated.")

spark.stop()