from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, FloatType
from pyspark.sql import SparkSession
from configs import kafka_config
import os

from setup_topics import topic_sensors, topic_alerts

# Ensure proper Spark submit arguments with compatible Kafka dependencies
os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-streaming-kafka-0-10_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 pyspark-shell'

spark = (SparkSession.builder
         .appName("KafkaStreamingWithAlerts")
         .master("local[*]")
         .getOrCreate())

try:
    kafka_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
        .option("kafka.security.protocol", "SASL_PLAINTEXT") \
        .option("kafka.sasl.mechanism", "PLAIN") \
        .option("kafka.sasl.jaas.config", kafka_config['spark_kafka_config']) \
        .option("subscribe", topic_sensors) \
        .option("startingOffsets", "earliest") \
        .option("maxOffsetsPerTrigger", "10000") \
        .load()
except Exception as e:
    print(f"Error initializing Kafka Stream: {e}")
    raise

# Define schema for incoming JSON data
json_schema = StructType([
    StructField("sensor_id", IntegerType(), False),
    StructField("timestamp", StringType(), False),
    StructField("temperature", FloatType(), False),
    StructField("humidity", FloatType(), False),
])


# Deserialize Kafka messages
sensors_df = kafka_df.selectExpr("CAST(value AS STRING) AS value_deserialized") \
    .withColumn("value_json", from_json(col("value_deserialized"), json_schema)) \
    .withColumn("timestamp", to_timestamp(col("value_json.timestamp"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("temperature", col("value_json.temperature")) \
    .withColumn("humidity", col("value_json.humidity")) \
    .withColumn("sensor_id", col("value_json.sensor_id")) \
    .drop("value_json", "value_deserialized")

sensors_df_with_watermark = sensors_df.withWatermark("timestamp", "10 seconds")
sensors_df_grouped = sensors_df_with_watermark.groupby(
        window("timestamp", "1 minutes", "30 seconds")
    ).avg("temperature", "humidity")

# Load alert conditions from CSV
alerts_conditions_schema = StructType([
    StructField("id", IntegerType(), False),
    StructField("humidity_min", FloatType(), True),
    StructField("humidity_max", FloatType(), True),
    StructField("temperature_min", FloatType(), True),
    StructField("temperature_max", FloatType(), True),
    StructField("code", IntegerType(), False),
    StructField("message", StringType(), False),
])

alerts_conditions_df = spark.read \
    .format("csv") \
    .schema(alerts_conditions_schema) \
    .option("header", "true") \
    .load("alerts_conditions.csv")


# Cross join with grouped data
alerts_stream = sensors_df_grouped.crossJoin(alerts_conditions_df) \
    .filter(
        ((col("humidity_min") == -999) | (col("avg(humidity)") >= col("humidity_min"))) &
        ((col("humidity_max") == -999) | (col("avg(humidity)") <= col("humidity_max"))) &
        ((col("temperature_min") == -999) | (col("avg(temperature)") >= col("temperature_min"))) &
        ((col("temperature_max") == -999) | (col("avg(temperature)") <= col("temperature_max")))
    ) \
    .select(
        struct(
            col("window.start").alias("start"),
            col("window.end").alias("end")
        ).alias("window"),
        col("avg(temperature)").alias("t_avg"),
        col("avg(humidity)").alias("h_avg"),
        col("code"),
        col("message"),
        current_timestamp().alias("timestamp")
    )

# Write alerts to kafak topic
alerts_to_kafka = alerts_stream.selectExpr(
    "CAST(code AS STRING) AS key",
    "to_json(struct(*)) AS value"
).writeStream \
    .trigger(processingTime="30 seconds") \
    .outputMode("append") \
    .format("kafka") \
    .option("truncate", False) \
    .option("maxOffsetsPerTrigger", None) \
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
    .option("kafka.security.protocol", "SASL_PLAINTEXT") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option("kafka.sasl.jaas.config", kafka_config['spark_kafka_config']) \
    .option("topic", topic_alerts) \
    .option("checkpointLocation", "/tmp/checkpoints-8") \
    .start()

alerts_to_kafka.processAllAvailable()
alerts_to_kafka.awaitTermination()