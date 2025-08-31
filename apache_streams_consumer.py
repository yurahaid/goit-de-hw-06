from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, FloatType
from pyspark.sql import SparkSession
from configs import kafka_config
import os

from setup_topics import topic_sensors

# Ensure proper Spark submit arguments with compatible Kafka dependencies
os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-streaming-kafka-0-10_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 pyspark-shell'

spark = (SparkSession.builder
         .appName("KafkaStreaming")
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
        .option("maxOffsetsPerTrigger", "1000") \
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


# Display the clean data on the console in streaming mode
displaying_query = sensors_df_grouped.writeStream \
    .trigger(processingTime="30 seconds") \
    .outputMode("complete") \
    .format("console") \
    .option("checkpointLocation", "/tmp/checkpoints-5") \
    .option("truncate", False) \
    .start()

displaying_query.awaitTermination()
