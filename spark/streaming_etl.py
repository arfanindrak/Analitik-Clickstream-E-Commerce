import os
import sys
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, approx_count_distinct, avg, sum, when, struct, to_json, lit, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Import our custom Elasticsearch writer
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from elasticsearch_writer import bulk_write_to_es

# Configuration
KAFKA_BROKER = os.getenv("KAFKA_INTERNAL_BOOTSTRAP_SERVERS", "kafka:29092")
INPUT_TOPIC = os.getenv("PRODUCER_TOPIC", "ecommerce_clickstream")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "ecommerce_dlq")
CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/opt/spark/checkpoints")

def main():
    print("Starting Spark Structured Streaming Clickstream Processor...")
    print(f"Kafka Bootstrap Servers: {KAFKA_BROKER}")
    print(f"Input Topic: {INPUT_TOPIC}")
    print(f"DLQ Topic: {DLQ_TOPIC}")
    print(f"Checkpoint Directory: {CHECKPOINT_DIR}")

    # Initialize Spark Session
    # Include Kafka package dependency
    spark = SparkSession.builder \
        .appName("ClickstreamRealtimeAnalytics") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    # Define Schema for clickstream events
    clickstream_schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_category", StringType(), True),
        StructField("product_price", DoubleType(), True),
        StructField("page_url", StringType(), True),
        StructField("referrer", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("geo_location", StringType(), True),
        StructField("timestamp", TimestampType(), True)
    ])

    # Read stream from Kafka
    kafka_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", INPUT_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

    # Convert binary values to String
    raw_events = kafka_stream.selectExpr("CAST(key AS STRING) as kafka_key", "CAST(value AS STRING) as json_value")

    # Parse JSON using the schema
    parsed_events = raw_events.withColumn("data", from_json(col("json_value"), clickstream_schema)) \
                              .select("kafka_key", "json_value", "data.*")

    # --- Schema Enforcement & Validation ---
    # We define invalid messages as:
    # 1. Parsing failed (data struct is null)
    # 2. Key fields are null: event_id, user_id, event_type, or timestamp
    # 3. product_price is invalid (Spark from_json will set product_price to null if it cannot parse as double)
    #    Let's check if the raw JSON has a price, but the parsed price is null, then it's wrong type!
    
    # Check if raw JSON value contains price key, but parsed price is null (wrong data type)
    is_price_error = col("json_value").contains('"product_price"') & col("product_price").isNull()

    is_invalid = (
        col("event_id").isNull() |
        col("user_id").isNull() |
        col("event_type").isNull() |
        col("timestamp").isNull() |
        is_price_error
    )

    # Filter Valid & Invalid events
    valid_events = parsed_events.filter(~is_invalid)
    invalid_events = parsed_events.filter(is_invalid)

    # --- Dead Letter Queue Stream ---
    # Construct a DLQ payload containing raw message, validation status, and a processing timestamp
    dlq_payload = invalid_events.select(
        col("event_id").alias("key"),
        to_json(struct(
            col("json_value").alias("raw_event"),
            current_timestamp().alias("failed_at"),
            when(col("event_id").isNull(), "Missing event_id")
            .when(col("user_id").isNull(), "Missing user_id")
            .when(col("event_type").isNull(), "Missing event_type")
            .when(col("timestamp").isNull(), "Missing timestamp")
            .when(is_price_error, "Invalid product_price data type")
            .otherwise("Malformed JSON or schema mismatch").alias("error_reason")
        )).alias("value")
    )

    # Stream invalid events to Kafka DLQ Topic
    dlq_query = dlq_payload.writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("topic", DLQ_TOPIC) \
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/dlq") \
        .start()

    # --- Analytics & Aggregations (Valid Streams only) ---
    
    # 1. Tumbling Window Aggregation (1-minute intervals)
    # Summarize events by type: event_count, unique_users, avg_price
    tumbling_window_df = valid_events \
        .withWatermark("timestamp", "30 seconds") \
        .groupBy(
            window(col("timestamp"), "1 minute"),
            col("event_type")
        ) \
        .agg(
            count("*").alias("event_count"),
            approx_count_distinct("user_id").alias("unique_users"),
            avg("product_price").alias("avg_price")
        )

    # 2. Sliding Window Aggregation (5-minute window, slide every 10 seconds)
    # Track top categories, cart additions, and purchases
    sliding_window_df = valid_events \
        .withWatermark("timestamp", "1 minute") \
        .groupBy(
            window(col("timestamp"), "5 minutes", "10 seconds"),
            col("product_category")
        ) \
        .agg(
            count("*").alias("total_clicks"),
            sum(when(col("event_type") == "add_to_cart", 1).otherwise(0)).alias("cart_additions"),
            sum(when(col("event_type") == "purchase", 1).otherwise(0)).alias("purchases")
        )

    # --- Write Outputs to Elasticsearch Sinks ---
    
    # Sink Tumbling Window Aggregation to Elasticsearch index `clickstream-tumbling`
    tumbling_query = tumbling_window_df.writeStream \
        .outputMode("update") \
        .foreachBatch(bulk_write_to_es("clickstream-tumbling")) \
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/tumbling") \
        .trigger(processingTime="5 seconds") \
        .start()

    # Sink Sliding Window Aggregation to Elasticsearch index `clickstream-sliding`
    sliding_query = sliding_window_df.writeStream \
        .outputMode("update") \
        .foreachBatch(bulk_write_to_es("clickstream-sliding")) \
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/sliding") \
        .trigger(processingTime="10 seconds") \
        .start()

    # Sink DLQ Stream to Elasticsearch as well for direct monitoring
    # Let's read back from Kafka DLQ Topic and write to ES index `clickstream-dlq`
    dlq_to_es_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", DLQ_TOPIC) \
        .load() \
        .selectExpr("CAST(value AS STRING) as json_value")
        
    dlq_to_es_parsed = dlq_to_es_stream.withColumn("data", from_json(col("json_value"), StructType([
        StructField("raw_event", StringType(), True),
        StructField("failed_at", TimestampType(), True),
        StructField("error_reason", StringType(), True)
    ]))).select("data.*")

    dlq_es_query = dlq_to_es_parsed.writeStream \
        .outputMode("append") \
        .foreachBatch(bulk_write_to_es("clickstream-dlq", id_field="failed_at")) \
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/dlq_to_es") \
        .trigger(processingTime="5 seconds") \
        .start()

    # Wait for all queries to finish
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
