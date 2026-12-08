"""Spark Structured Streaming Kafka consumer with PostgreSQL idempotent writes.

Run with spark-submit and Kafka + PostgreSQL connector packages. The current
foreachPartition writer is a starter; production deployments should benchmark
partition sizing, connection pooling, and the selected durable checkpoint store.
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, from_json, lit, when
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType


EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("symbol", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("price", DoubleType(), True),
    StructField("volume", LongType(), True),
    StructField("source", StringType(), True),
    StructField("sentiment_score", DoubleType(), True),
    StructField("sentiment_label", StringType(), True),
])


def postgres_config():
    return {
        "host": os.getenv("PGHOST", "localhost"),
        "port": int(os.getenv("PGPORT", "5432")),
        "dbname": os.getenv("PGDATABASE", "marketpulse"),
        "user": os.getenv("PGUSER", "marketpulse"),
        "password": os.environ["PGPASSWORD"],
    }


def write_ticks_partition(rows):
    import psycopg2
    from psycopg2.extras import execute_values

    config = postgres_config()
    connection = psycopg2.connect(**config)
    sql = """INSERT INTO market_ticks
      (event_id, symbol, event_ts, price, volume, source, sentiment_score, sentiment_label, raw_payload)
      VALUES %s
      ON CONFLICT (event_id) DO NOTHING"""
    try:
        with connection, connection.cursor() as cursor:
            values = []
            for row in rows:
                values.append((row.event_id, row.symbol, row.event_ts, row.price, row.volume,
                               row.source, row.sentiment_score, row.sentiment_label, row.raw_payload))
                if len(values) >= 500:
                    execute_values(cursor, sql, values, template="(%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)")
                    values.clear()
            if values:
                execute_values(cursor, sql, values, template="(%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)")
    finally:
        connection.close()


def write_dead_letters_partition(rows):
    import psycopg2
    from psycopg2.extras import execute_values

    config = postgres_config()
    connection = psycopg2.connect(**config)
    sql = "INSERT INTO dead_letter_events (event_id, error_reason, raw_payload) VALUES %s"
    try:
        with connection, connection.cursor() as cursor:
            values = [(row.event_id, row.error_reason, row.raw_payload) for row in rows]
            if values:
                execute_values(cursor, sql, values, template="(%s,%s,%s::jsonb)")
    finally:
        connection.close()


def process_batch(batch_df, _batch_id):
    if batch_df.isEmpty():
        return

    parsed = batch_df.select(
        col("value").cast("string").alias("raw_payload"),
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("event"),
    ).select("raw_payload", "event.*")

    errors = concat_ws("; ",
        when(col("event_id").isNull() | (col("event_id") == ""), lit("event_id missing")),
        when(col("symbol").isNull() | (col("symbol") == ""), lit("symbol missing")),
        when(col("event_ts").isNull(), lit("event_ts missing or invalid")),
        when(col("price").isNull() | (col("price") <= 0), lit("price missing or not positive")),
        when(col("volume").isNull() | (col("volume") < 0), lit("volume missing or negative")),
        when(col("source").isNull() | (col("source") == ""), lit("source missing")),
        when(col("sentiment_score").isNotNull() & ((col("sentiment_score") < -1) | (col("sentiment_score") > 1)), lit("sentiment_score outside [-1,1]")),
    )
    checked = parsed.withColumn("error_reason", errors)
    invalid = checked.filter(col("error_reason") != "").select("event_id", "error_reason", "raw_payload")
    valid = checked.filter(col("error_reason") == "").select(
        "event_id", "symbol", "event_ts", "price", "volume", "source",
        "sentiment_score", "sentiment_label", "raw_payload",
    )
    invalid.foreachPartition(write_dead_letters_partition)
    valid.foreachPartition(write_ticks_partition)


def main():
    spark = (SparkSession.builder.appName("marketpulse-market-ticks")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    topic = os.getenv("KAFKA_TOPIC", "market.ticks")
    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", bootstrap)
              .option("subscribe", topic)
              .option("startingOffsets", os.getenv("KAFKA_STARTING_OFFSETS", "latest"))
              .option("failOnDataLoss", "false")
              .load())
    query = (stream.writeStream.foreachBatch(process_batch)
             .option("checkpointLocation", os.getenv("SPARK_CHECKPOINT", "./data/checkpoints/market-ticks"))
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
