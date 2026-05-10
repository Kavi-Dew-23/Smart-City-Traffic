from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, avg, lit, concat
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
)

# ── Schema matching the producer JSON ──────────────────────────
SCHEMA = StructType([
    StructField("sensor_id",     StringType(),    True),
    StructField("junction_name", StringType(),    True),
    StructField("timestamp",     TimestampType(), True),
    StructField("vehicle_count", IntegerType(),   True),
    StructField("avg_speed",     DoubleType(),    True),
])

KAFKA_BROKER   = "kafka:9092"
KAFKA_TOPIC    = "traffic-sensors"
POSTGRES_URL   = "jdbc:postgresql://postgres:5432/traffic_db"
POSTGRES_PROPS = {
    "user":     "traffic_user",
    "password": "traffic_pass",
    "driver":   "org.postgresql.Driver",
}

def write_to_postgres(df, epoch_id, table):
    df.write.jdbc(url=POSTGRES_URL, table=table, mode="append", properties=POSTGRES_PROPS)

def main():
    spark = (
        SparkSession.builder
        .appName("SmartCityTrafficProcessor")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.postgresql:postgresql:42.7.1",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── Read from Kafka ─────────────────────────────────────────
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    # ── Parse JSON payload ──────────────────────────────────────
    parsed = (
        raw.select(from_json(col("value").cast("string"), SCHEMA).alias("data"))
        .select("data.*")
        .withWatermark("timestamp", "2 minutes")
    )

    # ── 1. Critical Alert Stream (avg_speed < 10 km/h) ─────────
    alerts = (
        parsed
        .filter(col("avg_speed") < 10)
        .withColumn(
            "alert_message",
            concat(
                lit("CRITICAL: "), col("junction_name"),
                lit(" speed "), col("avg_speed").cast("string"),
                lit(" km/h"),
            ),
        )
        .select("sensor_id", "junction_name", "timestamp",
                "vehicle_count", "avg_speed", "alert_message")
    )

    alerts_query = (
        alerts.writeStream
        .foreachBatch(lambda df, eid: write_to_postgres(df, eid, "critical_alerts"))
        .outputMode("append")
        .option("checkpointLocation", "/tmp/checkpoints/alerts")
        .start()
    )

    # ── 2. 5-Minute Tumbling Window — Congestion Index ──────────
    # Congestion Index = (avg_vehicle_count / avg_speed) * 10
    windowed = (
        parsed
        .groupBy(
            col("sensor_id"),
            window(col("timestamp"), "5 minutes"),
        )
        .agg(
            avg("vehicle_count").alias("avg_vehicle_count"),
            avg("avg_speed").alias("avg_speed"),
        )
        .withColumn(
            "congestion_index",
            (col("avg_vehicle_count") / col("avg_speed") * 10).cast("decimal(5,2)"),
        )
        .select(
            col("sensor_id"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("avg_vehicle_count"),
            col("avg_speed"),
            col("congestion_index"),
        )
    )

    windows_query = (
        windowed.writeStream
        .foreachBatch(lambda df, eid: write_to_postgres(df, eid, "congestion_windows"))
        .outputMode("update")
        .option("checkpointLocation", "/tmp/checkpoints/windows")
        .start()
    )

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
