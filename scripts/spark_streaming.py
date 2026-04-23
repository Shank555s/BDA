"""
Spark Structured Streaming — reads air_quality_data from Kafka,
computes real-time aggregations, classifies hazard status,
and writes results to output/processed_data.csv.
"""

import os
import sys
import logging

# ---------------------------------------------------------------------------
# Spark / Java environment setup (Windows)
# hadoop.dll must be on PATH so the JVM can load it via System.loadLibrary()
# ---------------------------------------------------------------------------
HADOOP_HOME = r"C:\hadoop"
HADOOP_BIN  = r"C:\hadoop\bin"

os.environ["HADOOP_HOME"] = HADOOP_HOME
os.environ["PATH"] = HADOOP_BIN + os.pathsep + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, TimestampType,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SPARK] %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("logs/spark_streaming.log", mode="a"),
    ],
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
KAFKA_BROKER   = "localhost:9092"
TOPIC          = "air_quality_data"
OUTPUT_PATH    = "output/processed_data.csv"
CHECKPOINT_DIR = "output/checkpoint"
BATCH_INTERVAL = "10 seconds"

SENSOR_SCHEMA = StructType([
    StructField("sensor_id",   StringType(),    True),
    StructField("location",    StringType(),    True),
    StructField("pm25",        DoubleType(),    True),
    StructField("pm10",        DoubleType(),    True),
    StructField("co",          DoubleType(),    True),
    StructField("no2",         DoubleType(),    True),
    StructField("temperature", DoubleType(),    True),
    StructField("humidity",    DoubleType(),    True),
    StructField("timestamp",   StringType(),    True),
])


def build_spark_session() -> SparkSession:
    """Create a local Spark session with Kafka connector on classpath."""
    spark = (
        SparkSession.builder
        .appName("AirQualityMonitoring")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        )
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def process_batch(batch_df, batch_id: int):
    """Called for each micro-batch; compute stats and append to CSV."""
    if batch_df.isEmpty():
        return

    # --- aggregate per sensor in this batch ---
    agg = (
        batch_df
        .groupBy("sensor_id", "location")
        .agg(
            F.avg("pm25").alias("avg_pm25"),
            F.max("pm25").alias("max_pm25"),
            F.avg("pm10").alias("avg_pm10"),
            F.avg("temperature").alias("avg_temperature"),
            F.avg("humidity").alias("avg_humidity"),
            F.avg("co").alias("avg_co"),
            F.avg("no2").alias("avg_no2"),
            F.count("*").alias("record_count"),
        )
        .withColumn(
            "status",
            F.when(F.col("avg_pm25") > 100, "Hazardous").otherwise("Safe"),
        )
        .withColumn(
            "processed_at",
            F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn("batch_id", F.lit(batch_id))
    )

    # --- round numeric columns for readability ---
    for col_name in ["avg_pm25", "max_pm25", "avg_pm10",
                     "avg_temperature", "avg_humidity", "avg_co", "avg_no2"]:
        agg = agg.withColumn(col_name, F.round(F.col(col_name), 2))

    # --- console output ---
    log.info("=== Batch %d ===", batch_id)
    agg.show(truncate=False)

    # --- persist to CSV (append) ---
    os.makedirs("output", exist_ok=True)
    rows = agg.collect()
    write_header = not os.path.exists(OUTPUT_PATH)

    with open(OUTPUT_PATH, "a", encoding="utf-8") as fh:
        if write_header:
            header = ",".join([f.name for f in agg.schema.fields])
            fh.write(header + "\n")
        for row in rows:
            line = ",".join(str(v) if v is not None else "" for v in row)
            fh.write(line + "\n")

    log.info("Batch %d written to %s (%d rows)", batch_id, OUTPUT_PATH, len(rows))


def main():
    log.info("Starting Spark Structured Streaming job…")
    spark = build_spark_session()

    # --- read raw bytes from Kafka ---
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # --- parse JSON payload ---
    parsed = (
        raw
        .select(
            F.from_json(
                F.col("value").cast(StringType()),
                SENSOR_SCHEMA,
            ).alias("data")
        )
        .select("data.*")
        .filter(F.col("sensor_id").isNotNull())
    )

    # --- write stream with foreachBatch ---
    query = (
        parsed.writeStream
        .outputMode("append")
        .trigger(processingTime=BATCH_INTERVAL)
        .foreachBatch(process_batch)
        .start()
    )

    log.info("Streaming query started. Waiting for data…")
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        log.info("Spark job stopped by user.")
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
