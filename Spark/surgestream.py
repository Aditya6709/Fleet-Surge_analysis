
import os

import mysql.connector

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window,
    when,
    sum,
    approx_count_distinct,
    greatest,
    least,
    lit,
    round
)
from pyspark.sql.types import StructType, StructField, StringType


# 1. Incoming Kafka JSON schema
schema = StructType([
    StructField("zone_id", StringType()),
    StructField("driver_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", StringType())
])


# 2. Database and Kafka configuration
mysql_config = {
    "host": os.getenv("DB_HOST", "mysql"),
    "port": int(os.getenv("DB_PORT", "3306")),
    "user": os.getenv("DB_USER", "root"),
    "password": os.getenv("DB_PASSWORD", "rootpassword"),
    "database": os.getenv("DB_NAME", "fleet_surge"),
}

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP",
    "kafka-1:19092,kafka-2:19092"
)


# 3. Spark streaming metrics listener
class RateListener(StreamingQueryListener):

    def onQueryStarted(self, event):
        print(
            f"[SPARK] Query started: {event.name}",
            flush=True
        )

    def onQueryProgress(self, event):
        p = event.progress

        input_rate = p.inputRowsPerSecond
        processing_rate = p.processedRowsPerSecond
        input_rows = p.numInputRows

        batch_duration = p.durationMs.get(
            "triggerExecution", 0
        )

        print("\n========== SPARK METRICS ==========", flush=True)
        print(f"Batch ID          : {p.batchId}", flush=True)
        print(f"Input rows        : {input_rows}", flush=True)
        print(
            f"Input rate        : {input_rate:.2f} rows/sec",
            flush=True
        )
        print(
            f"Processing rate   : {processing_rate:.2f} rows/sec",
            flush=True
        )
        print(
            f"Batch duration    : {batch_duration} ms",
            flush=True
        )
        print("===================================\n", flush=True)

    def onQueryTerminated(self, event):
        print(
            f"[SPARK] Query terminated: {event.id}",
            flush=True
        )


# 4. Create Spark session
spark = (
    SparkSession.builder
    .appName("FleetSurgeStream")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    )
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.port", "4040")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Register BEFORE starting the streaming query
spark.streams.addListener(RateListener())


# 5. Read events from Kafka
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", "fleet.events")
    .option("startingOffsets", "latest")
    .load()
)


# 6. Parse JSON events
json_data = raw.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
)

events = json_data.select(
    "data.zone_id",
    "data.driver_id",
    "data.event_type",
    to_timestamp("data.event_time").alias("event_time")
)

events = events.withWatermark("event_time", "1 minute")


# 7. Aggregate events into 30-second zone windows
metrics = (
    events
    .groupBy(
        window("event_time", "30 seconds"),
        "zone_id"
    )
    .agg(
        approx_count_distinct(
            when(
                col("event_type") == "PING",
                col("driver_id")
            )
        ).alias("active_drivers"),

        sum(
            when(
                col("event_type") == "REQUEST",
                1
            ).otherwise(0)
        ).alias("ride_requests")
    )
)


# 8. Calculate surge multiplier
metrics = metrics.withColumn(
    "surge_multiplier",
    round(
        least(
            lit(2.5),
            greatest(
                lit(1.0),
                col("ride_requests")
                / greatest(col("active_drivers"), lit(1))
            )
        ),
        2
    )
)


# 9. Extract window boundaries
metrics = metrics.select(
    "zone_id",
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    "active_drivers",
    "ride_requests",
    "surge_multiplier"
)


# 10. Save aggregated results to MySQL
def save_to_mysql(batch, batch_id):
    rows = batch.collect()

    if not rows:
        return

    conn = mysql.connector.connect(**mysql_config)

    try:
        cursor = conn.cursor()

        try:
            for row in rows:
                start = row.window_start.strftime(
                    "%Y-%m-%d %H:%M:%S"
                )
                end = row.window_end.strftime(
                    "%Y-%m-%d %H:%M:%S"
                )
                surge = float(row.surge_multiplier)

                cursor.execute("""
                    INSERT INTO zone_window_metrics
                    (
                        zone_id,
                        window_start,
                        window_end,
                        active_drivers,
                        ride_requests,
                        surge_multiplier
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        active_drivers = VALUES(active_drivers),
                        ride_requests = VALUES(ride_requests),
                        surge_multiplier = VALUES(surge_multiplier)
                """, (
                    row.zone_id,
                    start,
                    end,
                    int(row.active_drivers),
                    int(row.ride_requests),
                    surge
                ))

                # Create an alert once per zone and window
                if surge >= 1.5:
                    cursor.execute("""
                        INSERT INTO surge_alerts
                        (zone_id, window_start, surge_multiplier)
                        SELECT %s, %s, %s FROM DUAL
                        WHERE NOT EXISTS (
                            SELECT 1 FROM surge_alerts
                            WHERE zone_id = %s
                              AND window_start = %s
                        )
                    """, (
                        row.zone_id,
                        start,
                        surge,
                        row.zone_id,
                        start
                    ))

            conn.commit()

        except Exception:
            conn.rollback()
            raise

        finally:
            cursor.close()

    finally:
        conn.close()


# 11. Start streaming query
query = (
    metrics.writeStream
    .queryName("fleet_surge_metrics")
    .outputMode("update")
    .foreachBatch(save_to_mysql)
    .option(
        "checkpointLocation",
        "/app/spark_checkpoint"
    )
    .start()
)

query.awaitTermination()
