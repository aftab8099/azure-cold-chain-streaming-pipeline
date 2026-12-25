# Databricks notebook source
# MAGIC %md
# MAGIC # Cold-Chain Streaming — Databricks Structured Streaming path
# MAGIC
# MAGIC Reads sensor events from **Azure Event Hubs** (Kafka protocol endpoint),
# MAGIC enforces schema, applies a **5-minute watermark**, deduplicates,
# MAGIC writes clean readings to a **Delta silver table**, raises
# MAGIC sustained-breach alerts into a Delta alerts table, and maintains
# MAGIC 5-minute window aggregates in a Delta gold table.
# MAGIC
# MAGIC This is the Spark alternative to the Stream Analytics query in
# MAGIC `azure/stream_analytics/`. See `docs/architecture.md` for when to
# MAGIC choose which. The Event Hubs connection string lives in a Databricks
# MAGIC secret scope backed by Key Vault — never in code.

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pyspark.sql.window import Window
from delta.tables import DeltaTable

spark = SparkSession.active()

EVENT_HUB_NAMESPACE = "coldchain-eh.servicebus.windows.net"  # <-- your namespace
EVENT_HUB_NAME = "cold-chain-events"
CONSUMER_GROUP = "databricks"
CATALOG = "cold_chain"          # Unity Catalog catalog
SCHEMA = "streaming"
CHECKPOINT_ROOT = "/Volumes/cold_chain/streaming/checkpoints"

# Connection string from secret scope (Key Vault backed). Format:
# Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...
connection_string = dbutils.secrets.get("cold-chain", "event-hub-connection-string")
kafka_options = {
    "kafka.bootstrap.servers": f"{EVENT_HUB_NAMESPACE}:9093",
    "subscribe": EVENT_HUB_NAME,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule '
        f'required username="$ConnectionString" password="{connection_string}";'
    ),
    "kafka.group.id": CONSUMER_GROUP,
    "startingOffsets": "latest",
    "failOnDataLoss": "false",
}

event_schema = StructType(
    [
        StructField("event_id", StringType()),
        StructField("device_id", StringType()),
        StructField("truck_id", StringType()),
        StructField("event_time", StringType()),
        StructField("temperature_c", DoubleType()),
        StructField("humidity_pct", DoubleType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("battery_pct", DoubleType()),
    ]
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver stream: parse, validate, watermark, deduplicate
# MAGIC
# MAGIC * `withWatermark("event_time", "5 minutes")` — events more than
# MAGIC   5 minutes late are dropped; state for old windows is cleaned up.
# MAGIC * `dropDuplicates(["event_id"])` — Event Hubs delivers at-least-once,
# MAGIC   so retries can repeat an event; dedup inside the watermark window
# MAGIC   makes the silver table effectively exactly-once for this key.

raw = (
    spark.readStream.format("kafka")
    .options(**kafka_options)
    .load()
)

parsed = (
    raw.select(
        F.from_json(F.col("value").cast("string"), event_schema).alias("e"),
        F.col("offset"),
        F.col("partition"),
    )
    .select("e.*", "offset", "partition")
    .withColumn("event_time", F.to_timestamp("event_time"))
    .withColumn(
        "is_breach",
        (F.col("temperature_c") < 2.0) | (F.col("temperature_c") > 8.0),
    )
)

silver = (
    parsed.where(
        F.col("event_id").isNotNull()
        & F.col("truck_id").isNotNull()
        & F.col("temperature_c").between(-30.0, 40.0)
        & F.col("humidity_pct").between(0.0, 100.0)
        & F.col("battery_pct").between(0.0, 100.0)
    )
    .withWatermark("event_time", "5 minutes")
    .dropDuplicates(["event_id"])
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## foreachBatch: silver Delta append + sustained-breach alerts
# MAGIC
# MAGIC Alert rule (same as local simulation and the ASA query): fire once
# MAGIC when 3 consecutive readings for a truck are out of range. Inside a
# MAGIC micro-batch we look at each truck's latest readings with `lag()`;
# MAGIC alerts are MERGEd into the alerts table on `alert_id`, so re-running
# MAGIC a batch after a failure cannot create duplicate alerts (idempotent).

SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_readings"
ALERTS_TABLE = f"{CATALOG}.{SCHEMA}.temperature_alerts"
GOLD_TABLE = f"{CATALOG}.{SCHEMA}.gold_window_aggregates"


def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # 1) Append clean readings to the Delta silver table.
    (
        batch_df.write.format("delta")
        .mode("append")
        .saveAsTable(SILVER_TABLE)
    )

    # 2) Sustained-breach detection over the truck's recent history:
    #    union this batch with the last 10 minutes already in silver so
    #    an episode that started in the previous batch is still detected.
    recent = spark.table(SILVER_TABLE).where(
        F.col("event_time") >= F.current_timestamp() - F.expr("INTERVAL 15 MINUTES")
    )
    history = recent.select(
        "event_id", "truck_id", "event_time", "temperature_c", "is_breach"
    ).dropDuplicates(["event_id"])

    by_truck = Window.partitionBy("truck_id").orderBy("event_time")
    flagged = (
        history.withColumn("prev1", F.lag("is_breach", 1).over(by_truck))
        .withColumn("prev2", F.lag("is_breach", 2).over(by_truck))
        .withColumn("prev3", F.lag("is_breach", 3).over(by_truck))
        .withColumn("episode_start", F.lag("event_time", 2).over(by_truck))
    )
    new_alerts = flagged.where(
        F.col("is_breach")
        & (F.col("prev1") == True)  # noqa: E712 - Spark column comparison
        & (F.col("prev2") == True)  # noqa: E712
        & ((F.col("prev3") == False) | F.col("prev3").isNull())  # noqa: E712
    ).select(
        F.concat(
            F.lit("BREACH-"),
            F.col("truck_id"),
            F.lit("-"),
            F.date_format("episode_start", "yyyyMMddHHmm"),
        ).alias("alert_id"),
        F.lit("temperature_breach").alias("alert_type"),
        "truck_id",
        "episode_start",
        F.col("event_time").alias("detected_at"),
        F.col("temperature_c").alias("latest_temperature_c"),
    )

    if not new_alerts.isEmpty():
        alerts_table = DeltaTable.forName(spark, ALERTS_TABLE)
        (
            alerts_table.alias("target")
            .merge(new_alerts.alias("source"), "target.alert_id = source.alert_id")
            .whenNotMatchedInsertAll()
            .execute()
        )


silver_query = (
    silver.writeStream.foreachBatch(process_batch)
    .option("checkpointLocation", f"{CHECKPOINT_ROOT}/silver")
    .trigger(processingTime="1 minute")
    .start()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold stream: 5-minute tumbling-window aggregates
# MAGIC
# MAGIC Reads the silver Delta table as a stream and maintains per-truck
# MAGIC window aggregates. `outputMode("append")` with a watermark means a
# MAGIC window row is written once, after the watermark passes its end —
# MAGIC late data inside the watermark still updates the window first.

gold = (
    spark.readStream.format("delta")
    .table(SILVER_TABLE)
    .withWatermark("event_time", "5 minutes")
    .groupBy(
        F.window("event_time", "5 minutes").alias("window"),
        "truck_id",
    )
    .agg(
        F.count("*").alias("reading_count"),
        F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
        F.min("temperature_c").alias("min_temperature_c"),
        F.max("temperature_c").alias("max_temperature_c"),
        F.sum(F.col("is_breach").cast("int")).alias("breach_reading_count"),
    )
    .select(
        "truck_id",
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "reading_count",
        "avg_temperature_c",
        "min_temperature_c",
        "max_temperature_c",
        "breach_reading_count",
        F.round(
            100.0 * (F.col("reading_count") - F.col("breach_reading_count"))
            / F.col("reading_count"),
            2,
        ).alias("compliance_pct"),
    )
)

gold_query = (
    gold.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINT_ROOT}/gold")
    .trigger(processingTime="1 minute")
    .toTable(GOLD_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Checkpoints store Kafka offsets + state, so after a restart the
# MAGIC streams resume exactly where they stopped — no lost or reprocessed
# MAGIC events. In production these queries run as a Databricks Job with
# MAGIC retries, not interactively.

silver_query.awaitTermination()
