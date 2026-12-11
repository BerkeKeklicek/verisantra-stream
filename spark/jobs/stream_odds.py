"""VeriSantra streaming job: Kafka -> Spark Structured Streaming -> Parquet lake + PostgreSQL.

Four streaming queries run in one Spark application:

  events     events.raw   -> Postgres `events` (upsert)            + lake/bronze/events
  bronze     odds.raw     -> lake/bronze/odds        (raw, partitioned by day)
  movements  odds.raw     -> stateful change detection per outcome (applyInPandasWithState)
                          -> lake/silver/odds_changes, Postgres odds_latest / odds_movements / alerts,
                             Kafka odds.changes + odds.alerts
  activity   odds.changes -> 15 min event-time windows with watermark
                          -> Postgres market_activity + lake/gold/market_activity

`movements` writes to Kafka and `activity` reads it back: two stages connected by a
topic, so each stage can be restarted, scaled or replaced on its own.
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Iterator, Tuple

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

sys.path.insert(0, os.path.dirname(__file__))
import pg  # noqa: E402
from movement import OUTPUT_COLUMNS, process_group  # noqa: E402

log = logging.getLogger("stream_odds")

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
LAKE = os.getenv("LAKE_DIR", "data/lake")
CKPT = os.getenv("CHECKPOINT_DIR", "data/checkpoints")
# alert thresholds in implied-probability points (see movement.py)
STEP_PP = float(os.getenv("ALERT_STEP_PP", "5"))
DRIFT_PP = float(os.getenv("ALERT_DRIFT_PP", "8"))
STATE_TTL_MS = 3 * 24 * 3600 * 1000   # forget an outcome 3 days (event time) after its last update
TRIGGER = os.getenv("TRIGGER_INTERVAL", "10 seconds")

ODDS_SCHEMA = StructType([
    StructField("snapshot_ts", StringType()),
    StructField("event_id", LongType()),
    StructField("market_id", LongType()),
    StructField("mtid", IntegerType()),
    StructField("sov", DoubleType()),
    StructField("outcome_no", IntegerType()),
    StructField("odds", DoubleType()),
])
EVENT_SCHEMA = StructType([
    StructField("snapshot_ts", StringType()),
    StructField("event_id", LongType()),
    StructField("kickoff", StringType()),
    StructField("league_id", IntegerType()),
    StructField("league_name", StringType()),
    StructField("country", StringType()),
    StructField("home", StringType()),
    StructField("away", StringType()),
])
CHANGE_SCHEMA = StructType([
    StructField("snapshot_ts", TimestampType()),
    StructField("event_id", LongType()),
    StructField("market_id", LongType()),
    StructField("mtid", IntegerType()),
    StructField("sov", DoubleType()),
    StructField("outcome_no", IntegerType()),
    StructField("prev_odds", DoubleType()),
    StructField("odds", DoubleType()),
    StructField("open_odds", DoubleType()),
    StructField("pct_change", DoubleType()),
    StructField("pct_from_open", DoubleType()),
    StructField("pp_change", DoubleType()),
    StructField("pp_from_open", DoubleType()),
    StructField("n_changes", IntegerType()),
    StructField("alert_kind", StringType()),
])
STATE_SCHEMA = StructType([
    StructField("open_odds", DoubleType()),
    StructField("last_odds", DoubleType()),
    StructField("last_ts_ms", LongType()),
    StructField("n_changes", IntegerType()),
    StructField("drift_alerted", BooleanType()),
])


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("verisantra-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )


def read_topic(spark: SparkSession, topic: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 100_000)
        .option("failOnDataLoss", "false")
        .load()
    )


def parse(raw: DataFrame, schema: StructType) -> DataFrame:
    return raw.select(F.from_json(F.col("value").cast("string"), schema).alias("r")).select("r.*")


def to_kafka(df: DataFrame, topic: str) -> None:
    (df.select(
        F.concat_ws(":", *(F.col(c).cast("string") for c in ("event_id", "market_id", "outcome_no"))).alias("key"),
        F.to_json(F.struct(*df.columns)).alias("value"))
     .write.format("kafka")
     .option("kafka.bootstrap.servers", KAFKA)
     .option("topic", topic)
     .save())


# --------------------------------------------------------------------------- events
def events_query(spark: SparkSession):
    events = (parse(read_topic(spark, "events.raw"), EVENT_SCHEMA)
              .withColumn("snapshot_ts", F.to_timestamp("snapshot_ts"))
              .withColumn("kickoff", F.to_timestamp("kickoff")))

    def sink(batch: DataFrame, batch_id: int) -> None:
        batch.persist()
        (batch.withColumn("dt", F.to_date("snapshot_ts"))
         .write.mode("append").partitionBy("dt").parquet(f"{LAKE}/bronze/events"))
        pdf = batch.toPandas()
        if not pdf.empty:
            pdf = pdf.sort_values("snapshot_ts").drop_duplicates("event_id", keep="last")
            pg.upsert_events(pdf)
        batch.unpersist()

    return (events.writeStream.queryName("events").foreachBatch(sink)
            .option("checkpointLocation", f"{CKPT}/events").trigger(processingTime=TRIGGER).start())


# --------------------------------------------------------------------------- bronze
def bronze_query(odds: DataFrame):
    return (odds.withColumn("dt", F.to_date("snapshot_ts"))
            .writeStream.queryName("bronze").format("parquet")
            .option("path", f"{LAKE}/bronze/odds")
            .option("checkpointLocation", f"{CKPT}/bronze")
            .partitionBy("dt").trigger(processingTime="30 seconds").start())


# --------------------------------------------------------------------------- movements
def detect(key: Tuple, batches: Iterator[pd.DataFrame], state: GroupState) -> Iterator[pd.DataFrame]:
    """applyInPandasWithState callback: all new rows of one outcome in this micro-batch."""
    if state.hasTimedOut:
        state.remove()
        return
    prev = tuple(state.get) if state.exists else None
    rows = pd.concat(list(batches), ignore_index=True)
    out, new_state = process_group(rows, prev, STEP_PP, DRIFT_PP)
    if new_state is not None:
        state.update(new_state)
        state.setTimeoutTimestamp(new_state[2] + STATE_TTL_MS)
    if not out.empty:
        yield out[OUTPUT_COLUMNS]


def movements_query(odds: DataFrame):
    changes = (odds.withWatermark("snapshot_ts", "1 hour")
               .groupBy("event_id", "market_id", "outcome_no")
               .applyInPandasWithState(detect, CHANGE_SCHEMA, STATE_SCHEMA, "append",
                                       GroupStateTimeout.EventTimeTimeout))

    def sink(batch: DataFrame, batch_id: int) -> None:
        batch.persist()
        (batch.withColumn("dt", F.to_date("snapshot_ts"))
         .write.mode("append").partitionBy("dt", "mtid").parquet(f"{LAKE}/silver/odds_changes"))
        moved = batch.where(F.col("prev_odds").isNotNull())
        alerts = batch.where(F.col("alert_kind").isNotNull())
        to_kafka(moved, "odds.changes")
        to_kafka(alerts, "odds.alerts")
        pdf = batch.toPandas()
        if not pdf.empty:
            pg.write_changes(pdf)
        log.info("movements batch %d: %d rows, %d alerts", batch_id, len(pdf),
                 int(pdf["alert_kind"].notna().sum()) if not pdf.empty else 0)
        batch.unpersist()

    return (changes.writeStream.queryName("movements").foreachBatch(sink)
            .option("checkpointLocation", f"{CKPT}/movements").trigger(processingTime=TRIGGER).start())


# --------------------------------------------------------------------------- activity
def activity_query(spark: SparkSession):
    changes = (parse(read_topic(spark, "odds.changes"), CHANGE_SCHEMA))
    windows = (changes.withWatermark("snapshot_ts", "30 minutes")
               .groupBy(F.window("snapshot_ts", "15 minutes"), "mtid")
               .agg(F.count("*").alias("n_changes"),
                    F.approx_count_distinct("event_id").alias("n_events"),
                    F.avg(F.abs("pct_change")).alias("avg_abs_change"),
                    F.sum(F.when(F.col("pct_change") < 0, 1).otherwise(0)).alias("n_shortening"),
                    F.sum(F.when(F.col("pct_change") > 0, 1).otherwise(0)).alias("n_drifting"))
               .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                       "mtid", "n_changes", "n_events", "avg_abs_change", "n_shortening", "n_drifting"))

    def sink(batch: DataFrame, batch_id: int) -> None:
        batch.persist()
        (batch.withColumn("dt", F.to_date("window_start"))
         .write.mode("append").partitionBy("dt").parquet(f"{LAKE}/gold/market_activity"))
        pdf = batch.toPandas()
        if not pdf.empty:
            pg.upsert_activity(pdf)
        batch.unpersist()

    return (windows.writeStream.queryName("activity").outputMode("append").foreachBatch(sink)
            .option("checkpointLocation", f"{CKPT}/activity").trigger(processingTime=TRIGGER).start())


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    pg.wait_for_db()

    odds = (parse(read_topic(spark, "odds.raw"), ODDS_SCHEMA)
            .withColumn("snapshot_ts", F.to_timestamp("snapshot_ts")))
    events_query(spark)
    bronze_query(odds)
    movements_query(odds)
    activity_query(spark)
    log.info("all queries started; Spark UI on :4040")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
