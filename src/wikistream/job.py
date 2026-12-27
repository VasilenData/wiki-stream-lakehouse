"""Spark Structured Streaming job: Kafka -> bronze events, silver 1-minute aggregates, dead letters.

Design choices (see README):
* Event-time windows with a watermark, so late events are handled by a rule, not by luck.
* `dropDuplicatesWithinWatermark` on (wiki, event id), bounded by the watermark.
* Records that fail parsing go to a dead-letter folder instead of crashing or vanishing.
* Each file sink has its own checkpoint; the integration test covers checkpoint reuse.
* Bronze follows watermarking/deduplication. Late records are not archived there.
* Missing Kafka offsets fail the query unless --allow-data-loss is explicitly selected.
* raw_kafka archives key/value and Kafka offsets before parsing or watermarking.
* With --join-reverts, a second topic carries edits that MediaWiki later tagged mw-reverted.
  A stream-stream join matches each revert to the edit it undid, within --revert-window of
  the edit. Both sides are watermarked, so join state is bounded by the window, not by luck.
"""
from __future__ import annotations

import argparse
import os
import re

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType

from .schema import REVERTS_TOPIC, TOPIC

SCHEMA = StructType([
    StructField("id", LongType()), StructField("wiki", StringType()), StructField("type", StringType()),
    StructField("bot", BooleanType()), StructField("user", StringType()), StructField("title", StringType()),
    StructField("bytes_delta", LongType()), StructField("event_ts", LongType()),
    StructField("rev_id", LongType()),
])
REVERT_SCHEMA = StructType([
    StructField("wiki", StringType()), StructField("rev_id", LongType()), StructField("rev_ts", LongType()),
    StructField("tagged_ts", LongType()), StructField("title", StringType()),
])
WINDOW = re.compile(r"[1-9][0-9]{0,4} (second|minute|hour)s?")
KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def build_spark(master: str = "local[2]") -> SparkSession:
    return (SparkSession.builder.master(master).appName("wikistream")
            .config("spark.jars.packages", KAFKA_PKG)
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false").getOrCreate())


def run(a: argparse.Namespace) -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    def kafka(topics: str):
        return (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", a.bootstrap).option("subscribe", topics)
                .option("startingOffsets", a.starting_offsets)
                .option("failOnDataLoss", "false" if a.allow_data_loss else "true")
                .option("maxOffsetsPerTrigger", a.max_offsets).load())

    raw = kafka(a.topic)

    parsed = (raw.select(F.col("value").cast("string").alias("json"),
                        F.col("topic").alias("source_topic"), F.col("partition").alias("source_partition"),
                        F.col("offset").alias("source_offset"))
              .withColumn("e", F.from_json("json", SCHEMA)))
    ok = F.col("e").isNotNull() & F.col("e.id").isNotNull() & F.col("e.wiki").isNotNull() & F.col("e.event_ts").isNotNull()

    dead = parsed.filter(~ok).select("json", "source_topic", "source_partition", "source_offset",
                                   F.current_timestamp().alias("rejected_at"))
    events = (parsed.filter(ok).select("e.*")
              .withColumn("event_time", F.col("event_ts").cast("timestamp"))
              .withWatermark("event_time", a.watermark)
              .dropDuplicatesWithinWatermark(["wiki", "id"]))

    trig = {"availableNow": True} if a.once else {"processingTime": a.trigger}
    out = a.out

    def sink(df, name, partition=None, mode="append"):
        w = df.writeStream.format("parquet").outputMode(mode).option("path", f"{out}/{name}") \
              .option("checkpointLocation", f"{a.checkpoint}/{name}").queryName(name)
        if partition:
            w = w.partitionBy(partition)
        return w.trigger(**trig).start()

    archived = kafka(f"{a.topic},{a.reverts_topic}") if a.join_reverts else raw
    archive = sink(archived.select("topic", "partition", "offset", "timestamp", "key", "value"), "raw_kafka")
    bronze = sink(events.withColumn("dt", F.to_date("event_time")), "bronze_events", "dt")
    silver = sink(
        events.groupBy(F.window("event_time", "1 minute").alias("w"), "wiki")
        .agg(F.count("*").alias("edits"),
             F.sum(F.col("bot").cast("int")).alias("bot_edits"),
             F.sum(F.abs("bytes_delta")).alias("bytes_changed"),
             F.approx_count_distinct("user").alias("editors"))
        .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "wiki",
                "edits", "bot_edits", "bytes_changed", "editors"),
        "silver_wiki_minute")
    queries = [archive, bronze, silver]
    if a.join_reverts:
        rparsed = (kafka(a.reverts_topic)
                   .select(F.col("value").cast("string").alias("json"), F.col("topic").alias("source_topic"),
                           F.col("partition").alias("source_partition"), F.col("offset").alias("source_offset"))
                   .withColumn("r", F.from_json("json", REVERT_SCHEMA)))
        rok = (F.col("r").isNotNull() & F.col("r.wiki").isNotNull() & F.col("r.rev_id").isNotNull()
               & F.col("r.rev_ts").isNotNull() & F.col("r.tagged_ts").isNotNull())
        dead = dead.unionByName(rparsed.filter(~rok).select("json", "source_topic", "source_partition",
                                                            "source_offset",
                                                            F.current_timestamp().alias("rejected_at")))
        reverts = (rparsed.filter(rok).select("r.*")
                   .withColumn("tagged_time", F.col("tagged_ts").cast("timestamp"))
                   .withWatermark("tagged_time", a.watermark)
                   .dropDuplicatesWithinWatermark(["wiki", "rev_id"]))
        queries.append(sink(reverts.withColumn("dt", F.to_date("tagged_time")), "bronze_reverts", "dt"))
        edits = events.filter(F.col("rev_id").isNotNull()).select(
            F.col("wiki").alias("e_wiki"), F.col("rev_id").alias("e_rev_id"), F.col("id").alias("rc_id"),
            "type", "bot", "user", "title", "bytes_delta", "event_ts", "event_time")
        undone = reverts.select(F.col("wiki").alias("r_wiki"), F.col("rev_id").alias("r_rev_id"),
                                "rev_ts", "tagged_ts", "tagged_time")
        joined = edits.join(undone, F.expr(
            "e_wiki = r_wiki AND e_rev_id = r_rev_id AND tagged_time >= event_time "
            f"AND tagged_time <= event_time + INTERVAL {a.revert_window}"))
        queries.append(sink(joined.select(
            F.col("e_wiki").alias("wiki"), F.col("e_rev_id").alias("rev_id"), "rc_id", "type", "bot", "user",
            "title", "bytes_delta", "event_ts", "rev_ts", "tagged_ts",
            (F.col("tagged_ts") - F.col("event_ts")).alias("seconds_to_revert")), "reverted_edits"))
    dl = sink(dead, "dead_letters")
    for q in (*queries, dl):
        q.awaitTermination() if a.once else None
    if not a.once:
        spark.streams.awaitAnyTermination()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--reverts-topic", default=REVERTS_TOPIC)
    ap.add_argument("--join-reverts", action="store_true", help="also read reverts and join them to edits")
    ap.add_argument("--revert-window", default="30 minutes",
                    help="a revert counts only if tagged within this long after the edit")
    ap.add_argument("--out", default=os.getenv("LAKE_PATH", "lake"))
    ap.add_argument("--checkpoint", default=os.getenv("CHECKPOINT_PATH", "checkpoints"))
    ap.add_argument("--watermark", default="2 minutes", help="how late an event may arrive and still count")
    ap.add_argument("--trigger", default="15 seconds")
    ap.add_argument("--starting-offsets", default="earliest")
    ap.add_argument("--max-offsets", type=int, default=50000)
    ap.add_argument("--allow-data-loss", action="store_true", help="explicitly allow missing Kafka offsets")
    ap.add_argument("--once", action="store_true", help="process what is available, then stop (used in tests)")
    a = ap.parse_args()
    if not WINDOW.fullmatch(a.revert_window):
        ap.error("--revert-window must look like '30 minutes' (seconds, minutes or hours)")
    run(a)


if __name__ == "__main__":
    main()
