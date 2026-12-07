"""Kafka -> quality audit and final 15-minute pickup counts -> Parquet."""
import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

ROOT = Path(__file__).resolve().parents[1]
FIELDS = ["event_id", "event_time", "dropoff_time", "PULocationID", "replay_time", "produced_at"]
SCHEMA = T.StructType([T.StructField(name, T.StringType()) for name in FIELDS + ["_corrupt_record"]])


def classify(raw, zones, start, end):
    parsed = raw.select(
        F.col("value").cast("string").alias("raw_value"), "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_time"),
        F.from_json(F.col("value").cast("string"), SCHEMA,
                    {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}).alias("message"),
    ).select("raw_value", "topic", "partition", "offset", "kafka_time", "message.*")
    missing = F.lit(False)
    for field in FIELDS:
        missing = missing | F.col(field).isNull() | (F.trim(F.col(field)) == "")
    parsed = parsed.withColumn("missing_field", missing)
    parsed = parsed.withColumn("PULocationID", F.expr("try_cast(PULocationID AS INT)"))
    for field in ["event_time", "dropoff_time", "replay_time", "produced_at"]:
        parsed = parsed.withColumn(field, F.expr(f"try_cast({field} AS TIMESTAMP)"))
    parsed = parsed.join(F.broadcast(zones), "PULocationID", "left")
    bad_type = F.col("PULocationID").isNull()
    for field in ["event_time", "dropoff_time", "replay_time", "produced_at"]:
        bad_type = bad_type | F.col(field).isNull()
    reason = (F.when(F.col("_corrupt_record").isNotNull(), "malformed_json")
              .when(F.col("missing_field"), "missing_field")
              .when(bad_type, "invalid_type")
              .when((F.col("event_time") < F.lit(start).cast("timestamp")) |
                    (F.col("event_time") >= F.lit(end).cast("timestamp")), "outside_sample_period")
              .when(F.col("dropoff_time") < F.col("event_time"), "negative_duration")
              .when(F.col("Zone").isNull(), "unknown_zone")
              .otherwise("valid"))
    return (parsed.withColumn("quality", reason)
            .withColumn("replay_delay_seconds", F.col("replay_time").cast("double") - F.col("event_time").cast("double"))
            .withColumn("transport_seconds", F.col("kafka_time").cast("double") - F.col("produced_at").cast("double"))
            .withColumn("source_age_seconds", F.col("kafka_time").cast("double") - F.col("event_time").cast("double")))


class ProgressLog(StreamingQueryListener):
    def __init__(self, directory):
        super().__init__()
        self.directory = directory
        directory.mkdir(parents=True, exist_ok=True)

    def onQueryStarted(self, event):
        pass

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass

    def onQueryProgress(self, event):
        progress = json.loads(event.progress.json)
        path = self.directory / f"{progress['name']}-{progress['batchId']:06d}.json"
        if progress["numInputRows"] == 0 and path.exists():
            return
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(progress, indent=2), encoding="utf-8")
        temporary.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9094"))
    parser.add_argument("--topic", default="taxi-normal")
    parser.add_argument("--run", default="normal", help="Separate output/checkpoint directory for each experiment")
    parser.add_argument("--watermark", default="10 minutes")
    parser.add_argument("--trigger-seconds", type=int, default=5)
    parser.add_argument("--max-offsets", type=int, default=1000)
    parser.add_argument("--available-now", action="store_true", help="Process the Kafka backlog, then stop")
    parser.add_argument("--run-seconds", type=int, default=0, help="Stop after this duration; 0 waits for Ctrl-C")
    args = parser.parse_args()
    if not args.run.replace("-", "").replace("_", "").isalnum():
        parser.error("Use only letters, numbers, hyphens and underscores in --run")
    if min(args.trigger_seconds, args.max_offsets) <= 0 or args.run_seconds < 0:
        parser.error("Trigger and max-offsets must be positive; duration must be non-negative")
    run = ROOT / "data/streaming" / args.run
    run.mkdir(parents=True, exist_ok=True)
    manifest = json.loads((ROOT / "data/sample/manifest.json").read_text())
    config = {"topic": args.topic, "watermark": args.watermark, "max_offsets": args.max_offsets,
              "sample_sha256": manifest["sample_sha256"], "window": "15 minutes", "schema_version": 1}
    config_path = run / "config.json"
    if config_path.exists() and json.loads(config_path.read_text()) != config:
        raise ValueError("Changed query configuration: use a new --run and topic for a separate experiment")
    config_path.write_text(json.dumps(config, indent=2), encoding="utf-8")
    spark = (SparkSession.builder.appName(f"Taxi stream {args.run}").master("local[2]")
             .config("spark.sql.session.timeZone", "America/New_York")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.streaming.noDataMicroBatches.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLog(run / "progress"))
    zones = (spark.read.parquet(str(ROOT / "data/stream_reference/taxi_zone_lookup"))
             .selectExpr("LocationID AS PULocationID", "Zone", "Borough"))
    baseline = spark.read.parquet(str(ROOT / "data/stream_reference/pickup_baseline_15min"))
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic).option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", args.max_offsets).option("failOnDataLoss", "true").load())
    audited = classify(raw, zones, manifest["selection_start_inclusive"], manifest["selection_end_exclusive"])
    clean = (audited.filter("quality = 'valid'").select("event_id", "event_time", "PULocationID")
             .withWatermark("event_time", args.watermark)
             .dropDuplicates(["event_id", "event_time"]))
    counts = (clean.groupBy(F.window("event_time", "15 minutes"), "PULocationID").count()
              .withColumnRenamed("count", "observed_pickups")
              .withColumn("weekday", F.dayofweek("window.start"))
              .withColumn("quarter", F.hour("window.start") * 4 + F.floor(F.minute("window.start") / 15)))
    result = (counts.join(F.broadcast(baseline), ["PULocationID", "weekday", "quarter"], "left")
              .join(F.broadcast(zones), "PULocationID", "left")
              .withColumn("difference", F.col("observed_pickups") - F.col("expected_pickups"))
              .withColumn("ratio", F.when(F.col("expected_pickups") > 0,
                                          F.col("observed_pickups") / F.col("expected_pickups")))
              .select("window", "PULocationID", "Zone", "Borough", "observed_pickups",
                      "expected_pickups", "difference", "ratio"))
    queries = []
    started_at = datetime.now(timezone.utc)
    started_clock = time.monotonic()
    try:
        for name, frame in [("audit", audited), ("demand", result)]:
            writer = (frame.writeStream.queryName(name).format("parquet").outputMode("append")
                      .option("path", str(run / name))
                      .option("checkpointLocation", str(run / "checkpoints" / name)))
            writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime=f"{args.trigger_seconds} seconds")
            queries.append(writer.start())
        print(f"Queries started. Output and checkpoints: {run}", flush=True)
        if args.available_now:
            for query in queries:
                query.awaitTermination()
        elif args.run_seconds:
            spark.streams.awaitAnyTermination(args.run_seconds)
        else:
            spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            query.stop()
        sessions = run / "sessions"
        sessions.mkdir(exist_ok=True)
        (sessions / f"{started_at.strftime('%Y%m%dT%H%M%S%f')}.json").write_text(json.dumps({
            "started_at": started_at.isoformat(), "ended_at": datetime.now(timezone.utc).isoformat(),
            "duration_seconds": round(time.monotonic() - started_clock, 3),
            "trigger": "availableNow" if args.available_now else f"{args.trigger_seconds} seconds",
        }, indent=2), encoding="utf-8")
        spark.stop()


if __name__ == "__main__":
    main()
