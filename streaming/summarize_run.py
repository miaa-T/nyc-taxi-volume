"""Read committed Spark output and export the numbers used in the report."""
import argparse
import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", default="normal")
    parser.add_argument("--start", default="2025-01-08T17:00:00")
    parser.add_argument("--end", default="2025-01-08T20:00:00")
    parser.add_argument("--expect-no-loss", action="store_true", help="Assert that streaming counts equal batch counts from all valid source events")
    args = parser.parse_args()
    run = ROOT / "data/streaming" / args.run
    output = ROOT / "results/streaming" / args.run
    output.mkdir(parents=True, exist_ok=True)
    progress = [json.loads(p.read_text()) for p in (run / "progress").glob("demand-*.json")]
    watermark = max(p["eventTime"]["watermark"] for p in progress if "watermark" in p.get("eventTime", {}))
    report_end = datetime.fromisoformat(args.end).replace(tzinfo=ZoneInfo("America/New_York"))
    if datetime.fromisoformat(watermark.replace("Z", "+00:00")) < report_end:
        raise ValueError(f"Windows through {args.end} are not final: watermark={watermark}. Replay more data or choose an earlier --end.")
    spark = (SparkSession.builder.appName("Summarize taxi stream").master("local[2]")
             .config("spark.sql.session.timeZone", "America/New_York").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    audit = spark.read.parquet(str(run / "audit"))
    demand = spark.read.parquet(str(run / "demand"))
    quality = {row.quality: row['count'] for row in audit.groupBy("quality").count().collect()}
    arrival_bounds = audit.agg(
        F.min(F.col("kafka_time").cast("double")).alias("first_broker_arrival_epoch"),
        F.max(F.col("kafka_time").cast("double")).alias("last_broker_arrival_epoch"),
    ).first().asDict()
    valid = audit.filter("quality = 'valid'")
    delays = valid.selectExpr(
        "percentile_approx(replay_delay_seconds, array(0.5D, 0.95D, 0.99D, 1D), 10000) AS replay_delay_percentiles",
        "percentile_approx(transport_seconds, array(0.5D, 0.95D, 0.99D, 1D), 10000) AS transport_percentiles",
        "min(source_age_seconds) AS minimum_source_age_seconds",
    ).first().asDict()
    state = defaultdict(lambda: {"duplicates_dropped": 0, "rows_dropped_by_watermark": 0, "peak_state_rows": 0})
    for batch in progress:
        for operator in batch.get("stateOperators", []):
            stats = state[operator["operatorName"]]
            stats["duplicates_dropped"] += operator.get("customMetrics", {}).get("numDroppedDuplicateRows", 0)
            stats["rows_dropped_by_watermark"] += operator.get("numRowsDroppedByWatermark", 0)
            stats["peak_state_rows"] = max(stats["peak_state_rows"], operator.get("numRowsTotal", 0))
    zones = spark.read.parquet(str(ROOT / "data/stream_reference/taxi_zone_lookup")).selectExpr("LocationID AS PULocationID", "Zone", "Borough")
    baseline = spark.read.parquet(str(ROOT / "data/stream_reference/pickup_baseline_15min"))
    bounds = spark.createDataFrame([(args.start, args.end)], ["start", "end"])
    windows = (bounds.select(F.explode(F.sequence(F.to_timestamp("start"),
                       F.to_timestamp("end") - F.expr("interval 15 minutes"), F.expr("interval 15 minutes"))).alias("window_start"))
               .withColumn("weekday", F.dayofweek("window_start"))
               .withColumn("quarter", F.hour("window_start") * 4 + F.floor(F.minute("window_start") / 15)))
    observed = demand.select("PULocationID", F.col("window.start").alias("window_start"), "observed_pickups")
    batch_counts = (valid.dropDuplicates(["event_id", "event_time"])
                    .groupBy(F.window("event_time", "15 minutes"), "PULocationID").count()
                    .select("PULocationID", F.col("window.start").alias("window_start"), F.col("count").alias("batch_pickups")))
    if observed.groupBy("PULocationID", "window_start").count().filter("count > 1").limit(1).count():
        raise AssertionError("Duplicate window outputs: check sink/checkpoint pairing")
    comparison = (windows.crossJoin(zones).join(baseline, ["PULocationID", "weekday", "quarter"])
                  .join(observed, ["PULocationID", "window_start"], "left")
                  .join(batch_counts, ["PULocationID", "window_start"], "left").fillna(0, ["observed_pickups", "batch_pickups"])
                  .withColumn("difference", F.col("observed_pickups") - F.col("expected_pickups"))
                  .withColumn("ratio", F.when(F.col("expected_pickups") > 0,
                                              F.col("observed_pickups") / F.col("expected_pickups"))))
    pdf = comparison.orderBy("window_start", "PULocationID").toPandas()
    if args.expect_no_loss and not (pdf.observed_pickups == pdf.batch_pickups).all():
        raise AssertionError("Streaming counts differ from the batch reference in at least one zone/window")
    pdf.to_csv(output / "comparison.csv", index=False)
    top = pdf[pdf.expected_pickups >= 5].copy()
    top = top.loc[top.difference.abs().nlargest(10).index]
    sessions = [json.loads(p.read_text()) for p in sorted((run / "sessions").glob("*.json"))]
    summary = {
        "run": args.run, "config": json.loads((run / "config.json").read_text()),
        "report_start": args.start, "report_end_exclusive": args.end, "watermark": watermark,
        "quality_counts": quality, "raw_messages": sum(quality.values()),
        **arrival_bounds,
        "valid_distinct_events_before_watermark": valid.select("event_id", "event_time").distinct().count(),
        "delay_percentile_order": [0.5, 0.95, 0.99, 1], **delays,
        "state_operators": dict(state), "sessions": sessions,
        "committed_demand_rows_all_final_windows": demand.count(),
        "reported_zone_windows": len(pdf), "observed_pickups": int(pdf.observed_pickups.sum()),
        "batch_reference_pickups": int(pdf.batch_pickups.sum()),
        "missing_from_stream_in_report_period": int((pdf.batch_pickups - pdf.observed_pickups).sum()),
        "expected_pickups": float(pdf.expected_pickups.sum()),
        "largest_absolute_differences": json.loads(top.to_json(orient="records", date_format="iso")),
    }
    (output / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    (output / "demand_progress.json").write_text(json.dumps(sorted(progress, key=lambda p: p["batchId"]), indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "largest_absolute_differences"}, indent=2))
    print(top[["window_start", "Zone", "observed_pickups", "expected_pickups", "difference"]].to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
