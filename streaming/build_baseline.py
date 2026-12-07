"""Average pickups for each zone, weekday and quarter-hour in Part 1."""
from pathlib import Path
import json

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]


def main():
    spark = (SparkSession.builder.appName("Taxi historical baseline").master("local[2]")
             .config("spark.sql.session.timeZone", "America/New_York")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    trips = spark.read.parquet(str(ROOT / "data/processed/yellow_trips_cleaned"))
    trips = trips.filter("tpep_pickup_datetime >= '2022-01-01' AND tpep_pickup_datetime < '2025-01-01'")
    counts = (trips.withColumn("weekday", F.dayofweek("tpep_pickup_datetime"))
              .withColumn("quarter", F.hour("tpep_pickup_datetime") * 4 + F.floor(F.minute("tpep_pickup_datetime") / 15))
              .groupBy("PULocationID", "weekday", "quarter").count().cache())
    days = spark.sql("""
        SELECT dayofweek(day) AS weekday, count(*) AS historical_days
        FROM (SELECT explode(sequence(to_date('2022-01-01'), to_date('2024-12-31'), interval 1 day)) AS day)
        GROUP BY dayofweek(day)
    """)
    zones = spark.read.parquet(str(ROOT / "data/processed/taxi_zone_lookup"))
    grid = (zones.selectExpr("LocationID AS PULocationID").crossJoin(days)
            .crossJoin(spark.range(96).selectExpr("id AS quarter")))
    baseline = (grid.join(counts, ["PULocationID", "weekday", "quarter"], "left")
                .fillna(0, ["count"])
                .withColumn("expected_pickups", F.col("count") / F.col("historical_days"))
                .withColumnRenamed("count", "historical_pickups"))
    output = ROOT / "data/stream_reference"
    baseline.coalesce(1).write.mode("overwrite").parquet(str(output / "pickup_baseline_15min"))
    zones.coalesce(1).write.mode("overwrite").parquet(str(output / "taxi_zone_lookup"))
    in_period = baseline.agg(F.sum("historical_pickups")).first()[0]
    (output / "manifest.json").write_text(json.dumps({
        "source_table": "data/processed/yellow_trips_cleaned",
        "zone_source_table": "data/processed/taxi_zone_lookup",
        "start_inclusive": "2022-01-01", "end_exclusive": "2025-01-01",
        "in_period_trips": in_period, "zone_count": zones.count(),
        "baseline_rows": baseline.count(),
        "grouping": ["PULocationID", "weekday (Sunday=1)", "quarter (0-95)"],
        "denominator": "All calendar days with the matching weekday in 2022-2024",
    }, indent=2), encoding="utf-8")
    print(f"Trips inside the baseline period: {in_period:,}")
    print(f"Saved baseline and Part 1 zone table to {output}")
    spark.stop()


if __name__ == "__main__":
    main()
