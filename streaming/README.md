# Part 2: pickup demand as events arrive

## What Part 1 already gives us

The main question stays the same: **How does yellow taxi activity vary over time and across New York City taxi zones?**

Part 1 downloaded January 2022–December 2024, standardised the monthly files,
removed trips with a drop-off before pickup, and joined the trips to the zone
lookup. The report records 119,136,044 input trips and 119,118,381 cleaned trips.
The largest cumulative zone total was JFK Airport; 18:00 was the busiest hour
and Thursday the busiest weekday. These are historical totals, not a forecast
for a particular day.

The useful files are:

| File or table | What it provides |
| --- | --- |
| `src/ingestion.py` | Standardised trips and the original Parquet zone lookup |
| `src/clean_data.py` | The cleaned historical trip table |
| `src/join_datasets.py` | Trips with readable zone names |
| `src/analyze_demand.py` | Separate totals by zone, hour and weekday |
| `results/main.tex` and `results/main.pdf` | Part 1 methods and results |

The three existing totals cannot tell us the usual number of pickups in,
for example, JFK on Wednesday from 17:00 to 17:15. We therefore build one
additional baseline from the cleaned Part 1 data.

## The new question

**As pickups arrive, which taxi zones have more or fewer pickups in each
15-minute window than their 2022–2024 average for the same weekday and time?**

This adds a running comparison: each window becomes a result once enough newer
events have arrived. Replaying a historical sample simulates that arrival
process; it is not a feed of taxis operating today.

`build_baseline.py` groups the cleaned Part 1 trips by zone, weekday and
quarter-hour. For each group:

```text
expected pickups = historical pickups / number of matching weekdays in 2022–2024
difference       = observed pickups - expected pickups
ratio            = observed pickups / expected pickups  (if expected > 0)
```

The denominator includes days with zero trips. Timestamps outside 2022–2024
are excluded even if they occur in a monthly source file for that period.
There are 663 such records in the cleaned Part 1 table, leaving 119,117,718
pickups for this baseline.
The script saves compact Parquet tables in `data/stream_reference/`: the new
baseline and a copy of the original Part 1 zone lookup. Both are used by the
streaming query, and the baseline is calculated only from Part 1 data.

The baseline is a descriptive average. It does not adjust for seasonality,
holidays or changes in taxi use between years. A difference is not evidence
of its cause, and recorded pickups do not measure unmet demand.

## Producer design

The producer sends one JSON message per trip, keyed by pickup zone. `event_time`
is the original pickup time, as required for a replay. Late events are held
back in the send order rather than given new pickup times. The source filename
and row number form a stable `event_id`. TLC publishes monthly files rather than
a live API, so the stream is a dataset replay.

## Source and sample

- Publisher: [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
- File: [January 2025 yellow taxi records](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet).
- Use terms: [NYC terms of use](https://www.nyc.gov/home/terms-of-use.page), linked as the licence by the [AWS Open Data registry](https://registry.opendata.aws/nyc-tlc-trip-records-pds/). No separate Creative Commons licence is claimed.
- Recorded sample: `data/sample/yellow_2025-01-08.jsonl.gz`, containing 30,001
  records from 8 January 2025, 17:00:00 through 20:29:59, New York time.
- `data/sample/manifest.json` records the source, selection interval, row count
  and SHA-256 checksums. The sample checksum is over **uncompressed JSONL**.

Every source column is retained in the sample; only the interval selection
happens before recording. `source_row` is added for traceability. The producer
sends the fields needed for pickup counting. This sample covers more than one
hour and does not overlap Part 1. It is an ordinary Wednesday, but one evening
cannot represent all of 2025.

The analysis uses 17:00–20:00. The extra half hour contains real trips that
advance the watermark beyond the analysis period. A stopped producer does
not itself advance Spark's event-time watermark.

Example Kafka payload:

```json
{
  "event_id": "yellow_tripdata_2025-01:2985459",
  "event_time": "2025-01-08T17:00:00-05:00",
  "dropoff_time": "2025-01-08T17:29:00-05:00",
  "PULocationID": 236,
  "replay_time": "2025-01-08T17:00:00-05:00",
  "produced_at": "2026-12-07T15:00:00+00:00"
}
```

The last timestamp above is illustrative. The producer fills it at send time.
`event_time` is the source pickup time. `replay_time` is the scheduled arrival
on the historical replay clock, including any injected delay. `produced_at`
is the actual send time. Kafka supplies its own timestamp as well.
The broker uses `LogAppendTime`, so the Kafka timestamp measures broker
arrival rather than a second producer timestamp.

## Pipeline and choices

```mermaid
flowchart LR
    A[Recorded 2025 trips] --> B[Python replay producer]
    B --> C[Kafka topic]
    C --> D[Spark: parse and classify]
    P[Part 1 zone lookup Parquet] --> D
    D --> E[Audit Parquet: all messages and reasons]
    D --> F[Valid events: watermark and deduplication]
    F --> G[15-minute pickup counts]
    H[Baseline from Part 1 cleaned trips] --> I[Compare observed and expected]
    G --> I
    I --> J[Final results in Parquet]
```

`stream_demand.py` starts two checkpointed queries. The audit query stores
every message, including rejected payloads, with one first-failure reason.
The demand query keeps valid events and calculates final window counts.

Cleaning follows this order: malformed JSON, missing mandatory fields,
invalid types/timestamps, pickups outside the recorded interval, drop-off
before pickup, and unknown pickup zone. The fields are explicitly parsed and
cast. Passenger count, distance and fares do not affect pickup counting, so
their unusual values are not grounds for dropping a trip, consistent with
Part 1. The raw payload is retained for checking each rejection.

The recorded sample contains one actual negative-duration trip: source row
`2986449` has pickup `18:01:41` and drop-off `18:01:36`. It is removed in every
run. The test runs add another invalid-duration message, so their total in
that category is two. This separates findings in the source from injected
test cases.

Duplicates use `(event_id, event_time)`. Including the watermarked timestamp
lets Spark remove old keys instead of retaining every ID forever. This
detects repeated deliveries of the same source row, not all possible
duplicate observations in the original TLC dataset.

- **Window:** 15-minute tumbling windows. They give a short time interval
  without counting a pickup in several overlapping windows.
- **Watermark:** initially 10 event-time minutes. We compare deliberate
  delays of 2 and 20 minutes. The exact rejection depends on the watermark
  reached by previous micro-batches, not simply on the configured send delay.
- **Trigger:** every 5 real seconds for the running query. `--available-now`
  processes the current Kafka backlog in micro-batches and then stops.
- **Batch cap:** 1,000 Kafka messages. This also keeps a fast replay from
  putting every event in one batch, which would hide the late-data test.
- **Output:** append mode to Parquet. Only final window counts are written.
  The sink's metadata log and the checkpoint must be kept together.
- **Time zone:** `America/New_York` for both the historical groups and the
  streaming windows. The sample is in January, so its offset is UTC−05:00.

An event from 2025 arriving at Kafka today has an age of nearly two years;
that is not a network delay. The audit records this age separately, along
with `replay_time - event_time` and `kafka_time - produced_at`. We do not know
the original TLC reporting latency. The watermark experiment tests simulated
out-of-order arrivals, not measured taxi-device latency.

Spark emits no group for a zone/window with zero accepted trips.
`summarize_run.py` fills those groups with zero only for the report interval
after checking that its windows are final. It then exports every zone/window,
so quiet zones are included in the comparison.

## Run it from the repository root

The commands work in PowerShell. Docker Desktop must be running with Linux
containers and enough free disk space for the image and Spark's temporary
files. Spark 3.5.8, Java 17 and the matching Kafka connector are in the Part 2
image. The first build needs internet access; the recorded sample can then
be replayed without downloading the TLC source again.

```powershell
docker compose build taxi
docker compose up -d kafka
docker compose ps
```

Wait for Kafka to show `healthy`. If `data/stream_reference/` is missing,
generate it from the Part 1 processed tables:

```powershell
docker compose run --rm taxi python streaming/build_baseline.py
```

If the processed Part 1 tables are also missing, first run ingestion and
cleaning using the root README. To regenerate the sample from the official
source (optional):

```powershell
docker compose run --rm taxi python streaming/prepare_sample.py
docker compose run --rm taxi python streaming/producer.py --dry-run --speed 0 --limit 3
```

Create a new topic with one partition. This preserves the producer's release
order for the experiment; the pipeline is not intended as a scaling benchmark.

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic taxi-normal --partitions 1 --replication-factor 1 --config message.timestamp.type=LogAppendTime
```

Terminal 1:

```powershell
docker compose run --rm taxi python streaming/stream_demand.py --topic taxi-normal --run normal --run-seconds 120
```

Wait for `Queries started`, then in terminal 2:

```powershell
docker compose run --rm taxi python streaming/producer.py --topic taxi-normal --speed 60 --summary results/streaming/normal/producer.json
```

`--speed 60` means one event-time hour per real minute, preserving the gaps
between pickups. This sample takes about 3½ minutes and averages roughly
143 messages/second; the actual rate varies with the source timestamps.
The producer replays once and exits. The query stops after about two minutes
while the producer continues; this deliberately exercises checkpoint recovery.
Let the producer finish, then resume the same query to finish the backlog and
make the summary:

```powershell
docker compose run --rm taxi python streaming/stream_demand.py --topic taxi-normal --run normal --available-now
docker compose run --rm taxi python streaming/summarize_run.py --run normal --expect-no-loss
```

`data/streaming/normal/` holds the audit, demand output, progress logs,
session durations and checkpoints. `results/streaming/normal/` holds the
summary, comparison CSV and exported progress evidence. The summary refuses
to label the full report period final if the watermark has not reached it.

## Experiments needed for the report

Use a **new topic and run name for every independent experiment**. Reusing an
old topic also reuses its messages. Reusing a checkpoint resumes its offsets
and state. Do not mix a fresh sink with an old checkpoint, or rebuild the
reference tables halfway through a query.

### Cleaning, duplicates and two-minute delays

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic taxi-within --partitions 1 --replication-factor 1 --config message.timestamp.type=LogAppendTime
docker compose run --rm taxi python streaming/producer.py --topic taxi-within --speed 0 --late-every 100 --late-minutes 2 --duplicate-every 200 --inject-errors --summary results/streaming/within/producer.json
docker compose run --rm taxi python streaming/stream_demand.py --topic taxi-within --run within --available-now
docker compose run --rm taxi python streaming/summarize_run.py --run within --expect-no-loss
```

Speed zero sends without waiting; document this as an accelerated backlog
experiment, not the normal 60× paced run. It still goes through Kafka and
Spark Structured Streaming. Every 100th source row is held back, every 200th
sent source event is delivered twice, and six labelled invalid messages are
added. The invalid messages are test inputs, separate from the recorded data.

### Twenty-minute delays

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic taxi-late --partitions 1 --replication-factor 1 --config message.timestamp.type=LogAppendTime
docker compose run --rm taxi python streaming/producer.py --topic taxi-late --speed 0 --late-every 100 --late-minutes 20 --duplicate-every 200 --inject-errors --summary results/streaming/late/producer.json
docker compose run --rm taxi python streaming/stream_demand.py --topic taxi-late --run late --available-now
docker compose run --rm taxi python streaming/summarize_run.py --run late
```

Compare the same windows across runs. In `summary.json`, distinguish raw
messages, cleaning rejections, duplicates, and watermark drops. Do not count
these as disjoint categories unless their stage order supports that: a late
duplicate may be rejected by the watermark before duplicate detection.
Progress metrics are reported per state operator for this reason.

### Checkpoint restart

The normal commands above run the query with `--run-seconds 120` while the 60× producer continues.
Once the query stops, let the producer finish and restart the exact same
query with `--available-now`. It should consume the remaining offsets and
restore open windows. Compare the final normal counts with the batch counts
of valid source events in the same report interval. Restart once more with
no new messages: the final result counts should stay unchanged.

To check the restart once the normal query has caught up, run it again with no
new messages and compare the summary:

```powershell
docker compose run --rm taxi python streaming/stream_demand.py --topic taxi-normal --run normal --available-now
docker compose run --rm taxi python streaming/summarize_run.py --run normal --expect-no-loss
```

`results/streaming/normal/comparison.csv` should not change.

The topic, output directories, reference tables and query settings stay the
same across this restart. Deleting the checkpoint would start a new query;
that would not test recovery.

To plot the normal result:

```powershell
docker compose run --rm taxi python streaming/plot_results.py
```
