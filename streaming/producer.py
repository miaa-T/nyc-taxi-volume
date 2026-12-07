"""Replay recorded taxi pickups into Kafka."""
import argparse
import gzip
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
NY = ZoneInfo("America/New_York")


def make_events(sample, late_every=0, late_minutes=20):
    events = []
    opener = gzip.open if Path(sample).suffix == ".gz" else open
    with opener(sample, "rt", encoding="utf-8") as source:
        for index, line in enumerate(source, 1):
            row = json.loads(line)
            pickup = datetime.fromisoformat(row["tpep_pickup_datetime"]).replace(tzinfo=NY)
            dropoff = datetime.fromisoformat(row["tpep_dropoff_datetime"]).replace(tzinfo=NY)
            delay = late_minutes if late_every and index % late_every == 0 else 0
            release = pickup + timedelta(minutes=delay)
            events.append({
                "event_id": f"yellow_tripdata_2025-01:{row['source_row']}",
                "event_time": pickup.isoformat(),
                "dropoff_time": dropoff.isoformat(),
                "PULocationID": row["PULocationID"],
                "replay_time": release.isoformat(),
            })
    events.sort(key=lambda event: (event["replay_time"], event["event_id"]))
    return events


def error_examples(event):
    yield "{broken json"
    for label, changes in [
        ("missing", {"event_time": None}),
        ("type", {"PULocationID": "not-a-zone"}),
        ("zone", {"PULocationID": 999}),
        ("range", {"event_time": "2024-01-08T17:00:00-05:00"}),
        ("duration", {"dropoff_time": "2025-01-08T00:00:00-05:00"}),
    ]:
        yield json.dumps({**event, "event_id": f"test:{label}", **changes})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", type=Path, default=ROOT / "data/sample/yellow_2025-01-08.jsonl.gz")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9094"))
    parser.add_argument("--topic", default="taxi-normal")
    parser.add_argument("--speed", type=float, default=60, help="Event seconds per real second; 0 sends without waiting")
    parser.add_argument("--late-every", type=int, default=0, help="Hold back every Nth source row; 0 disables")
    parser.add_argument("--late-minutes", type=float, default=20)
    parser.add_argument("--duplicate-every", type=int, default=0)
    parser.add_argument("--inject-errors", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--summary", type=Path, help="Save the producer counts, speed and duration as JSON")
    args = parser.parse_args()
    if min(args.speed, args.late_every, args.late_minutes, args.duplicate_every, args.limit) < 0:
        parser.error("Speed, delays, intervals and limit must be non-negative")
    events = make_events(args.sample, args.late_every, args.late_minutes)
    if args.limit:
        events = events[:args.limit]
    if not events:
        parser.error("No events to send")
    producer, failures = None, []
    if not args.dry_run:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True})

    def delivered(error, message):
        if error is not None:
            failures.append(str(error))

    def send(payload, key):
        if producer is None:
            print(payload)
            return
        while True:
            try:
                producer.produce(args.topic, key=str(key), value=payload, callback=delivered)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        if failures:
            raise RuntimeError(failures[0])

    start = time.monotonic()
    origin = datetime.fromisoformat(events[0]["replay_time"])
    sent = duplicates = 0
    try:
        for index, event in enumerate(events, 1):
            if args.speed:
                elapsed = (datetime.fromisoformat(event["replay_time"]) - origin).total_seconds() / args.speed
                time.sleep(max(0, start + elapsed - time.monotonic()))
            event["produced_at"] = datetime.now(timezone.utc).isoformat()
            payload = json.dumps(event)
            send(payload, event["PULocationID"])
            sent += 1
            if args.duplicate_every and index % args.duplicate_every == 0:
                send(payload, event["PULocationID"])
                sent += 1
                duplicates += 1
        if args.inject_errors:
            for payload in error_examples(events[-1]):
                send(payload, "test")
                sent += 1
    finally:
        if producer is not None:
            pending = producer.flush(30)
            if pending or failures:
                raise RuntimeError(f"Kafka delivery incomplete: {pending} pending, errors={failures[:3]}")
    summary = {"topic": args.topic, "source_events": len(events), "sent": sent,
               "duplicates_injected": duplicates, "errors_injected": 6 if args.inject_errors else 0,
               "speed": args.speed, "late_every": args.late_every, "late_minutes": args.late_minutes,
               "elapsed_seconds": round(time.monotonic() - start, 3)}
    print(json.dumps(summary, indent=2))
    if args.summary:
        args.summary.parent.mkdir(parents=True, exist_ok=True)
        args.summary.write_text(json.dumps(summary, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
