"""Record an uncleaned slice of the 2025 source, keeping every source column."""
import argparse
import hashlib
import gzip
import json
import shutil
from datetime import datetime
from pathlib import Path
from urllib.request import Request, urlopen

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "yellow_tripdata_2025-01.parquet"
URL = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{SOURCE}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="2025-01-08T17:00:00")
    parser.add_argument("--end", default="2025-01-08T20:30:00")
    args = parser.parse_args()
    start, end = datetime.fromisoformat(args.start), datetime.fromisoformat(args.end)
    if not datetime(2025, 1, 1) <= start < end <= datetime(2025, 2, 1):
        parser.error("Choose an interval inside January 2025 (separate from Part 1).")
    if (end - start).total_seconds() < 3600:
        parser.error("The recorded sample must cover at least one hour.")
    source = ROOT / "data/stream_source" / SOURCE
    source.parent.mkdir(parents=True, exist_ok=True)
    if not source.exists():
        temporary = source.with_suffix(".part")
        request = Request(URL, headers={"User-Agent": "NYC-Taxi-Course-Project/2.0"})
        with urlopen(request, timeout=120) as response, temporary.open("wb") as output:
            shutil.copyfileobj(response, output)
        temporary.replace(source)

    selected, offset = [], 0
    for batch in pq.ParquetFile(source).iter_batches(batch_size=65536):
        table = pa.Table.from_batches([batch])
        table = table.append_column("source_row", pa.array(range(offset, offset + len(table))))
        offset += len(table)
        times = table["tpep_pickup_datetime"]
        mask = pc.and_(pc.greater_equal(times, pa.scalar(start)), pc.less(times, pa.scalar(end)))
        selected.extend(table.filter(mask).to_pylist())
    selected.sort(key=lambda row: (row["tpep_pickup_datetime"], row["source_row"]))
    if not selected:
        raise ValueError("No trips in this interval")
    destination = ROOT / "data/sample"
    destination.mkdir(parents=True, exist_ok=True)
    sample = destination / "yellow_2025-01-08.jsonl.gz"
    raw = "".join(json.dumps(row, default=lambda value: value.isoformat(), allow_nan=False) + "\n" for row in selected).encode("utf-8")
    sample.write_bytes(gzip.compress(raw, mtime=0))
    manifest = {
        "source_url": URL,
        "terms_url": "https://www.nyc.gov/home/terms-of-use.page",
        "source_file": SOURCE,
        "source_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "sample_sha256": hashlib.sha256(raw).hexdigest(),
        "checksum_scope": "Uncompressed UTF-8 JSONL bytes",
        "rows": len(selected),
        "selection_start_inclusive": args.start,
        "selection_end_exclusive": args.end,
        "first_pickup": selected[0]["tpep_pickup_datetime"].isoformat(),
        "last_pickup": selected[-1]["tpep_pickup_datetime"].isoformat(),
        "time_zone": "America/New_York",
        "cleaning": "None. Selection by pickup time only; all source columns retained.",
    }
    (destination / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
