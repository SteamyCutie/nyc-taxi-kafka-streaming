"""Replay a Yellow Taxi CSV in file order at a configurable rate."""
import argparse
import csv
import hashlib
import time
from pathlib import Path

from stream import Publisher

FIELDS = ("VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
          "PULocationID", "DOLocationID", "trip_distance", "fare_amount")


def events(path, source):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        missing = set(FIELDS) - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"Missing CSV columns: {sorted(missing)}")
        for index, row in enumerate(reader, 1):
            identifier = hashlib.sha256(f"{source}:{index}".encode()).hexdigest()
            yield {"trip_id": identifier, **{key: row[key] for key in FIELDS}}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("csv", type=Path)
    parser.add_argument("--source", help="Stable identity for this immutable CSV (default: filename)")
    parser.add_argument("--rate", type=float, default=20, help="Trips per second; zero for fastest replay")
    args = parser.parse_args()
    if args.rate < 0:
        parser.error("rate must be nonnegative")
    publisher = Publisher()
    count = 0
    for event in events(args.csv, args.source or args.csv.name):
        publisher.send("taxi_trips", event["trip_id"], event)
        count += 1
        if args.rate:
            time.sleep(1 / args.rate)
    publisher.flush()
    print(f"Delivered {count} trip messages")


if __name__ == "__main__":
    main()
