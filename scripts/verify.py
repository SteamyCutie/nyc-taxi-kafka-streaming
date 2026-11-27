"""Reconcile CSV, warehouse, Parquet and keyed JSON summaries after duplicate replay."""
import csv
import json
import time
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP

import polars as pl
import psycopg
from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING

from stream import settings


def main():
    expected = defaultdict(list)
    with open("data/taxi-2024-01-08.csv") as handle:
        for e in csv.DictReader(handle):
            key = (e["tpep_pickup_datetime"][:13] + ":00:00", int(e["VendorID"]))
            expected[key].append(Decimal(e["fare_amount"]))
    summary = {k: (len(v), float((sum(v) / len(v)).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)))
               for k, v in expected.items()}
    with psycopg.connect() as db:
        assert db.execute("SELECT count(*) FROM trips").fetchone()[0] == sum(map(len, expected.values()))
        assert db.execute("SELECT count(*) FROM rejected").fetchone()[0] == 1
        assert db.execute("SELECT sum(trip_count) FROM distance_histogram").fetchone()[0] == 720
    frame = pl.read_parquet("data/output/summary.parquet")
    result = {(r["pickup_hour"].isoformat(" "), r["vendor"]): (r["trip_count"], r["avg_fare"])
              for r in frame.to_dicts()}
    assert result == summary
    c = Consumer({**settings(), "group.id": "verification", "enable.auto.commit": False})
    latest = {}
    try:
        partitions = c.list_topics("trip_summary", timeout=15).topics["trip_summary"].partitions
        assigned = [TopicPartition("trip_summary", i, OFFSET_BEGINNING) for i in partitions]
        ends = {t.partition: c.get_watermark_offsets(t, timeout=15)[1] for t in assigned}
        c.assign(assigned)
        deadline = time.monotonic() + 60
        while any(ends.values()):
            if time.monotonic() > deadline:
                raise RuntimeError("Summary replay timed out")
            m = c.poll(1)
            if m is None:
                continue
            if m.error():
                raise RuntimeError(m.error())
            row = json.loads(m.value())
            key = (row["pickup_hour"].replace("T", " "), row["vendor"])
            assert m.key().decode() == f"{row['pickup_hour']}/{row['vendor']}"
            latest[key] = (row["trip_count"], row["avg_fare"])
            if m.offset() + 1 == ends[m.partition()]:
                ends[m.partition()] = 0
    finally:
        c.close()
    assert latest == summary
    print(f"Reconciled 720 trips, {len(summary)} hourly vendor windows, one rejected offset.")


if __name__ == "__main__":
    main()
