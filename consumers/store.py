"""Persist accepted identities and their hourly increments in one transaction."""
import json
import os
from pathlib import Path

import polars as pl
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from consumers.transform import increments, normalize

INSERT = """
INSERT INTO trips SELECT * FROM jsonb_to_recordset(%s) AS t(
 trip_id text, pickup_at timestamp, dropoff_at timestamp, vendor integer,
 pickup_zone integer, dropoff_zone integer, miles double precision, fare_cents bigint)
ON CONFLICT DO NOTHING RETURNING pickup_at, vendor, fare_cents
"""
UPDATE = """
INSERT INTO hourly_vendor VALUES (%(pickup_hour)s,%(vendor)s,%(trip_count)s,%(fare_cents)s)
ON CONFLICT (pickup_hour,vendor) DO UPDATE SET
 trip_count=hourly_vendor.trip_count+excluded.trip_count,
 fare_cents=hourly_vendor.fare_cents+excluded.fare_cents
"""


def persist(conn, messages):
    rows, rejected = normalize(messages)
    with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        for i, reason in rejected:
            m = messages[i]
            cur.execute("INSERT INTO rejected VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                        (m.topic(), m.partition(), m.offset(), reason))
        if not rows:
            return []
        encoded = Jsonb(rows, dumps=lambda obj: json.dumps(obj, default=str))
        new = cur.execute(INSERT, (encoded,)).fetchall()
        cur.executemany(UPDATE, increments(new))
        # Include previously seen IDs: redelivery after a crash republishes the current values.
        return cur.execute("""
            SELECT DISTINCT s.* FROM trips t JOIN trip_summary s ON
                s.pickup_hour=date_trunc('hour',t.pickup_at) AND s.vendor=t.vendor
            WHERE t.trip_id = ANY(%s) ORDER BY s.pickup_hour,s.vendor
        """, ([r["trip_id"] for r in rows],)).fetchall()


def export(conn, path):
    rows = conn.execute("SELECT pickup_hour,vendor,trip_count,avg_fare::float8 FROM trip_summary "
                        "ORDER BY pickup_hour,vendor").fetchall()
    frame = pl.DataFrame(rows, orient="row", schema={"pickup_hour": pl.Datetime, "vendor": pl.Int32,
                         "trip_count": pl.Int64, "avg_fare": pl.Float64})
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    staging = path.with_suffix(".parquet.tmp")
    frame.write_parquet(staging)
    os.replace(staging, path)
