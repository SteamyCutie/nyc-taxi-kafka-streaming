import json
import unittest
from decimal import Decimal
from pathlib import Path

from consumers.transform import increments, normalize
from producers.nyc_taxi_producer import events


class Message:
    def __init__(self, value):
        self.data = value

    def value(self):
        return self.data


class TestTrips(unittest.TestCase):
    def test_validation_and_event_time(self):
        row = next(events(Path("data/taxi-2024-01-08.csv"), "test"))
        raw = [row, dict(row, trip_id="late", fare_amount="0.10"), dict(row, trip_distance="NaN"),
               dict(row, tpep_dropoff_datetime="1990-01-01 10:00:00"), None, dict(row, VendorID="oops")]
        valid, rejected = normalize([Message(json.dumps(r)) for r in raw] + [Message(b"{")])
        self.assertEqual({i for i, _ in rejected}, {2, 3, 4, 5, 6})
        self.assertEqual(len(valid), 2)
        agg, = increments(valid)
        self.assertEqual(agg["pickup_hour"].isoformat(), "2024-01-08T00:00:00")
        self.assertEqual(agg["trip_count"], 2)
        self.assertEqual(agg["fare_cents"], int(Decimal(row["fare_amount"]) * 100) + 10)
