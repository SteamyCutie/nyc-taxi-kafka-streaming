"""Normalize a micro-batch; preserve its position for quarantine and offset commits."""
import json
import polars as pl

from producers.nyc_taxi_producer import FIELDS


def normalize(messages):
    records, rejected = [], []
    for index, message in enumerate(messages):
        try:
            event = json.loads(message.value())
            fields = ("trip_id", *FIELDS)
            if not isinstance(event, dict) or not all(type(event.get(k)) in (str, int, float) for k in fields):
                raise ValueError("missing or non-scalar field")
            records.append({"position": index, **{k: str(event[k]) for k in fields}})
        except (TypeError, ValueError, UnicodeError):
            rejected.append((index, "invalid JSON or fields"))
    if not records:
        return [], rejected

    def timestamp(name):
        return (pl.col(name).str.replace("T", " ").str.to_datetime(
            "%Y-%m-%d %H:%M:%S", strict=False))

    frame = pl.DataFrame(records).select(
        "position", "trip_id", timestamp("tpep_pickup_datetime").alias("pickup_at"),
        timestamp("tpep_dropoff_datetime").alias("dropoff_at"),
        pl.col("VendorID").cast(pl.Int32, strict=False).alias("vendor"),
        pl.col("PULocationID").cast(pl.Int32, strict=False).alias("pickup_zone"),
        pl.col("DOLocationID").cast(pl.Int32, strict=False).alias("dropoff_zone"),
        pl.col("trip_distance").cast(pl.Float64, strict=False).alias("miles"),
        (pl.col("fare_amount").cast(pl.Decimal(16, 2), strict=False) * 100)
        .cast(pl.Int64, strict=False).alias("fare_cents"))
    valid = (pl.col("trip_id").str.len_chars().is_between(1, 128)
             & (pl.col("dropoff_at") >= pl.col("pickup_at"))
             & (pl.col("vendor") > 0) & (pl.col("pickup_zone") > 0) & (pl.col("dropoff_zone") > 0)
             & pl.col("miles").is_between(0, 1000, closed="right") & (pl.col("fare_cents") > 0))
    frame = frame.with_columns(valid.fill_null(False).alias("valid"))
    rejected.extend((i, "invalid trip values") for i in frame.filter(~pl.col("valid"))["position"])
    return frame.filter("valid").drop("valid", "position").to_dicts(), rejected


def increments(new_rows):
    if not new_rows:
        return []
    return (pl.DataFrame(new_rows)
            .with_columns(pl.col("pickup_at").dt.truncate("1h").alias("pickup_hour"))
            .group_by("pickup_hour", "vendor")
            .agg(pl.len().alias("trip_count"), pl.col("fare_cents").sum())
            .sort("pickup_hour", "vendor").to_dicts())
