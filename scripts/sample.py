"""Create a reproducible 24-hour CSV excerpt from January 2024 TLC Yellow Taxi Parquet."""
import argparse
from datetime import date

import polars as pl
from producers.nyc_taxi_producer import FIELDS


def main():
    p = argparse.ArgumentParser()
    p.add_argument("parquet")
    p.add_argument("csv")
    args = p.parse_args()
    pickup = pl.col("tpep_pickup_datetime")
    sample = (pl.scan_parquet(args.parquet).select(*FIELDS)
              .filter((pickup.dt.date() == date(2024, 1, 8))
                      & (pl.col("fare_amount") > 0) & (pl.col("trip_distance") > 0)
                      & (pl.col("tpep_dropoff_datetime") >= pickup))
              .with_columns(pickup.dt.hour().alias("hour"))
              .sort(["hour", "tpep_pickup_datetime", *[c for c in FIELDS if c != "tpep_pickup_datetime"]])
              .drop("hour").collect())
    # Systematic sample across the sorted day retains the observed shape of demand.
    sample = sample[[i * len(sample) // 720 for i in range(720)]]
    sample.write_csv(args.csv, datetime_format="%Y-%m-%d %H:%M:%S")


if __name__ == "__main__":
    main()
