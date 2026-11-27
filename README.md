# NYC taxi trips on Kafka

Replay New York City Yellow Taxi trips into Kafka as JSON, transform them with Polars, and watch hourly activity, fares and trip distances in Metabase. The same Python producer and consumer run against a local Apache Kafka broker or Confluent Cloud.

```mermaid
flowchart LR
  CSV[Historical TLC CSV] --> P[Python producer] --> K[Kafka: taxi_trips]
  K --> C[Polars micro-batches]
  C --> PG[(PostgreSQL trips and hourly windows)]
  PG --> M[Metabase dashboard]
  PG --> Q[Parquet snapshot]
  PG --> S[Kafka: trip_summary]
```

![Metabase dashboard with hourly trips, average fare by vendor and trip distances](dashboards/screenshots/taxi-activity.png)

The [verified run](https://github.com/SteamyCutie/nyc-taxi-kafka-streaming/actions/runs/46035830121) produced [45 hourly vendor summaries](data/summary.parquet) from 720 distinct trips. A [close-up of the distance histogram](dashboards/screenshots/trip-distance.png) shows the distribution by mile.

## Local quick start

Requires Docker Compose v2 and Python 3.10+ on the host for dashboard provisioning. Run from the repo root. The sample has 720 real trips on January 8, 2024, sampled at evenly spaced row positions across the sorted day. Busy hours contribute more trips. Counts reflect the sample.

```sh
docker compose --profile local up -d --wait kafka db metabase
docker compose build app
docker compose run --rm app python -m stream
docker compose run --rm app python -m consumers.polars_consumer
```

Leave the consumer running. In a second terminal, stream at 20 records per second and provision the dashboard:

```sh
docker compose run --rm app python -m producers.nyc_taxi_producer data/taxi-2024-01-08.csv --rate 20
python -m dashboards.setup
```

Open the printed local dashboard URL, including `#refresh=60`, and sign in with the demo account `analyst@example.org` / `Local-Demo-2026!`. Metabase queries PostgreSQL through a read-only role while the consumer writes a portable snapshot to `data/output/summary.parquet`. The UI binds to localhost. Set custom passwords before initializing volumes; export the same `MB_EMAIL`, `MB_PASSWORD` and `MB_READER_PASSWORD` for the host provisioning script and Compose. Use `docker compose --profile local stop` to stop services while retaining data.

## Confluent Cloud

1. Create or select a Kafka cluster and obtain a cluster-scoped API key. Save its **librdkafka** client configuration as `config/client.properties`. The [example](config/cloud.properties.example) shows the required SASL/SSL fields. This file is gitignored and excluded from the image.
2. Create `taxi_trips` and `trip_summary` with three partitions each, or grant the client topic-creation rights and run `python -m stream` through the app container. Runtime credentials need write access to both topics, read access to `taxi_trips`, and access to the consumer group. Schema Registry is unnecessary.
3. Export `KAFKA_CONFIG=config/client.properties` in each terminal (PowerShell: `$env:KAFKA_CONFIG='config/client.properties'`). Start only `db` and `metabase` with Compose, then use the same app build, producer, consumer and dashboard commands as above. Kafka traffic will use the configured cloud endpoint. Check cluster pricing in your own account.

## Event contract and replay

The producer projects seven TLC CSV fields and adds a SHA-256 trip ID derived from the immutable source name and one-based row number. Use `--source` to distinguish files that share a basename. Replaying the same immutable file preserves IDs. Edited or reordered extracts need a new source name. Values from the CSV are JSON strings; the consumer also accepts numeric JSON scalars.

```json
{"trip_id":"example-1","VendorID":"2","tpep_pickup_datetime":"2024-01-08 00:00:03","tpep_dropoff_datetime":"2024-01-08 00:12:08","PULocationID":"114","DOLocationID":"137","trip_distance":"2.5","fare_amount":"14.20"}
```

The consumer groups accepted trips by vendor and pickup hour in NYC local wall time. Late events revise their original hour. The autumn DST repeated hour is combined because TLC timestamps carry no offset. Invalid JSON, missing fields, negative or zero fares, distances outside (0, 1000] miles, and impossible timestamps are quarantined by topic, partition and offset in `rejected`. Fares are accumulated as integer cents. The vendor chart divides total cents by total trips so its average is weighted across hours. The histogram uses one-mile bins with an overflow bin at ten miles.

## Delivery semantics

One consumer owns the warehouse writer lock. Trip insertion, rejection logging and Polars-derived increments share one PostgreSQL transaction. Only newly inserted IDs contribute to the window. After commit, the consumer emits absolute summaries keyed by hour/vendor, waits for Kafka acknowledgements, atomically replaces the Parquet snapshot, then commits the consumed offsets. A crash can repeat a summary message; downstream consumers should upsert by key. Reprocessing the same input against the same warehouse leaves trip counts stable. Keep the database and Kafka offsets together when restoring backups. A fresh warehouse needs replay from the beginning.

## Reproduce and inspect

The [sample builder](scripts/sample.py) takes the January 2024 Yellow Taxi Parquet from the [NYC TLC data portal](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). It sorts eligible pickups by time and trip attributes, then selects 720 evenly spaced rows. To recreate the CSV, mount the monthly file under `data/` and run:

```sh
docker compose run --rm app python -m scripts.sample data/yellow_tripdata_2024-01.parquet data/taxi-2024-01-08.csv
docker compose run --rm app python -m unittest discover -s tests -v
```

CI replays the file twice, injects a malformed event, then starts a fresh consumer group to redeliver all offsets. It reconciles the results against the CSV, reads the summary topic and Parquet file, executes all three dashboard queries, and captures the populated Metabase dashboard in Chrome.

## Scaling trade-offs

Polars processes bounded batches without maintaining the entire event stream in memory. The single writer and full hourly snapshot per batch favor simple recovery. For higher throughput, separate snapshot export from consumption. A Spark Structured Streaming version could distribute Kafka partitions, parse JSON with an explicit schema, and aggregate by event-time window and vendor. It would need checkpoint storage, a late-data watermark chosen from measured arrival lag, and an idempotent sink. A watermark bounds state at the cost of dropping sufficiently late updates; the current warehouse keeps historical windows open.
