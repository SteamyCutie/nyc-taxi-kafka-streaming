CREATE TABLE trips (
    trip_id text PRIMARY KEY, pickup_at timestamp NOT NULL, dropoff_at timestamp NOT NULL,
    vendor integer NOT NULL, pickup_zone integer NOT NULL, dropoff_zone integer NOT NULL,
    miles double precision NOT NULL, fare_cents bigint NOT NULL
);
CREATE TABLE hourly_vendor (
    pickup_hour timestamp NOT NULL, vendor integer NOT NULL, trip_count bigint NOT NULL,
    fare_cents bigint NOT NULL, PRIMARY KEY (pickup_hour, vendor)
);
CREATE TABLE rejected (
    topic text, partition_id integer, kafka_offset bigint, reason text NOT NULL,
    PRIMARY KEY (topic, partition_id, kafka_offset)
);
CREATE VIEW trip_summary AS
SELECT pickup_hour, vendor, trip_count, round(fare_cents / (100.0 * trip_count), 2) AS avg_fare
FROM hourly_vendor;
CREATE VIEW distance_histogram AS
SELECT least(floor(miles)::int, 10) AS miles_from, count(*) AS trip_count
FROM trips GROUP BY 1;
