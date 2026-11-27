#!/bin/sh
set -eu
psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -v ON_ERROR_STOP=1 \
    -v reader_password="${MB_READER_PASSWORD:-local-readonly-demo}" <<'SQL'
CREATE ROLE taxi_reader LOGIN PASSWORD :'reader_password';
GRANT USAGE ON SCHEMA public TO taxi_reader;
GRANT SELECT ON trip_summary, distance_histogram, hourly_vendor TO taxi_reader;
SQL
