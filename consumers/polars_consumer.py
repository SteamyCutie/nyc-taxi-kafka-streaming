import argparse
import time

import psycopg
from confluent_kafka import Consumer, KafkaException, TopicPartition

from consumers.store import export, persist
from stream import Publisher, settings


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--batch-size", type=int, default=200)
    p.add_argument("--idle-exit", type=float, help="Exit after N idle seconds following group assignment")
    p.add_argument("--group", default="taxi-polars-v1")
    p.add_argument("--output", default="data/output/summary.parquet")
    args = p.parse_args()
    if args.batch_size < 1 or (args.idle_exit is not None and args.idle_exit <= 0):
        p.error("batch-size and idle-exit must be positive")
    c = Consumer({**settings(), "group.id": args.group, "auto.offset.reset": "earliest",
                  "enable.auto.commit": False, "enable.auto.offset.store": False})
    publisher = Publisher()
    try:
        with psycopg.connect(autocommit=True) as db:
            if not db.execute("SELECT pg_try_advisory_lock(76429201)").fetchone()[0]:
                raise RuntimeError("A materializer already holds the warehouse writer lock")
            c.subscribe(["taxi_trips"])
            last = time.monotonic()
            while True:
                batch = c.consume(args.batch_size, timeout=1.0)
                if not batch:
                    if not c.assignment():
                        last = time.monotonic()
                    elif args.idle_exit and time.monotonic() - last >= args.idle_exit:
                        break
                    continue
                offsets = {}
                for m in batch:
                    if m.error():
                        raise KafkaException(m.error())
                    offsets[(m.topic(), m.partition())] = m.offset() + 1
                for row in persist(db, batch):
                    row["pickup_hour"] = row["pickup_hour"].isoformat()
                    row["avg_fare"] = float(row["avg_fare"])
                    publisher.send("trip_summary", f"{row['pickup_hour']}/{row['vendor']}", row)
                publisher.flush()
                export(db, args.output)
                committed = c.commit(offsets=[TopicPartition(t, part, o) for (t, part), o in offsets.items()],
                                     asynchronous=False)
                for part in committed:
                    if part.error:
                        raise KafkaException(part.error)
                print(f"Processed {len(batch)} input offsets")
                last = time.monotonic()
    except KeyboardInterrupt:
        pass
    finally:
        c.close()


if __name__ == "__main__":
    main()
