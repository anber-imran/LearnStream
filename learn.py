from collections import Counter
from contextlib import closing
import argparse
import hashlib
import json
import os
from pathlib import Path
from time import perf_counter

from pipeline import FIELDS, database, process, signals


def demo(n):
    for i in range(n):
        learner = f"L{i // 18:04}"
        row = (f"quiz-{i}", learner, ("SQL", "Python", "Statistics")[i % 3],
               1700000000 + i, int(i % 18 // 3 >= (2, 4, 3)[i % 3]))
        yield json.dumps(dict(zip(FIELDS, row))).encode()


def load(db, records, source):
    start = perf_counter()
    counts = Counter(process(db, f"{source}:{i}", raw) for i, raw in enumerate(records))
    return dict(counts, seconds=round(perf_counter() - start, 4))


def stream(db, publish, n):
    from kafka import KafkaConsumer, KafkaProducer
    broker = os.getenv("BROKER", "localhost:9092")
    topic = "attempts"
    if publish:
        producer = KafkaProducer(bootstrap_servers=broker, acks="all")
        try:
            for raw in demo(n):
                producer.send(topic, raw).get(timeout=30)
        finally:
            producer.close()
        return
    consumer = KafkaConsumer(topic, bootstrap_servers=broker, group_id="learnstream",
                             auto_offset_reset="earliest", enable_auto_commit=False,
                             max_poll_records=1)
    try:
        while True:
            for records in consumer.poll(timeout_ms=1000).values():
                for msg in records:
                    source = f"{topic}:{msg.partition}:{msg.offset}"
                    result = process(db, source, msg.value or b"")
                    consumer.commit()
                    print(source, result, flush=True)
    finally:
        consumer.close()


def snapshot(db):
    from pymongo import MongoClient
    with MongoClient(os.environ["MONGO_URL"], serverSelectionTimeoutMS=5000) as client:
        collection = client.learnstream.signals
        for row in signals(db):
            key = {k: row[k] for k in ("learner", "topic")}
            collection.replace_one({"_id": key}, row, upsert=True)
        print(collection.count_documents({}), "documents")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["demo", "load", "report", "publish",
                                            "consume", "snapshot", "serve"])
    parser.add_argument("--file", type=Path)
    parser.add_argument("-n", type=int, default=18)
    args = parser.parse_args()
    with closing(database()) as db:
        if args.command == "demo":
            print(load(db, demo(args.n), "demo"))
        elif args.command == "load":
            if not args.file:
                parser.error("load requires --file")
            with args.file.open("rb") as data:
                digest = hashlib.file_digest(data, "sha256").hexdigest()
                data.seek(0)
                print(load(db, data, digest))
        elif args.command == "report":
            for row in signals(db):
                print(json.dumps(row))
        elif args.command == "snapshot":
            snapshot(db)
        elif args.command == "serve":
            from server import serve
            serve()
        else:
            stream(db, args.command == "publish", args.n)
