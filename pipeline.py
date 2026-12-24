"""Storage and validation shared by the file and Kafka consumers."""
import json
import os
import sqlite3
from contextlib import contextmanager

FIELDS = ("id", "learner", "topic", "event_time", "correct")


def connect(path=":memory:"):
    pg = path.startswith(("postgresql://", "postgres://"))
    if pg:
        import psycopg
        db = psycopg.connect(path, autocommit=True)
    else:
        db = sqlite3.connect(path, timeout=15)
    with transaction(db):
        if pg:
            # Serialize first-run DDL across the web and worker containers.
            db.execute("SELECT pg_advisory_xact_lock(31415926)")
        initialize(db, pg)
    return db


def initialize(db, pg):
    suffix = "" if pg else " STRICT"
    db.execute("""
        CREATE TABLE IF NOT EXISTS attempts(
            id TEXT PRIMARY KEY NOT NULL, learner TEXT NOT NULL, topic TEXT NOT NULL,
            event_time BIGINT NOT NULL CHECK(event_time >= 0),
            correct INTEGER NOT NULL CHECK(correct IN (0,1))
        )""".replace("BIGINT", "BIGINT" if pg else "INTEGER") + suffix)
    db.execute("""CREATE INDEX IF NOT EXISTS recent
                  ON attempts(learner, topic, event_time DESC, id DESC)""")
    db.execute("""CREATE TABLE IF NOT EXISTS rejects(
                  source TEXT PRIMARY KEY, reason TEXT NOT NULL, payload TEXT NOT NULL)""")



def database():
    return connect(os.getenv("DATABASE_URL", "learnstream.db"))


def sql(db, statement, args=()):
    if not isinstance(db, sqlite3.Connection):
        statement = statement.replace("?", "%s")
    return db.execute(statement, args)


@contextmanager
def transaction(db):
    with (db if isinstance(db, sqlite3.Connection) else db.transaction()):
        yield


def validate(row):
    if len(row) != 5:
        raise ValueError("wrong field count")
    for value in row[:3]:
        if (not isinstance(value, str) or not value.strip() or len(value) > 128
                or not value.isprintable()):
            raise ValueError("invalid identifier")
    if type(row[3]) is not int or not 0 <= row[3] <= 253402300799:
        raise ValueError("invalid Unix seconds")
    if type(row[4]) is not int or row[4] not in (0, 1):
        raise ValueError("expected binary outcome")


def insert(db, row):
    validate(row)
    result = sql(db, """INSERT INTO attempts VALUES (?,?,?,?,?)
                        ON CONFLICT(id) DO NOTHING""", row)
    if result.rowcount:
        return "accepted"
    if sql(db, "SELECT * FROM attempts WHERE id=?", (row[0],)).fetchone() != tuple(row):
        raise ValueError("conflicting event ID")
    return "duplicate"


def ingest(db, events):
    """Strict atomic batch for trusted backfills."""
    with transaction(db):
        for row in events:
            insert(db, row)


def process(db, source, raw):
    """One durable outcome per delivery. Source identifies an immutable offset."""
    try:
        event = json.loads(raw.decode("utf8"))
        if not isinstance(event, dict) or event.keys() != set(FIELDS):
            raise ValueError("unexpected fields")
        with transaction(db):
            return insert(db, tuple(event[k] for k in FIELDS))
    except (ValueError, RecursionError) as error:
        reason = str(error).encode("ascii", "replace").decode()[:160]
        with transaction(db):
            sql(db, """INSERT INTO rejects VALUES (?,?,?)
                       ON CONFLICT(source) DO NOTHING""", (source, reason, raw.hex()))
        return "rejected"


def score(db, learner, topic):
    count, avg = sql(db, """
        SELECT count(*), avg(correct) FROM (
            SELECT correct FROM attempts WHERE learner=? AND topic=?
            ORDER BY event_time DESC, id DESC LIMIT 5
        ) AS recent_attempts
    """, (learner, topic)).fetchone()
    return count, float(avg) if count else None


def signals(db):
    rows = db.execute("""
        WITH ranked AS (
            SELECT *, row_number() OVER (
                PARTITION BY learner, topic ORDER BY event_time DESC, id DESC
            ) AS position FROM attempts
        )
        SELECT learner, topic, count(*), max(event_time),
               sum(CASE WHEN position <= 5 THEN correct ELSE 0 END)
        FROM ranked GROUP BY learner, topic ORDER BY learner, topic
    """)
    for learner, topic, count, latest, hits in rows:
        accuracy = hits / min(count, 5)
        yield dict(learner=learner, topic=topic, attempts=count, latest=latest,
                   accuracy=accuracy, action="collect" if count < 3 else
                   "review" if accuracy < 0.6 else "practice")
