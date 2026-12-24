# LearnStream

**Which five answers should a tutor use after a learner reconnects?**

A phone uploads six quiz attempts in reverse order, then retries the entire upload. LearnStream counts each attempt once, orders it by when the learner answered, and gives the tutor a recent accuracy score and a suggested next step.

[Quick start](#quick-start) · [Replay an incident](#replay-an-incident) · [Kafka demo](#kafka-demo) · [SQL implementation](pipeline.py) · [Tests](test_pipeline.py)

## Quick start

Use Python 3.11+ with SQLite 3.37+. The local path uses only the standard library.

~~~sh
git clone https://github.com/anber-imran/LearnStream.git
cd LearnStream
python -m unittest -v
python learn.py demo
python learn.py report
python learn.py serve
~~~

Open [localhost:8080](http://localhost:8080). The dashboard refreshes every five seconds. Search for L0000. On a fresh database the 18 synthetic attempts produce these three signals.

| Topic | Total attempts | Last five | Suggested action |
| --- | ---: | ---: | --- |
| SQL | 6 | 80% | practice |
| Python | 6 | 40% | review |
| Statistics | 6 | 60% | practice |

Run the demo again in another terminal. The importer reports 18 duplicates and the dashboard stays unchanged. Use `python learn.py demo -n 1800` to expand the same dataset to 100 learners. The default database is learnstream.db in the working directory.

## Replay an incident

~~~sh
python learn.py load --file incident.jsonl
python learn.py load --file incident.jsonl
~~~

[The fixture](incident.jsonl) simulates a device retry, a conflicting ID and a broken producer that emits 2 for a binary outcome.

| Delivery | Accepted | Duplicate | Rejected |
| --- | ---: | ---: | ---: |
| First import | 2 | 1 | 2 |
| Replay | 0 | 3 | 2 |

The second import still reports two bad deliveries. Only two quarantine records exist because the file digest and line offset identify each rejection. Check the database before changing the validator.

~~~sql
SELECT source, reason FROM rejects ORDER BY source;
SELECT id, event_time, correct FROM attempts
WHERE learner = 'L1' AND topic = 'SQL' ORDER BY event_time DESC;
~~~

The expected score is 0.5. An unconditional upsert would overwrite the first answer and drop it to zero. Fix the producer to preserve immutable IDs and emit binary outcomes. Reprocess corrected invalid records from a new file. Investigate conflicting answers separately before deciding which one was valid.

## Data flow

~~~mermaid
flowchart LR
    A[JSONL or Kafka] --> B{Validate attempt}
    B -->|Invalid or conflicting| C[(Quarantine)]
    B -->|Valid| D[(PostgreSQL or SQLite)]
    D --> E[Recent accuracy by topic]
    E --> F[HTTP API and dashboard]
    E --> G[MongoDB snapshot]
~~~

Each JSON line must contain exactly these fields.

~~~json
{"id":"a","learner":"L1","topic":"SQL","event_time":100,"correct":1}
~~~

Identifiers are printable nonblank strings up to 128 characters. Time is an integer in Unix seconds. Outcomes are integer 0 or 1. A stable globally unique ID is required. Ties use descending ID under the database collation. A source sequence would better capture true order.

- **Delivery** — The worker commits the Kafka offset after SQL commits. A crash between commits can replay the message. A unique ID and payload comparison make this safe for immutable attempts.
- **Quality** — Invalid messages go to the rejects table with their raw bytes in hex. Database failures propagate to the worker. Strict backfills through ingest() roll back the whole batch on error.
- **Signals** — Fewer than three attempts means collect more evidence. Accuracy below 60% then triggers review. This heuristic measures recent performance and has no validated predictive accuracy.
- **Reads** — GET /api/score?learner=L0000&topic=SQL uses an indexed five-row window. An unseen pair returns zero observations and null accuracy. GET /api/status scans all pairs and includes cumulative accepted and rejected counts.

## Kafka demo

Requires Docker Compose v2. Stop the local server first so port 8080 is free.

~~~sh
docker compose up -d --build --wait
docker compose run --rm web publish
docker compose logs --tail=20 worker
docker compose run --rm web publish
docker compose run --rm web report
docker compose run --rm web snapshot
docker compose exec mongo mongosh learnstream --eval "db.signals.find().limit(3)"
docker compose down
~~~

Wait for the worker to consume the first batch before inspecting results. The second publish should produce duplicate logs. The snapshot command upserts one document per learner and topic. Run it after ingestion settles. It does not remove stale documents after source deletion. Compose uses disposable services without named volumes.

## Scope and trade-offs

This is a local portfolio project with synthetic data. The broker is single-node, the dashboard has no authentication, and the demo database credentials are for isolated development. Rejects can contain sensitive payloads. Use synthetic inputs only.

The consumer processes one record per poll to make the commit boundary easy to inspect. For larger workloads, benchmark partition-aware batches, materialize per-topic aggregates, and paginate the status endpoint. Measure throughput with durable storage and report consumer lag separately from API latency.

## Debugging a cold-start failure

The [first integration run](https://github.com/anber-imran/LearnStream/actions/runs/51677314986) failed before any quiz events arrived. PostgreSQL reported a duplicate key in pg_type_typname_nsp_index while the web container was initializing. The [next run](https://github.com/anber-imran/LearnStream/actions/runs/51677389903) passed with the same initialization code.

Both containers could execute CREATE TABLE IF NOT EXISTS against a fresh database concurrently. The catalog error pointed to relation creation, so changing the attempt deduplication logic would have addressed the wrong layer.

[The fix](https://github.com/anber-imran/LearnStream/commit/8a64ad11846998a9c00a802a26213647b0e69c40) takes a transaction-scoped PostgreSQL advisory lock before creating the schema. All participating clients use the same lock key. Commit or rollback releases it. This is simple for the demo but adds work to every connection. A larger deployment should run migrations once before either service starts.
