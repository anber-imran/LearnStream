import os
import unittest
from pipeline import connect, ingest, score


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.db = connect(os.getenv("TEST_DATABASE_URL", ":memory:"))
        self.db.execute("DELETE FROM attempts")
        self.db.execute("DELETE FROM rejects")
        self.db.commit()
        self.addCleanup(self.db.close)
        self.rows = [(str(i), "A", "SQL", i, int(i > 2)) for i in range(1, 7)]

    def test_replay(self):
        ingest(self.db, self.rows[:2] * 3)
        self.assertEqual(score(self.db, "A", "SQL"), (2, 0.0))

    def test_late_events(self):
        ingest(self.db, self.rows[::-1])
        self.assertEqual(score(self.db, "A", "SQL"), (5, 0.8))

    def test_conflict_rolls_back_new_rows(self):
        ingest(self.db, self.rows[:1])
        with self.assertRaises(ValueError):
            ingest(self.db, [self.rows[1], ("1", "A", "SQL", 1, 1)])
        self.assertEqual(score(self.db, "A", "SQL"), (1, 0.0))

    def test_invalid_outcome(self):
        with self.assertRaises(ValueError):
            ingest(self.db, [("x", "A", "SQL", 2, 3)])

    def test_isolation(self):
        ingest(self.db, self.rows)
        for pair in [("B", "SQL"), ("A", "Python")]:
            self.assertEqual(score(self.db, *pair), (0, None))


    def test_incident_replay(self):
        from learn import load
        from server import response
        for _ in range(2):
            with open("incident.jsonl", "rb") as data:
                load(self.db, data, "incident")
        status, result = response(self.db, "/api/status")
        self.assertEqual((status, result["accepted"], result["rejected"]), (200, 2, 2))
        self.assertEqual(result["signals"][0]["accuracy"], 0.5)

    def test_bad_bytes_and_schema(self):
        from pipeline import process
        for i, raw in enumerate([b"[]", b"{}", b"bad", bytes([255])]):
            self.assertEqual(process(self.db, str(i), raw), "rejected")

    def test_demo_actions(self):
        from learn import load, demo
        from pipeline import signals
        load(self.db, demo(18), "demo")
        self.assertEqual({r["topic"]: r["action"] for r in signals(self.db)},
                         {"SQL": "practice", "Python": "review", "Statistics": "practice"})

    def test_http(self):
        from server import Handler, ThreadingHTTPServer
        from threading import Thread
        from urllib.request import urlopen
        from unittest.mock import patch
        from tempfile import TemporaryDirectory
        import json
        with TemporaryDirectory() as tmp, patch.dict(os.environ, DATABASE_URL=tmp+"/test.db"):
            db = connect(os.environ["DATABASE_URL"])
            ingest(db, self.rows)
            db.close()
            with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
                thread = Thread(target=server.serve_forever)
                thread.start()
                try:
                    base = f"http://127.0.0.1:{server.server_port}"
                    with urlopen(base + "/", timeout=5) as page:
                        self.assertIn(b"LearnStream", page.read())
                    with urlopen(base + "/api/score?learner=A&topic=SQL", timeout=5) as res:
                        self.assertEqual(json.load(res), {"window": 5, "accuracy": 0.8})
                finally:
                    server.shutdown()
                    thread.join()
