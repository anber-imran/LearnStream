"""Read-only local dashboard and signals API."""
import json
import os
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit, parse_qs

from pipeline import database, score, signals


def response(db, url):
    route = urlsplit(url)
    if route.path == "/api/score":
        params = parse_qs(route.query)
        if not all(k in params for k in ("learner", "topic")):
            return 400, {"error": "Provide learner and topic"}
        n, accuracy = score(db, params["learner"][0], params["topic"][0])
        return 200, {"window": n, "accuracy": accuracy}
    if route.path == "/api/status":
        return 200, {"accepted": db.execute("SELECT count(*) FROM attempts").fetchone()[0],
                     "rejected": db.execute("SELECT count(*) FROM rejects").fetchone()[0],
                     "signals": list(signals(db))}
    return 404, {"error": "Unknown route"}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/":
            body = Path(__file__).with_name("index.html").read_bytes()
            status, mime = 200, "text/html"
        else:
            with closing(database()) as db:
                status, payload = response(db, self.path)
            body, mime = json.dumps(payload).encode(), "application/json"
        self.send_response(status)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def serve():
    with ThreadingHTTPServer((os.getenv("HOST", "127.0.0.1"), 8080), Handler) as server:
        server.serve_forever()
