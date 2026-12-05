"""Private fixture audit collector: authenticated POST, minimal durable JSONL.

This is an integration-test sink, not an immutable production audit service.
Never persist SQL text, query results, passwords or arbitrary request headers.
"""

import hmac
import json
import os
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path


def project_event(event):
    context, metadata = event["context"], event["metadata"]
    row = {
        "query_id": metadata["queryId"],
        "user": context["user"],
        "principal": context.get("principal"),
        "query_state": metadata["queryState"],
        "error": (event.get("failureInfo") or {}).get("errorCode", {}).get("name"),
    }
    if not all(isinstance(row[key], str) for key in ["query_id", "user", "principal"]):
        raise ValueError("Authenticated query identity required")
    return row


def main():
    directory = Path("/audit")
    token = (directory / "token").read_text().strip()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(200 if self.path == "/health" else 404)
            self.end_headers()

        def do_POST(self):
            if self.path != "/events" or not hmac.compare_digest(
                self.headers.get("X-Audit-Token", ""), token
            ):
                self.send_error(401)
                return
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024 * 1024:
                    raise ValueError("Invalid size")
                self.connection.settimeout(5)
                row = project_event(json.loads(self.rfile.read(size)))
            except (ValueError, KeyError, TypeError, TimeoutError):
                self.send_error(400)
                return
            row["received_at"] = datetime.now(UTC).isoformat()
            with (directory / "events.jsonl").open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(row) + "\n")
                stream.flush()
                os.fsync(stream.fileno())
            self.send_response(204)
            self.end_headers()

    HTTPServer(("0.0.0.0", 8081), Handler).serve_forever()


if __name__ == "__main__":
    main()
