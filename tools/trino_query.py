#!/usr/bin/env python3
"""One statement against Trino, rows as TSV on stdout.

The demo scripts need three or four small facts out of the lakehouse (has this day
been detected on already; did the late rows land; what does the table hold now), and
shelling out to a full client for that would put a dependency between the demo and
whatever is installed on the laptop it runs from. This is the whole Trino REST
protocol that matters: POST the statement, then follow nextUri until it stops coming.

Underscored rather than kebab-cased like its sibling shell scripts, because
demo-verify-late.sh imports query() from it instead of shelling out — a hyphen would
make it importable only through importlib gymnastics.

Usage:  trino_query.py "SELECT 1"      or      echo "SELECT 1" | trino_query.py
Env:    TRINO (default https://trino.lakehouse.example.com), TRINO_USER (default demo)
"""

import json
import os
import ssl
import sys
import time
import urllib.request

URL = os.environ.get("TRINO", "https://trino.lakehouse.example.com")
USER = os.environ.get("TRINO_USER", "demo")
_CTX = ssl.create_default_context()


def query(sql):
    """Every row of the result, as lists of raw JSON values."""
    response = _get(urllib.request.Request(
        URL + "/v1/statement", data=sql.encode(), headers={"X-Trino-User": USER}))
    rows = []
    while True:
        rows += response.get("data", [])
        if response.get("error"):
            raise SystemExit("trino: " + response["error"].get("message", "unknown error"))
        if not response.get("nextUri"):
            return rows
        # Trino streams results back a page at a time and expects the client to pace
        # itself; hammering nextUri gets 429s on a busy coordinator.
        time.sleep(0.2)
        response = _get(urllib.request.Request(
            response["nextUri"], headers={"X-Trino-User": USER}))


def _get(request, attempts=4):
    """Retried, because the one failure seen in rehearsal was a DNS blip between the
    laptop and the cluster, and a demo that dies on a transient resolver error looks
    exactly like a demo whose pipeline lost the data."""
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(request, context=_CTX) as connection:
                return json.load(connection)
        except urllib.error.URLError:
            if attempt == attempts - 1:
                raise
            time.sleep(2 ** attempt)


def main():
    sql = " ".join(sys.argv[1:]) if len(sys.argv) > 1 else sys.stdin.read()
    for row in query(sql):
        print("\t".join("" if value is None else str(value) for value in row))


if __name__ == "__main__":
    main()
