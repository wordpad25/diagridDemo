"""Durable simulator state, independent of any workflow worker process."""

import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from demo.topology import empty_graph


def now():
    return datetime.now(timezone.utc).isoformat()


def data_dir():
    return Path(os.getenv("DEMO_DATA_DIR", ".demo")).resolve()


def event(state, title, detail, kind="info"):
    state["events"].append({"time": now(), "title": title, "detail": detail, "kind": kind})


def initial(instance=None, variant=False):
    regions = [
        {"name": "Source", "capacity": 100, "database": True, "traffic": 100, "eligible": False},
        {"name": "Target", "capacity": 100, "database": True, "traffic": 0, "eligible": True},
        {"name": "Alternate", "capacity": 100, "database": not variant, "traffic": 0, "eligible": True},
    ]
    if variant:
        regions.append({"name": "Spare", "capacity": 125, "database": True, "traffic": 0, "eligible": True})
    return {
        "id": instance, "created_at": None, "status": "pending" if instance else "ready",
        "gate": None, "crashes": [], "plan": None, "events": [], "regions": regions,
        "assets": [
            {"id": "source-db", "label": "Source database", "region": "Source", "status": "live"},
            {"id": "source-api", "label": "Source orders API", "region": "Source", "status": "live"},
        ],
        "edges": [{"resource": "source-api", "dependency": "source-db"}],
        "metrics": {"offered": 100, "served": 100, "failed": 0, "ticks": 0,
                    "request_count": 0, "accepted": 0, "latest_status": None,
                    "orders": 0, "replicated": 0, "attempts": 0, "effects": 0},
        "leader": "Source", "snapshot_end": None, "console_url": "https://catalyst.diagrid.io/",
        "trace_url": None, "error": None,
    }


class Store:
    def __init__(self):
        root = data_dir()
        root.mkdir(parents=True, exist_ok=True)
        self.path = root / "simulator.sqlite3"
        with self.connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY, state TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS effects (
                    run TEXT, revision TEXT, operation TEXT, result TEXT NOT NULL,
                    PRIMARY KEY (run, revision, operation)
                );
                CREATE TABLE IF NOT EXISTS attempts (
                    run TEXT, revision TEXT, operation TEXT, boot TEXT, at TEXT
                );
                CREATE TABLE IF NOT EXISTS orders (
                    run TEXT, id INTEGER, region TEXT, PRIMARY KEY (run, id)
                );
                CREATE TABLE IF NOT EXISTS copies (
                    run TEXT, region TEXT, id INTEGER, PRIMARY KEY (run, region, id)
                );
            """)

    @contextmanager
    def connect(self):
        conn = sqlite3.connect(self.path, isolation_level=None, timeout=15)
        try:
            yield conn
        finally:
            conn.close()

    def create(self, instance, variant, *, graph=False, automatic=False):
        state = initial(instance, variant)
        if graph:
            state.update(graph=empty_graph(), phase="ready", blocked_count=0,
                         rollback_count=0, automatic=automatic)
        with self.connect() as conn:
            conn.execute("INSERT INTO runs VALUES (?, ?)", (instance, json.dumps(state)))

    def read(self, instance):
        if instance is None:
            return initial()
        with self.connect() as conn:
            return self.load(conn, instance)

    @staticmethod
    def load(conn, instance):
        row = conn.execute("SELECT state FROM runs WHERE id = ?", (instance,)).fetchone()
        if row is None:
            raise LookupError(instance)
        return json.loads(row[0])

    @contextmanager
    def update(self, instance):
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                state = self.load(conn, instance)
                yield state, conn
                conn.execute("UPDATE runs SET state = ? WHERE id = ?", (json.dumps(state), instance))
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def tick(self, instance):
        with self.update(instance) as (state, conn):
            metrics = state["metrics"]
            served = min(100, sum(min(region["traffic"], region["capacity"]) for region in state["regions"]))
            metrics["served"] = served
            metrics["ticks"] += 1
            metrics["failed"] += 100 - served
            if served:
                self.record_order(state, conn)

    @staticmethod
    def record_order(state, conn):
        instance = state["id"]
        leader = state["leader"]
        metrics = state["metrics"]
        identifier = metrics["orders"] + 1
        conn.execute("INSERT INTO orders VALUES (?, ?, ?)", (instance, identifier, leader))
        conn.execute("INSERT INTO copies VALUES (?, ?, ?)", (instance, leader, identifier))
        metrics["orders"] = identifier
        if leader != "Source":
            metrics["replicated"] += 1
        return identifier

    def probe(self, instance):
        if instance is None:
            return {"run_id": None, "region": "Source", "request_number": None, "status": 200}
        with self.update(instance) as (state, conn):
            metrics = state["metrics"]
            number = metrics.get("request_count", 0) + 1
            # Cycle through all 100 routing slots, interleaving healthy and saturated routes.
            slot = ((number - 1) * 37) % metrics["offered"]
            region = None
            for candidate in state["regions"]:
                if slot < candidate["traffic"]:
                    region = candidate
                    break
                slot -= candidate["traffic"]
            accepted = region is not None and slot < region["capacity"]
            code = 200 if accepted else 503
            result = {"run_id": instance, "region": region["name"] if region else None,
                      "request_number": number, "status": code}
            metrics["request_count"] = number
            metrics["latest_status"] = code
            if accepted:
                metrics["accepted"] = metrics.get("accepted", 0) + 1
                result["order_id"] = self.record_order(state, conn)
            else:
                metrics["failed"] += 1
            return result

    def effect(self, instance, revision, operation, boot, apply):
        key = (instance, revision, operation)
        with self.update(instance) as (state, conn):
            conn.execute("INSERT INTO attempts VALUES (?, ?, ?, ?, ?)", (*key, boot, now()))
            prior = conn.execute(
                "SELECT result FROM effects WHERE run = ? AND revision = ? AND operation = ?", key
            ).fetchone()
            if operation == "remove-test-route":
                state["metrics"]["attempts"] += 1
            if prior is not None:
                if operation == "remove-test-route":
                    event(state, "Route removal retried", "The original receipt was reused. No second removal.", "retry")
                return json.loads(prior[0])
            result = apply(state, conn)
            if operation == "remove-test-route":
                state["metrics"]["effects"] += 1
            conn.execute("INSERT INTO effects VALUES (?, ?, ?, ?)", (*key, json.dumps(result)))
            return result
