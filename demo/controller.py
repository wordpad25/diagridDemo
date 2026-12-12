"""Live view and fault harness. This process survives both worker crashes."""

import json
import logging
import os
import subprocess
import sys
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import timezone
from pathlib import Path
from urllib.parse import quote, urlencode

import uvicorn
from dapr.ext.workflow import DaprWorkflowClient
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from demo import telemetry
from demo.cascade import fail_target
from demo.migration import apply_capacity_failure
from demo.store import Store, event
from demo.topology import empty_graph

LOG = logging.getLogger(__name__)
TERMINAL = {"completed", "failed", "blocked"}
STATIC = Path(__file__).with_name("static")
FIRST_CRASH_REQUESTS = 300
ROLLBACK_CRASH_DELAY = 3
RESTART_DELAY = 6


class Launch(BaseModel):
    variant: bool = False
    automatic: bool = True


class Demo:
    def __init__(self):
        self.lock = threading.RLock()
        self.store = Store()
        self.client = DaprWorkflowClient()
        self.instance = None
        self.worker = None
        self.boot = None
        self.stop = threading.Event()
        self.local = os.getenv("DEMO_ENGINE") == "local"
        self.project = os.getenv("DEMO_DIAGRID_PROJECT", "migration-demo")
        self.app_id = os.getenv("DEMO_DIAGRID_APP_ID", "migration-graph-worker")
        self.cascade = os.getenv("DEMO_SCENARIO", "graph") == "graph"
        self.trace_attempted = set()

    def launch_worker(self):
        self.boot = uuid.uuid4().hex[:8]
        self.worker = subprocess.Popen(
            [sys.executable, "-m", "demo.workflow"],
            env={**os.environ, "DEMO_BOOT_ID": self.boot},
        )

    def worker_online(self):
        return self.worker is not None and self.worker.poll() is None

    def state(self):
        result = self.store.read(self.instance)
        if self.cascade and "graph" not in result:
            result.update(graph=empty_graph(), phase="ready", blocked_count=0, rollback_count=0)
        result["worker"] = "online" if self.worker_online() else "offline"
        result["boot"] = self.boot
        result["engine"] = "Local Dapr" if self.local else "Diagrid Cloud"
        if not self.local and self.instance:
            app_id = quote(self.app_id, safe="")
            instance = quote(self.instance, safe="")
            query = urlencode({"project": self.project})
            prefix = f"https://catalyst.diagrid.io/workflows/{app_id}/{instance}"
            result["console_url"] = f"{prefix}?{query}"
            if self.cascade:
                children = [("Shared foundation", "foundation"), ("Target staging", "target")]
                if result.get("phase") in {"rollback", "rebuilding", "verifying", "completed"}:
                    children.append(("Selective rollback", "rollback"))
                if result.get("phase") in {"rebuilding", "verifying", "completed"}:
                    children.append(("Replacement build", "replacement"))
                result["child_links"] = [
                    {"label": label, "url": f"{prefix}-{suffix}?{query}"} for label, suffix in children
                ]
        return result

    def start(self, variant, automatic):
        with self.lock:
            if self.instance and self.state()["status"] not in TERMINAL:
                raise HTTPException(409, "The existing run is still active.")
            if not self.worker_online():
                self.launch_worker()
            instance = f"orders-{uuid.uuid4().hex[:10]}"
            self.store.create(instance, variant, graph=self.cascade,
                              automatic=automatic and self.cascade)
            self.instance = instance
        try:
            workflow = "migrate_orders_tree" if self.cascade else "migrate_orders"
            self.client.schedule_new_workflow(workflow, instance_id=instance)
        except Exception as exc:
            LOG.warning("Workflow start response was inconclusive: %s", type(exc).__name__)
            with self.store.update(instance) as (state, _):
                state["error"] = "The workflow start response was unavailable. Checking this run ID."
            return self.state()
        return self.state()

    def crash(self):
        with self.lock:
            if not self.instance or not self.worker_online():
                raise HTTPException(409, "There is no active worker to interrupt.")
            with self.store.update(self.instance) as (state, _):
                gate = state["gate"]
                if gate not in {"observe", "remove-test-route"}:
                    raise HTTPException(409, "The worker has not reached a crash point.")
                self.worker.kill()
                self.worker.wait(timeout=5)
                state["crashes"].append(gate)
                state["gate"] = None
                reason = ("Staging is recorded. The next worker will observe the changed regions."
                          if gate == "observe" else "The route is gone. Diagrid has not received its result.")
                if state.get("automatic"):
                    number = state["metrics"]["request_count"]
                    reason = f"Injected worker preemption at request {number}. {reason}"
                event(state, "Worker crashed", reason, "crash")
                if gate == "observe":
                    (fail_target if self.cascade else apply_capacity_failure)(state)
            return self.state()

    def restart(self):
        with self.lock:
            if not self.instance or self.worker_online():
                raise HTTPException(409, "The worker is already online or there is no run.")
            self.launch_worker()
            with self.store.update(self.instance) as (state, _):
                event(state, "Worker restarted", "The worker rejoined the same workflow execution.", "restart")
            return self.state()

    def tick_loop(self):
        while not self.stop.wait(0.7):
            instance = self.instance
            if instance and self.store.read(instance)["status"] not in TERMINAL:
                try:
                    self.store.tick(instance)
                except Exception:
                    LOG.exception("Simulator tick failed")

    def auto_fault_loop(self):
        previous = None
        since = 0.0
        while not self.stop.wait(0.2):
            try:
                with self.lock:
                    if not self.instance:
                        continue
                    state = self.store.read(self.instance)
                    if not state.get("automatic") or state["status"] in TERMINAL:
                        continue
                    gate = state["gate"]
                    online = self.worker_online()
                    checkpoint = (self.instance, self.boot, gate, online)
                    now = time.monotonic()
                    if checkpoint != previous:
                        previous, since = checkpoint, now
                    elapsed = now - since
                    if not online:
                        if elapsed >= RESTART_DELAY:
                            self.restart()
                    elif gate == "observe" and state["metrics"]["request_count"] >= FIRST_CRASH_REQUESTS:
                        self.crash()
                    elif gate == "remove-test-route" and elapsed >= ROLLBACK_CRASH_DELAY:
                        self.crash()
            except Exception:
                LOG.exception("Automatic fault harness failed")

    def status_loop(self):
        while not self.stop.wait(1):
            instance = self.instance
            if not instance:
                continue
            try:
                current = self.store.read(instance)
                self.queue_trace(instance, current)
                if current["status"] in TERMINAL:
                    continue
                engine = self.client.get_workflow_state(instance)
                if engine is not None:
                    self.record_status(instance, engine)
            except Exception as exc:
                LOG.warning("Status temporarily unavailable: %s", type(exc).__name__)

    def record_status(self, instance, engine):
        status = engine.runtime_status.name.lower()
        result = json.loads(engine.serialized_output) if engine.serialized_output else None
        with self.store.update(instance) as (state, _):
            created_at = engine.created_at
            if not state["created_at"] and status != "pending" and created_at and created_at.year > 1970:
                if created_at.tzinfo is None:
                    created_at = created_at.replace(tzinfo=timezone.utc)
                state["created_at"] = created_at.isoformat()
            state["engine_status"] = status
            state["error"] = None
            if status == "completed":
                state["status"] = "completed" if result and result["completed"] else "blocked"
            elif status in {"failed", "terminated"}:
                state["status"] = "failed"
                details = engine.failure_details
                state["error"] = getattr(details, "message", None) or "The workflow engine reported a failure."
            else:
                state["status"] = "pending" if status == "pending" else "running"

    def queue_trace(self, instance, state):
        if not state["plan"] or not telemetry.enabled() or instance in self.trace_attempted:
            return
        self.trace_attempted.add(instance)

        def publish():
            try:
                trace_id = telemetry.send_plan(instance, state["plan"])
                with self.store.update(instance) as (saved, _):
                    url = os.getenv("NASIKO_TRACE_URL")
                    saved["trace_url"] = url.replace("{trace_id}", trace_id) if url else None
            except Exception as exc:
                LOG.warning("Optional trace export failed: %s", type(exc).__name__)

        threading.Thread(target=publish, daemon=True).start()

    def shutdown(self):
        self.stop.set()
        if self.worker_online():
            self.worker.terminate()
            self.worker.wait(timeout=5)


def make_app():
    @asynccontextmanager
    async def lifespan(app):
        demo = Demo()
        app.state.demo = demo
        demo.launch_worker()
        loops = (demo.status_loop, demo.auto_fault_loop) if demo.cascade else (demo.tick_loop, demo.status_loop)
        for loop in loops:
            threading.Thread(target=loop, daemon=True).start()
        try:
            yield
        finally:
            demo.shutdown()

    app = FastAPI(lifespan=lifespan)
    app.mount("/static", StaticFiles(directory=STATIC, check_dir=False), name="static")

    @app.get("/")
    def index():
        return FileResponse(STATIC / "index.html")

    @app.get("/api/state")
    def get_state():
        return app.state.demo.state()

    @app.post("/api/probe")
    def probe():
        demo = app.state.demo
        result = demo.store.probe(demo.instance)
        return JSONResponse(result, status_code=result["status"], headers={"Cache-Control": "no-store"})

    @app.post("/api/start")
    def start(options: Launch):
        return app.state.demo.start(options.variant, options.automatic)

    @app.post("/api/crash")
    def crash():
        return app.state.demo.crash()

    @app.post("/api/restart")
    def restart():
        return app.state.demo.restart()

    return app


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    uvicorn.run(make_app(), host="127.0.0.1", port=int(os.getenv("DEMO_PORT", "8765")))
