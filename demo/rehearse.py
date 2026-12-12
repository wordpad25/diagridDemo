"""Exercise both crash boundaries against the running demo harness."""

import argparse
import json
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def rehearse(base_url, variant):
    def request(path, payload=None):
        data = None if payload is None else json.dumps(payload).encode()
        headers = {"Content-Type": "application/json"} if data is not None else {}
        with urlopen(Request(base_url + path, data, headers), timeout=30) as response:
            return json.load(response)

    def wait_for(predicate):
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            state = request("/api/state")
            if state["status"] in {"failed", "blocked"}:
                raise RuntimeError(state["error"] or state["status"])
            if predicate(state):
                return state
            time.sleep(0.5)
        raise TimeoutError(f"Timed out waiting for checkpoint. Last state: {state}")

    def probes(count):
        replies = []
        for _ in range(count):
            try:
                result = request("/api/probe", {})
                assert result["status"] == 200
            except HTTPError as error:
                if error.code != 503:
                    raise
                with error:
                    result = json.load(error)
                assert result["status"] == 503
            assert result["run_id"] == instance
            replies.append(result)
        return replies

    started = request("/api/start", {"variant": variant, "automatic": False})
    instance = started["id"]
    print(f"Started {instance} on {started['engine']}", flush=True)
    before = wait_for(lambda state: state["gate"] == "observe" and state["created_at"])
    assert any(item["title"] == "Target staging complete" for item in before["events"])
    graph_run = bool(before.get("graph"))
    if graph_run:
        assert all(item["status"] == 200 for item in probes(12))
    print(f"Staging recorded on worker {before['boot']}", flush=True)
    stopped = request("/api/crash", {})
    assert stopped["worker"] == "offline" and stopped["id"] == instance
    if graph_run:
        assert stopped["blocked_count"] >= 8
        target = {node["id"]: node["status"] for node in stopped["graph"]["nodes"]}
        assert target["target-replica"] == "failed" and target["target-cutover"] == "blocked"
        impaired = probes(24)
        assert {item["status"] for item in impaired} == {200, 503}
        assert all(
            item["region"] == "Target" and "order_id" not in item
            for item in impaired if item["status"] == 503
        )
        print(f"{stopped['blocked_count']} dependent steps blocked", flush=True)
        print("Browser-facing endpoint returned both 200 and 503 while the worker was offline.", flush=True)
    request("/api/restart", {})
    if graph_run:
        blocked = wait_for(lambda state: state.get("phase") == "blocked")
        assert blocked["worker"] == "online" and blocked["plan"] is None
        assert blocked["id"] == instance and blocked["blocked_count"] == stopped["blocked_count"]
        assert any(item["status"] == 503 for item in probes(12))
        print("Worker online. Migration still blocked.", flush=True)

    committed = wait_for(lambda state: state["gate"] == "remove-test-route")
    assert committed["id"] == instance and committed["created_at"] == before["created_at"]
    assert committed["boot"] != before["boot"]
    assert committed["metrics"]["attempts"] == committed["metrics"]["effects"] == 1
    assert {item["id"]: item["status"] for item in committed["assets"]}["test-route"] == "removed"
    print(f"Route removed before acknowledgment on worker {committed['boot']}", flush=True)
    stopped = request("/api/crash", {})
    assert stopped["worker"] == "offline" and stopped["id"] == instance
    request("/api/restart", {})

    done = wait_for(lambda state: state["status"] == "completed")
    assert done["id"] == instance and done["created_at"] == before["created_at"]
    assert done["boot"] not in {before["boot"], committed["boot"]}
    assert sum(item["title"] == "Target staging complete" for item in done["events"]) == 1
    assert sum(item["kind"] == "plan" for item in done["events"]) == 1
    if graph_run:
        rollback = done["plan"]["rollback"]
        assert len(rollback) >= 5 and rollback[0] == "test-route" and rollback[-1] == "target-replica"
        assert done["rollback_count"] == len(rollback) and len(done["child_links"]) == 4
        graph = {node["id"]: node["status"] for node in done["graph"]["nodes"]}
        assert all(graph[key] == "rolled_back" for key in rollback)
        assert graph["target-cutover"] == "blocked" and graph["recovery-switch"] == "completed"
        assert graph["snapshot"] == "preserved" and graph["source-log"] == "preserved"
        for edge in done["graph"]["edges"]:
            if edge["from"] in rollback and edge["to"] in rollback:
                assert rollback.index(edge["to"]) < rollback.index(edge["from"])
    else:
        assert done["plan"]["rollback"] == ["test-route", "shadow-reader", "target-replica"]
    assert done["plan"]["destination"] == ("Spare" if variant else "Alternate")
    if graph_run:
        restored = probes(12)
        assert all(item["status"] == 200 and item["region"] == done["plan"]["destination"] for item in restored)
        done = request("/api/state")
    metrics = done["metrics"]
    assert metrics["attempts"] == 2 and metrics["effects"] == 1
    if graph_run:
        assert metrics["latest_status"] == 200 and metrics["failed"] > 0
        assert metrics["accepted"] + metrics["failed"] == metrics["request_count"]
        assert metrics["accepted"] == metrics["orders"]
    else:
        assert metrics["served"] == metrics["offered"] == 100 and metrics["failed"] == 0
    assert metrics["orders"] > 0 and metrics["orders"] == metrics["replicated"]
    print(json.dumps({
        "engine": done["engine"], "instance_id": instance, "created_at": done["created_at"],
        "status": done["status"], "destination": done["plan"]["destination"],
        "blocked_count": done.get("blocked_count"), "rollback_count": done.get("rollback_count"),
        "worker_boots": [before["boot"], committed["boot"], done["boot"]], "metrics": metrics,
    }, indent=2))


if __name__ == "__main__":
    command = argparse.ArgumentParser()
    command.add_argument("--url", default="http://127.0.0.1:8765")
    command.add_argument("--variant", action="store_true")
    args = command.parse_args()
    rehearse(args.url.rstrip("/"), args.variant)
