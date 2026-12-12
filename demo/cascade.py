"""Simulated graph operations executed by real Diagrid activities."""

import os
import time

import relate

from demo.migration import apply_capacity_failure, seed, stage
from demo.store import Store, data_dir, event
from demo.topology import NODES


def node_map(state):
    return {node["id"]: node for node in state["graph"]["nodes"]}


def phase(instance, name, title, detail, kind="info"):
    with Store().update(instance) as (state, _):
        if state["phase"] != name:
            state["phase"] = name
            event(state, title, detail, kind)


def graph_descendants(state, failed):
    graph_path = data_dir() / "graphs" / (state["id"] + ".rl")
    graph_path.parent.mkdir(exist_ok=True)
    db = relate.connect(str(graph_path))
    try:
        db.execute("MATCH (n:Resource) DETACH DELETE n")
        for identifier in NODES:
            db.execute("CREATE (:Resource {id: $id})", {"id": identifier})
        for edge in state["graph"]["edges"]:
            db.execute(
                "MATCH (p:Resource {id: $parent}), (d:Resource {id: $dependent}) CREATE (p)-[:ENABLES]->(d)",
                {"parent": edge["from"], "dependent": edge["to"]},
            )
        rows = db.execute(
            "MATCH path = (p:Resource {id: $failed})-[:ENABLES*1..]->(d:Resource) "
            "RETURN d.id AS id, max(length(path)) AS distance ORDER BY distance DESC, id",
            {"failed": failed},
        )
        return [item["id"] for item in rows]
    finally:
        db.close()


def fail_target(state):
    apply_capacity_failure(state)
    target = next(region for region in state["regions"] if region["name"] == "Target")
    target["capacity"] = 35
    state["phase"] = "cascade"
    nodes = node_map(state)
    nodes["target-replica"]["status"] = "failed"
    descendants = graph_descendants(state, "target-replica")
    for identifier in descendants:
        nodes[identifier]["status"] = "blocked"
    state["blocked_count"] = len(descendants)
    state["plan"] = None
    event(state, "Target replica loses capacity",
          f"{len(descendants)} dependent steps are blocked, including promotion and full cutover.", "failure")
    event(state, "Target API saturated",
          "Target handles 35 of its 50 routing slots. Requests sent to the remaining slots return HTTP 503.",
          "failure")


def plan_recovery(state):
    nodes = node_map(state)
    offered = state["metrics"]["offered"]
    regions = {region["name"]: region for region in state["regions"]}
    if regions["Target"]["database"] or regions["Source"]["capacity"] >= offered:
        raise RuntimeError("Cannot demonstrate the cascade while either original route is viable")
    viable = [
        region for region in regions.values()
        if region["eligible"] and region["database"] and region["capacity"] >= offered
    ]
    destination = min(viable, key=lambda item: item["name"])["name"] if viable else None
    rollback = [identifier for identifier in graph_descendants(state, "target-replica") if nodes[identifier]["ran"]]
    rollback.append("target-replica")
    preserve = [
        identifier for identifier, node in nodes.items()
        if node["ran"] and identifier not in rollback
    ]
    for identifier in preserve:
        nodes[identifier]["status"] = "preserved"
    reasons = [
        "Target cannot promote a database.",
        f"Source can carry only {regions['Source']['capacity']} of {offered} requests.",
        f"{destination} can serve all {offered} requests." if destination else "No viable recovery region.",
    ]
    state["plan"] = {
        "destination": destination, "revision": "2", "rollback": rollback,
        "preserve": preserve, "reasons": reasons, "blocked": destination is None,
    }
    state["phase"] = "replanning"
    event(state, "Recovery plan recorded",
          f"Retire {len(rollback)} completed changes, keep {len(preserve)} healthy steps, and rebuild in {destination}."
          if destination else "No candidate meets capacity and database requirements.", "plan")
    return state["plan"]


def perform_node(instance, identifier, destination=None):
    store = Store()
    spec = NODES[identifier]
    with store.update(instance) as (state, _):
        nodes = node_map(state)
        if nodes[identifier]["status"] in {"completed", "preserved"}:
            return {"node": identifier}
        missing = [key for key in spec.needs if nodes[key]["status"] not in {"completed", "preserved"}]
        if missing:
            raise RuntimeError(f"{spec.label} is blocked by {', '.join(missing)}")
        nodes[identifier]["status"] = "running"
        event(state, spec.label, "Activity started.", "task")

    time.sleep(0.35)

    def apply(state, conn):
        nodes = node_map(state)
        if identifier == "snapshot":
            state["snapshot_end"] = state["metrics"]["orders"]
        elif identifier == "recovery-db":
            seed(state, conn, destination)
        elif identifier == "replay-log":
            conn.execute("INSERT OR IGNORE INTO copies SELECT run, ?, id FROM orders WHERE run = ?",
                         (destination, instance))
            state["replayed_through"] = state["metrics"]["orders"]
        elif identifier == "capacity-check":
            candidate = next(item for item in state["regions"] if item["name"] == destination)
            if not candidate["database"] or candidate["capacity"] < state["metrics"]["offered"]:
                raise RuntimeError(f"{destination} no longer meets capacity")
        elif identifier == "recovery-audit":
            expected = state["replayed_through"]
            count = conn.execute(
                "SELECT COUNT(*) FROM copies WHERE run = ? AND region = ? AND id <= ?",
                (instance, destination, expected),
            ).fetchone()[0]
            if count != expected:
                raise RuntimeError("Replacement is missing acknowledged orders from the replay")
        nodes[identifier]["status"] = "completed"
        nodes[identifier]["ran"] = True
        event(state, spec.label, "Activity completed.", "success")
        return {"node": identifier}

    return store.effect(instance, "2" if destination else "original", identifier, os.environ["DEMO_BOOT_ID"], apply)


def compensate(state, identifier):
    nodes = node_map(state)
    for edge in state["graph"]["edges"]:
        downstream = nodes[edge["to"]]
        if edge["from"] == identifier and downstream["ran"] and downstream["status"] != "rolled_back":
            raise RuntimeError(f"Cannot remove {identifier} before {downstream['id']}")
    nodes[identifier]["status"] = "rolled_back"
    for asset in state["assets"]:
        if asset["id"] == identifier:
            asset["status"] = "removed"
    state["rollback_count"] += 1
    event(state, f"Undone: {NODES[identifier].label}",
          "Removed after its affected dependents. The existing routes remain active.", "rollback")
    return {"removed": identifier}


def activate_canary(state, conn):
    result = stage(state, conn)
    state["phase"] = "awaiting-crash"
    return result
