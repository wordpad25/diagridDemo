"""Operations and planning for the simulated migration."""

import os
import time

import relate

from demo.store import Store, data_dir, event


def stage(state, _):
    for region in state["regions"]:
        region["traffic"] = 50 if region["name"] in {"Source", "Target"} else 0
    if state["snapshot_end"] is None:
        state["snapshot_end"] = state["metrics"]["orders"]
    state["assets"] += [
        {"id": "target-api", "label": "Target orders API", "region": "Target", "status": "live"},
        {"id": "target-replica", "label": "Target replica", "region": "Target", "status": "staged"},
        {"id": "shadow-reader", "label": "Shadow reader", "region": "Target", "status": "staged"},
        {"id": "test-route", "label": "Test route", "region": "Target", "status": "staged"},
        {"id": "snapshot", "label": "Portable snapshot", "region": "Shared", "status": "preserved"},
        {"id": "source-log", "label": "Source write log", "region": "Shared", "status": "preserved"},
    ]
    state["edges"] += [
        {"resource": "target-api", "dependency": "source-db"},
        {"resource": "shadow-reader", "dependency": "target-replica"},
        {"resource": "test-route", "dependency": "shadow-reader"},
    ]
    event(state, "Target staging complete", "Source and Target each serve 50 requests. Source still owns writes.", "success")
    return {"staged": True}


def apply_capacity_failure(state):
    for region in state["regions"]:
        if region["name"] == "Source":
            region["capacity"] = 50
        if region["name"] == "Target":
            region["database"] = False
    asset(state, "target-replica")["status"] = "invalidated"
    event(state, "Capacity changed", "Target lost database capacity. Source can only serve 50 requests.", "failure")


def asset(state, identifier):
    return next(item for item in state["assets"] if item["id"] == identifier)


def dependency_order(state):
    graph_path = data_dir() / "graphs" / f"{state['id']}.rl"
    graph_path.parent.mkdir(exist_ok=True)
    graph = relate.connect(str(graph_path))
    try:
        graph.execute("MATCH (resource:Resource) DETACH DELETE resource")
        for item in state["assets"]:
            if item["status"] != "removed":
                graph.execute("CREATE (:Resource {id: $id})", {"id": item["id"]})
        for edge in state["edges"]:
            graph.execute(
                "MATCH (r:Resource {id: $resource}), (d:Resource {id: $dependency}) "
                "CREATE (r)-[:NEEDS]->(d)",
                edge,
            )
        rows = graph.execute(
            "MATCH path = (r:Resource)-[:NEEDS*1..]->(d:Resource {id: 'target-replica'}) "
            "RETURN r.id AS id, max(length(path)) AS depth ORDER BY depth DESC, id"
        )
        return [row["id"] for row in rows] + ["target-replica"]
    finally:
        graph.close()


def derive_plan(observation):
    offered = observation["metrics"]["offered"]
    regions = {region["name"]: region for region in observation["regions"]}
    target = regions["Target"]
    source = regions["Source"]
    if target["database"] or source["capacity"] >= offered:
        return {
            "destination": None, "revision": "1", "rollback": [], "preserve": [],
            "reasons": ["The injected capacity loss is not present. Current traffic remains in place."],
            "blocked": True,
        }

    candidates = [
        region for region in regions.values()
        if region["eligible"] and region["database"] and region["capacity"] >= offered
    ]
    selected = min(candidates, default=None, key=lambda region: (-region.get("reusable_assets", 0), region["name"]))
    reasons = [
        "Target cannot host the orders database.",
        f"Source can serve only {source['capacity']} of {offered} requests.",
    ]
    if selected:
        reasons.append(f"{selected['name']} has a database tier and capacity for all {offered} requests.")
    else:
        reasons.append("No eligible region has both database and API capacity.")
    return {
        "destination": selected["name"] if selected else None, "revision": "1",
        "rollback": dependency_order(observation) if selected else [],
        "preserve": ["target-api", "snapshot", "source-log"],
        "reasons": reasons, "blocked": selected is None,
    }


def register_plan(state, plan):
    state["plan"] = plan
    headline = "Migration blocked" if plan["blocked"] else f"Revised plan: {plan['destination']}"
    event(state, headline, " ".join(plan["reasons"]), "failure" if plan["blocked"] else "plan")


def remove(state, resource):
    if any(
        edge["dependency"] == resource and asset(state, edge["resource"])["status"] != "removed"
        for edge in state["edges"]
    ):
        raise RuntimeError(f"{resource} still has a dependent")
    node = asset(state, resource)
    node["status"] = "removed"
    event(state, f"{node['label']} removed", "Live orders traffic remains on Source and Target.", "rollback")
    return {"removed": resource}


def seed(state, conn, destination):
    conn.execute(
        "INSERT OR IGNORE INTO copies SELECT run, ?, id FROM orders WHERE run = ? AND id <= ?",
        (destination, state["id"], state["snapshot_end"]),
    )
    state["metrics"]["replicated"] = state["snapshot_end"]
    event(state, f"{destination} seeded", "Reused the portable snapshot without recreating completed work.", "success")
    return {"destination": destination}


def cutover(state, conn, destination, *, drain_target=True):
    region = next(item for item in state["regions"] if item["name"] == destination)
    if not region["database"] or region["capacity"] < state["metrics"]["offered"]:
        event(state, "Cutover blocked", f"{destination} cannot take all live traffic.", "failure")
        return {"completed": False, "reason": "Destination lacks capacity"}
    instance = state["id"]
    conn.execute(
        "INSERT OR IGNORE INTO copies SELECT run, ?, id FROM orders WHERE run = ?", (destination, instance)
    )
    count = conn.execute("SELECT COUNT(*) FROM copies WHERE run = ? AND region = ?", (instance, destination)).fetchone()[0]
    if count != state["metrics"]["orders"]:
        raise RuntimeError("Destination is missing acknowledged orders")
    state["metrics"]["replicated"] = count
    state["leader"] = destination
    for item in state["regions"]:
        item["traffic"] = 100 if item["name"] == destination else 0
    if drain_target:
        asset(state, "target-api")["status"] = "drained"
    state["assets"] += [
        {"id": "destination-db", "label": f"{destination} database", "region": destination, "status": "live"},
        {"id": "destination-api", "label": f"{destination} orders API", "region": destination, "status": "live"},
    ]
    state["edges"].append({"resource": "destination-api", "dependency": "destination-db"})
    event(state, f"{destination} serving all traffic", f"{count} acknowledged orders reconciled at cutover.", "success")
    return {"completed": True, "destination": destination, "orders_reconciled": count}


def wait_at_gate(instance, name):
    store = Store()
    with store.update(instance) as (state, _):
        if name in state["crashes"]:
            return
        state["gate"] = name
    while True:
        time.sleep(0.15)
