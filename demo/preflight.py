"""Nested read-only preflight workflows for the Diagrid execution tree."""

from dapr.ext.workflow import when_all

from demo.store import Store


def inspect_regions(state, _):
    demand = state["metrics"]["offered"]
    allocations = {region["name"]: region["traffic"] for region in state["regions"]}
    if sum(allocations.values()) != demand:
        raise RuntimeError("Routing does not cover all demand slots")
    return allocations


def inspect_source_capacity(state, _):
    source = next(region for region in state["regions"] if region["name"] == "Source")
    if source["capacity"] < source["traffic"]:
        raise RuntimeError("Source cannot carry its current allocation")
    return {"capacity": source["capacity"], "current_allocation": source["traffic"]}


def inspect_target_ingress(state, _):
    target = next(region for region in state["regions"] if region["name"] == "Target")
    canary = state["metrics"]["offered"] // 2
    if target["capacity"] < canary or not target["database"]:
        raise RuntimeError("Target cannot stage the initial canary")
    return {"api_capacity": target["capacity"], "planned_canary": canary}


def inspect_recovery_regions(state, _):
    regions = [
        region["name"] for region in state["regions"]
        if region["name"] != "Target" and region["eligible"] and region["database"]
        and region["capacity"] >= state["metrics"]["offered"]
    ]
    return {"eligible_regions": regions}


def locate_write_leader(state, _):
    leader = next(region for region in state["regions"] if region["name"] == state["leader"])
    if not leader["database"]:
        raise RuntimeError("The write leader has no database")
    return {"leader": leader["name"]}


def count_acknowledged_orders(state, conn):
    count = conn.execute("SELECT COUNT(*) FROM orders WHERE run = ?", (state["id"],)).fetchone()[0]
    if count != state["metrics"]["orders"]:
        raise RuntimeError("Acknowledged order count disagrees with the ledger")
    return {"acknowledged_orders": count}


def check_snapshot_boundary(state, conn):
    boundary = conn.execute(
        "SELECT COALESCE(MAX(id), 0) FROM copies WHERE run = ? AND region = ?",
        (state["id"], state["leader"]),
    ).fetchone()[0]
    if boundary != state["metrics"]["orders"]:
        raise RuntimeError("Source copy has not caught up to the order ledger")
    return {"snapshot_high_water_mark": boundary}


def check_snapshot_reuse(state, _):
    return check_join(state, "recovery-db", {"snapshot", "recovery-network"})


def check_join(state, node, expected):
    inputs = {edge["from"] for edge in state["graph"]["edges"] if edge["to"] == node}
    if inputs != expected:
        raise RuntimeError(f"Unexpected prerequisites for {node}")
    return {"step": node, "prerequisites": sorted(inputs)}


def verify_dependency_order(state, _):
    levels = {node["id"]: node["level"] for node in state["graph"]["nodes"]}
    edges = state["graph"]["edges"]
    if any(levels[edge["from"]] >= levels[edge["to"]] for edge in edges):
        raise RuntimeError("The graph contains a backward prerequisite")
    return {"nodes": len(levels), "edges": len(edges)}


def inspect_target_join(state, _):
    return check_join(state, "target-cutover", {"target-promotion", "target-canary"})


def inspect_recovery_join(state, _):
    return check_join(state, "recovery-audit", {"replay-log", "capacity-check"})


def check_canary_isolation(state, _):
    edges = state["graph"]["edges"]
    downstream = {"target-replica"}
    frontier = downstream.copy()
    while frontier:
        frontier = {edge["to"] for edge in edges if edge["from"] in frontier} - downstream
        downstream.update(frontier)
    if "target-canary" in downstream:
        raise RuntimeError("Canary shares the Target replica failure domain")
    return {"independent_canary": True, "replica_dependents": len(downstream) - 1}


GROUPS = {
    "Traffic_Preflight": {
        "Check_Live_Routing": (inspect_regions, inspect_source_capacity),
        "Check_Target_And_Alternate": (inspect_target_ingress, inspect_recovery_regions),
    },
    "Data_Preflight": {
        "Inspect_Write_Path": (locate_write_leader, count_acknowledged_orders),
        "Inspect_Snapshot_Readiness": (check_snapshot_boundary, check_snapshot_reuse),
    },
    "Dependency_Preflight": {
        "Validate_Original_Dependencies": (verify_dependency_order, inspect_target_join),
        "Validate_Recovery_Dependencies": (inspect_recovery_join, check_canary_isolation),
    },
}


def diagnostic(check):
    def execute(ctx, instance):
        store = Store()
        with store.connect() as conn:
            conn.execute("BEGIN")
            return check(store.load(conn, instance), conn)

    return execute


def check_group(checks):
    def workflow(ctx, instance):
        tasks = [ctx.call_activity(check.__name__, input=instance) for check in checks]
        return (yield when_all(tasks))

    return workflow


def check_area(groups):
    def workflow(ctx, instance):
        tasks = [
            ctx.call_child_workflow(name, input=instance, instance_id=f"{ctx.instance_id}-{name.lower().replace('_', '-')}")
            for name in groups
        ]
        return (yield when_all(tasks))

    return workflow


def run_preflight(ctx, instance):
    return when_all([
        ctx.call_child_workflow(name, input=instance, instance_id=f"{ctx.instance_id}-{name.lower().replace('_', '-')}")
        for name in GROUPS
    ])


def register(runtime):
    for area, groups in GROUPS.items():
        runtime.register_workflow(check_area(groups), name=area)
        for group, checks in groups.items():
            runtime.register_workflow(check_group(checks), name=group)
            for check in checks:
                runtime.register_activity(diagnostic(check), name=check.__name__)
