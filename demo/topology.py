"""The migration dependency graph and its isolated recovery route."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Node:
    label: str
    lane: str
    level: int
    kind: str
    needs: tuple[str, ...] = ()


NODES = {
    "inventory": Node("Inventory orders stack", "Shared", 0, "stage"),
    "health": Node("Check live traffic", "Shared", 1, "stage", ("inventory",)),
    "snapshot": Node("Capture portable snapshot", "Shared", 1, "stage", ("inventory",)),
    "source-log": Node("Retain source write log", "Shared", 1, "stage", ("inventory",)),
    "target-network": Node("Prepare Target network", "Target", 1, "stage", ("inventory",)),
    "target-canary": Node("Stage Target orders API", "Target", 2, "stage", ("target-network", "health")),
    "target-replica": Node("Provision Target replica", "Target", 2, "stage", ("target-network", "snapshot")),
    "shadow-reader": Node("Deploy shadow reader", "Target", 3, "stage", ("target-replica",)),
    "shadow-index": Node("Build shadow index", "Target", 3, "stage", ("target-replica",)),
    "replica-lag": Node("Verify replica lag", "Target", 3, "original", ("target-replica", "source-log")),
    "dry-run-report": Node("Prepare dry-run probe", "Target", 4, "stage", ("shadow-reader", "shadow-index")),
    "shadow-audit": Node("Stage audit sink", "Target", 4, "stage", ("shadow-index",)),
    "order-audit": Node("Audit acknowledged orders", "Target", 4, "original", ("replica-lag",)),
    "test-route": Node("Publish test route", "Target", 5, "stage", ("dry-run-report",)),
    "replay-probe": Node("Validate shadow traffic", "Target", 5, "original", ("dry-run-report", "shadow-audit")),
    "target-promotion": Node("Promote Target database", "Target", 6, "original", ("order-audit", "replay-probe", "test-route")),
    "target-cutover": Node("Shift all live traffic", "Target", 7, "original", ("target-promotion", "target-canary")),
    "retire-source": Node("Retire Source write leader", "Target", 8, "original", ("target-cutover",)),
    "recovery-network": Node("Provision recovery network", "Recovery", 1, "recovery", ("inventory",)),
    "recovery-db": Node("Seed replacement database", "Recovery", 2, "recovery", ("recovery-network", "snapshot")),
    "recovery-api": Node("Warm replacement orders API", "Recovery", 2, "recovery", ("recovery-network", "health")),
    "replay-log": Node("Catch up acknowledged writes", "Recovery", 3, "recovery", ("recovery-db", "source-log")),
    "capacity-check": Node("Verify full request capacity", "Recovery", 3, "recovery", ("recovery-api",)),
    "recovery-audit": Node("Reconcile order IDs", "Recovery", 4, "recovery", ("replay-log", "capacity-check")),
    "recovery-switch": Node("Switch live traffic", "Recovery", 5, "recovery", ("recovery-audit",)),
    "drain-canary": Node("Drain temporary Target API", "Recovery", 6, "recovery", ("recovery-switch", "target-canary")),
}


def empty_graph():
    return {
        "nodes": [
            {"id": identifier, "label": node.label, "lane": node.lane, "level": node.level,
             "kind": node.kind, "status": "queued", "ran": False}
            for identifier, node in NODES.items()
        ],
        "edges": [
            {"from": prerequisite, "to": identifier}
            for identifier, node in NODES.items() for prerequisite in node.needs
        ],
    }


def waves(lane, kind):
    groups = {}
    for identifier, node in NODES.items():
        if node.lane == lane and node.kind == kind:
            groups.setdefault(node.level, []).append(identifier)
    return [groups[level] for level in sorted(groups)]
