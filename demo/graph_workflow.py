"""Durable branches, failure recovery, and compensation for the graph demo."""

import os
from datetime import timedelta

from dapr.ext.workflow import when_all
from dapr.ext.workflow._durabletask.task import TaskFailedError

from demo.cascade import activate_canary, compensate, node_map, perform_node, phase, plan_recovery
from demo.migration import cutover, wait_at_gate
from demo.preflight import register as register_preflight, run_preflight
from demo.store import Store, event
from demo.topology import NODES, waves


def name(identifier):
    return identifier.replace("-", "_")


def stage_activity(identifier):
    def activity(ctx, request):
        instance, destination = request
        return perform_node(instance, identifier, destination)

    return activity


def compensation_activity(identifier):
    def activity(ctx, request):
        instance, revision = request
        result = Store().effect(
            instance, revision, f"remove-{identifier}", os.environ["DEMO_BOOT_ID"],
            lambda state, _: compensate(state, identifier),
        )
        if identifier == "test-route":
            wait_at_gate(instance, "remove-test-route")
        return result

    return activity


def note_phase(ctx, request):
    instance, status, title, detail = request
    phase(instance, status, title, detail)


def publish_canary(ctx, instance):
    return Store().effect(instance, "original", "stage-target", os.environ["DEMO_BOOT_ID"], activate_canary)


def observe_after_staging(ctx, instance):
    wait_at_gate(instance, "observe")
    return Store().read(instance)["blocked_count"]


def validate_original_target(ctx, instance):
    state = Store().read(instance)
    target = next(region for region in state["regions"] if region["name"] == "Target")
    if not target["database"]:
        raise RuntimeError("Target database capacity unavailable. Promotion and downstream cutover cannot run.")
    return True


def reject_full_rollback(ctx, instance):
    state = Store().read(instance)
    source = next(region for region in state["regions"] if region["name"] == "Source")
    remaining = source["capacity"]
    offered = state["metrics"]["offered"]
    if remaining >= offered:
        raise RuntimeError("The demo fixture did not make a full rollback infeasible")
    phase(instance, "blocked", "Worker online. Migration still blocked.",
          f"Target cannot promote its database. Source can take only {remaining} of {offered} requests.", "failure")
    return {"capacity": remaining, "demand": offered}


def record_plan(ctx, instance):
    return Store().effect(
        instance, "2", "compute-revised-plan", os.environ["DEMO_BOOT_ID"],
        lambda state, _: plan_recovery(state),
    )


def finish_cutover(ctx, request):
    instance, destination = request

    def apply(state, conn):
        nodes = node_map(state)
        if nodes["recovery-audit"]["status"] != "completed":
            raise RuntimeError("Cannot switch traffic before reconciling the replacement")
        result = cutover(state, conn, destination, drain_target=False)
        if result["completed"]:
            nodes["recovery-switch"]["status"] = "completed"
            nodes["recovery-switch"]["ran"] = True
        return result

    return Store().effect(instance, "2", "switch-traffic", os.environ["DEMO_BOOT_ID"], apply)


def drain_temporary_api(ctx, instance):
    def apply(state, _):
        nodes = node_map(state)
        if nodes["recovery-switch"]["status"] != "completed":
            raise RuntimeError("Cannot drain the canary before successful cutover")
        for asset in state["assets"]:
            if asset["id"] == "target-api":
                asset["status"] = "drained"
        nodes["drain-canary"]["status"] = "completed"
        nodes["drain-canary"]["ran"] = True
        nodes["target-canary"]["status"] = "retired"
        state["phase"] = "completed"
        event(state, "Temporary canary drained", "All live requests now go to the rebuilt region.", "success")
        return True

    return Store().effect(instance, "2", "drain-canary", os.environ["DEMO_BOOT_ID"], apply)


def durable_pause(ctx, seconds):
    return ctx.create_timer(timedelta(seconds=seconds))


def execute_waves(ctx, groups, request):
    for wave in groups:
        work = [ctx.call_activity(name(identifier), input=request) for identifier in wave]
        yield when_all(work)
        yield durable_pause(ctx, 1)


def Shared_Foundation(ctx, instance):
    yield from execute_waves(ctx, waves("Shared", "stage"), [instance, None])
    return "Shared snapshot and write log available"


def Shared_Foundation_Tree(ctx, instance):
    request = [instance, None]
    yield ctx.call_activity(name("inventory"), input=request)
    yield run_preflight(ctx, instance)
    yield from execute_waves(ctx, [["health", "snapshot", "source-log"]], request)
    return "Traffic, data, and dependency preflight joined; shared assets available"


def Stage_Target_Branch(ctx, instance):
    yield from execute_waves(ctx, waves("Target", "stage"), [instance, None])
    return "Target canary and staging branch ready"


def Roll_Back_Affected_Branch(ctx, request):
    instance, plan = request
    for identifier in plan["rollback"]:
        yield ctx.call_activity(f"undo_{name(identifier)}", input=[instance, plan["revision"]])
        yield durable_pause(ctx, 1)
    return {"compensated": len(plan["rollback"])}


def Build_Replacement_Branch(ctx, request):
    groups = [[item for item in wave if item not in {"recovery-switch", "drain-canary"}]
              for wave in waves("Recovery", "recovery")]
    yield from execute_waves(ctx, [group for group in groups if group], request)
    return {"verified": request[1]}


def Restore_Replacement_Database(ctx, request):
    yield from execute_waves(ctx, [["recovery-db"], ["replay-log"]], request)
    return {"replayed_in": request[1]}


def Warm_Replacement_API(ctx, request):
    yield from execute_waves(ctx, [["recovery-api"], ["capacity-check"]], request)
    return {"capacity_verified_in": request[1]}


def Build_Replacement_Tree(ctx, request):
    yield ctx.call_activity(name("recovery-network"), input=request)
    yield when_all([
        ctx.call_child_workflow(Restore_Replacement_Database, input=request,
                                instance_id=f"{ctx.instance_id}-database"),
        ctx.call_child_workflow(Warm_Replacement_API, input=request,
                                instance_id=f"{ctx.instance_id}-api"),
    ])
    yield ctx.call_activity(name("recovery-audit"), input=request)
    return {"verified": request[1]}


def migrate_orders_graph(ctx, _):
    return (yield from run_graph(ctx, Shared_Foundation, Build_Replacement_Branch))


def migrate_orders_tree(ctx, _):
    return (yield from run_graph(ctx, Shared_Foundation_Tree, Build_Replacement_Tree))


def run_graph(ctx, foundation, replacement):
    instance = ctx.instance_id
    ctx.set_custom_status("Preparing parallel migration branches")
    yield ctx.call_activity(note_phase, input=[
        instance, "staging", "Staging the migration", "Inventory, network, and database branches begin."
    ])
    yield ctx.call_child_workflow(foundation, input=instance, instance_id=f"{instance}-foundation")
    yield ctx.call_child_workflow(Stage_Target_Branch, input=instance, instance_id=f"{instance}-target")
    yield ctx.call_activity(publish_canary, input=instance)
    ctx.set_custom_status("Target staged; waiting to observe live capacity")
    blocked_count = yield ctx.call_activity(observe_after_staging, input=instance)
    try:
        yield ctx.call_activity(validate_original_target, input=instance)
    except TaskFailedError:
        ctx.set_custom_status(f"Target capacity check failed; {blocked_count} dependent steps blocked")
    else:
        return {"completed": False, "reason": "The failure fixture was not triggered"}

    yield ctx.call_activity(reject_full_rollback, input=instance)
    yield durable_pause(ctx, 5)
    plan = yield ctx.call_activity(record_plan, input=instance)
    if plan["blocked"]:
        return {"completed": False, "reason": "No feasible recovery region"}
    ctx.set_custom_status(f"Recovery plan: compensate {len(plan['rollback'])} changes; rebuild in {plan['destination']}")
    yield durable_pause(ctx, 2)
    yield ctx.call_activity(note_phase, input=[
        instance, "rollback", "Selective rollback begins", "Undo dependent changes before their prerequisites."
    ])
    yield ctx.call_child_workflow(
        Roll_Back_Affected_Branch, input=[instance, plan], instance_id=f"{instance}-rollback"
    )
    yield ctx.call_activity(note_phase, input=[
        instance, "rebuilding", "Build the alternate branch", "Reuse the snapshot and write log in the new region."
    ])
    target = [instance, plan["destination"]]
    yield ctx.call_child_workflow(replacement, input=target, instance_id=f"{instance}-replacement")
    yield ctx.call_activity(note_phase, input=[
        instance, "verifying", "Verify and switch live traffic", "Join capacity and data checks before cutover."
    ])
    result = yield ctx.call_activity(finish_cutover, input=target)
    if result["completed"]:
        yield ctx.call_activity(drain_temporary_api, input=instance)
        ctx.set_custom_status(f"Recovered: {plan['destination']} is serving all traffic")
    return result


def register(runtime):
    for workflow in (migrate_orders_graph, migrate_orders_tree, Shared_Foundation, Shared_Foundation_Tree,
                     Stage_Target_Branch, Roll_Back_Affected_Branch, Build_Replacement_Branch,
                     Build_Replacement_Tree, Restore_Replacement_Database, Warm_Replacement_API):
        runtime.register_workflow(workflow)
    for activity in (note_phase, publish_canary, observe_after_staging, validate_original_target,
                     reject_full_rollback, record_plan, finish_cutover, drain_temporary_api):
        runtime.register_activity(activity)
    for identifier, node in NODES.items():
        if node.kind in {"stage", "recovery"} and identifier not in {"recovery-switch", "drain-canary"}:
            runtime.register_activity(stage_activity(identifier), name=name(identifier))
        if node.kind == "stage" and node.lane == "Target":
            runtime.register_activity(compensation_activity(identifier), name=f"undo_{name(identifier)}")
    register_preflight(runtime)
