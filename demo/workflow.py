"""Diagrid activities and deterministic Dapr orchestration."""

import os
import threading

from dapr.ext.workflow import WorkflowRuntime

from demo.graph_workflow import register as register_graph_workflows
from demo.migration import cutover, derive_plan, register_plan, remove, seed, stage, wait_at_gate
from demo.store import Store


def stage_target(ctx, instance):
    return Store().effect(instance, "original", "stage-target", os.environ["DEMO_BOOT_ID"], stage)


def observe_live_state(ctx, instance):
    wait_at_gate(instance, "observe")
    return Store().read(instance)


def record_revised_plan(ctx, observation):
    def apply(state, _):
        plan = derive_plan(observation)
        register_plan(state, plan)
        return plan

    return Store().effect(observation["id"], "1", "record-plan", os.environ["DEMO_BOOT_ID"], apply)


def roll_back_resource(ctx, request):
    instance, revision, resource = request
    operation = f"remove-{resource}"
    result = Store().effect(
        instance, revision, operation, os.environ["DEMO_BOOT_ID"], lambda state, _: remove(state, resource)
    )
    if resource == "test-route":
        wait_at_gate(instance, "remove-test-route")
    return result


def seed_destination(ctx, request):
    instance, revision, destination = request
    return Store().effect(
        instance, revision, "seed-destination", os.environ["DEMO_BOOT_ID"],
        lambda state, conn: seed(state, conn, destination),
    )


def switch_live_traffic(ctx, request):
    instance, revision, destination = request
    return Store().effect(
        instance, revision, "switch-traffic", os.environ["DEMO_BOOT_ID"],
        lambda state, conn: cutover(state, conn, destination),
    )


def migrate_orders(ctx, _):
    instance = ctx.instance_id
    yield ctx.call_activity(stage_target, input=instance)
    observed = yield ctx.call_activity(observe_live_state, input=instance)
    plan = yield ctx.call_activity(record_revised_plan, input=observed)
    if plan["blocked"]:
        return {"completed": False, "reason": "No feasible migration route"}
    for resource in plan["rollback"]:
        yield ctx.call_activity(roll_back_resource, input=[instance, plan["revision"], resource])
    target = [instance, plan["revision"], plan["destination"]]
    yield ctx.call_activity(seed_destination, input=target)
    return (yield ctx.call_activity(switch_live_traffic, input=target))


def main():
    runtime = WorkflowRuntime()
    runtime.register_workflow(migrate_orders)
    for activity in (stage_target, observe_live_state, record_revised_plan, roll_back_resource,
                     seed_destination, switch_live_traffic):
        runtime.register_activity(activity)
    register_graph_workflows(runtime)
    runtime.start()
    threading.Event().wait()


if __name__ == "__main__":
    main()
