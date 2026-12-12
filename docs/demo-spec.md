# Durable Cloud Migration Demo

Build a Python demo in which one Diagrid workflow moves a simulated orders service across regions. The worker crashes twice. The same run discovers that its first plan is infeasible, selectively undoes completed work, and restores healthy traffic without losing acknowledged orders. The browser sends real HTTP requests to a local endpoint so the audience can see both successful responses and the temporary service errors.

## Dependency graph and Diagrid view

The graph demo uses 26 steps across three lanes. Shared foundation preserves the portable snapshot and source write log. Target staging builds parallel replica and canary branches. When the Target replica fails, Relate finds 11 dependent steps, including the original promotion and cutover. The worker can come online while those steps remain blocked. The revised plan compensates six completed changes in reverse dependency order and activates the previously queued recovery lane.

Show the demo beside the instance-specific Diagrid Console view. The demo explains resource effects, blocked dependencies, and live traffic. Diagrid shows the actual failed capacity check, durable timers, and four root-level children for shared foundation, Target staging, selective rollback, and replacement build. The foundation fans out into traffic, data, and dependency preflights. Each has two nested child workflows that inspect the simulator. Replacement fans out into independent database restore and API warmup child workflows, then joins them at order reconciliation.

## What the audience sees

Use a plain demo view with run controls, the dependency graph, and a compact count of HTTP responses. Pin the run ID and show worker status separately from workflow status. Use browser DevTools Network or Console to show individual `POST /api/probe` responses.

| Beat | On screen | Narration |
| --- | --- | --- |
| Introduce the migration | Requests return HTTP 200. The staged split sends half to each region. Source owns the writes. | “These are actual requests to a simulated orders service.” |
| Crash the worker | Target loses database capacity and drops to 35 of its 50 routing slots. The browser shows HTTP 503 alongside HTTP 200. | “Target can't finish. Source can't carry the full load, and some requests are failing.” |
| Restart and replan | Same instance ID. Alternate is selected. The dependency graph highlights the test route, shadow reader, and Target replica. The live API and saved snapshot stay visible. | “The agent found a third route. It can undo the test branch and keep serving orders.” |
| Crash during rollback | The test route disappears. The worker stops before Diagrid records that action as complete. | “The change happened, but the worker died before reporting it.” |
| Restart and finish | The test-route row shows two attempts and one committed removal. After cutover, the probes return HTTP 200 and all acknowledged orders are present once. | “Diagrid recovered the same execution. The replacement is serving requests and the acknowledged orders are intact.” |

End on the original execution in the Diagrid Web Console with the staging and replanning steps still in its history and the run marked completed. Keep the Nasiko replanning trace linked from the demo view for questions. Its trace can load after the live run has finished.

## Simulator and workflow

### Scenario

- Use three regions called Source, Target, and Alternate. Normalize capacity and routing to 100 slots. Staging creates a portable snapshot and shifts half the slots to a Target API that still writes to Source. The separate replica, shadow reader, and test route serve test traffic only.
- While the first worker is stopped, reduce Source API capacity to 50 slots, reduce Target API capacity to 35, and withdraw Target database capacity. Leave routing split evenly. Return HTTP 503 on the 15 excess Target slots and HTTP 200 elsewhere. Alternate can host the database and serve all slots when ready.
- Keep the simulator and load generator independent of the worker. Use a persistent simulator store so committed effects, traffic samples, and acknowledged orders can be queried while the worker is down.

### Workflow activities

1. Stage Target, capture the snapshot and its write-log position, build the test branch, and establish the 50/50 split. Record completion in Diagrid.
2. Observe the current capacity, traffic, write leader, snapshot and write-log coverage, and live resources. The first crash gate sits at the start of this activity, before it reads the simulator. Apply the region changes while the worker is down.
3. Derive and record the revised plan. Read the live dependency graph from Relate by Neo4j. Starting at the failed Target replica, traverse incoming dependency edges to find completed work that can no longer be used. Schedule removal in dependent-first order. Retain the live Target API, portable snapshot, and Source write log. Select an eligible region by capacity and reusable work, using a stable region identifier to break ties. With no eligible region, keep the live split and report the blocker.
4. Remove the test route, then the shadow reader, then the Target replica. Put the second crash gate after the test-route removal commits and before the activity returns. On retry, reuse the stored result for the same operation key. Read the revised plan from Diagrid history on replay.
5. Seed Alternate from the preserved snapshot and apply subsequent writes. Confirm Alternate can serve all traffic and has caught up. Perform the final catch-up, write-leader switch, and traffic switch in one simulator transaction so no acknowledged write can fall between the final check and the switch. Drain the temporary Target API after Alternate serves all traffic.

The workflow schedules activities and uses their recorded results. Keep live reads, simulator writes, fault gates, and telemetry in activities or the external demo harness. Give simulator mutations stable operation keys derived from the instance ID, plan revision where applicable, and operation identity. Commit each effect and its ledger result together. Record attempts separately by worker boot.

### Fault controls and evidence

- Run the worker under a harness with two one-shot crash gates. At the first gate, wait for approximately 300 browser requests before killing the worker and injecting lost Target capacity. At the second gate, wait three seconds after the test-route removal commits so the audience can see the pending acknowledgment. The harness restarts each killed worker after six seconds with the same Diagrid project, App ID, and code. Only the operator's initial Start action schedules a workflow.
- Read the ID, original start time, activity history, and completed status from Diagrid. Read worker boot and attempt IDs from logs, committed effects from the simulator ledger, and traffic and order checks from the simulator. The stage view shows those values from their respective sources.
- Use Relate's persistent graph for the rollback query and the dependency visualization. Publish the observed facts and accepted plan to Nasiko as supporting trace evidence, correlated by Diagrid instance ID. Keep trace delivery asynchronous and outside the cutover path.

## Completion checks

| Check | Expected evidence |
| --- | --- |
| Durable staging | Same Diagrid instance and start time before and after both crashes. Staging completed before the first crash and has no second simulator effect. |
| Actual replanning | The recorded plan explains why both original routes fail and selects Alternate from current facts. In a separate fixture with Alternate ineligible and another eligible region available, the same planner selects the other region. |
| Selective rollback | The test route, shadow reader, and Target replica are retired in that order. The saved snapshot is reused, and the live Target API keeps serving until cutover. |
| Safe retry | Two removal attempts on distinct worker boots, one operation key, one committed test-route removal. |
| Healthy result | Real probe responses go from HTTP 200 to a mix of HTTP 200 and 503 during the outage, then back to HTTP 200 after cutover. Alternate contains every acknowledged order exactly once. The original Diagrid run is completed. |

Rehearse once with a fresh ID and both gates enabled, then rehearse the alternate-capacity fixture separately. Save a short recording with the real workflow history and the simulator ledger visible. The submission README should include the commands to reproduce the run, restart the worker, and look up the same instance. Identify the orders infrastructure as simulated. [HackerSquad submission guide](https://hackersquad.io/events/durable-agents-hack-day-agents-that-wont-quit/resources?tab=submission)

## Decisions

- [Scenario and simulator guarantees](https://github.com/wordpad25/diagridDemo/issues/2)
- [Replanning and dependency rules](https://github.com/wordpad25/diagridDemo/issues/3)
- [Crash points and Diagrid recovery evidence](https://github.com/wordpad25/diagridDemo/issues/4)
- [Live demo sequence](https://github.com/wordpad25/diagridDemo/issues/5)
