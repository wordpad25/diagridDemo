# Diagrid Migration Demo

Move a simulated orders service across regions while the browser sends real HTTP requests to a local test endpoint. One Diagrid workflow stages a dependency graph, survives two deliberate worker crashes, and changes course when a failed replica blocks the original migration. Relate by Neo4j identifies the affected descendants. Diagrid records the activities, parallel batches, and nested child workflows.

## Run

Use Python 3.12, uv, and an authenticated [Diagrid CLI](https://docs.diagrid.io/getting-started/local-installation/#install-the-diagrid-cli).

```sh
uv sync --python 3.12
DEMO_PORT=8768 DEMO_DATA_DIR=.demo/automatic DEMO_DIAGRID_APP_ID=migration-auto-worker diagrid dev run --project migration-demo --id migration-auto-worker --approve -- .venv/bin/python -m demo.controller
```

Open [the hands-free demo](http://127.0.0.1:8768). The command provisions or reuses the named Diagrid resources. The simulator and fault harness run in the controller process. Each injected preemption kills a separate workflow worker, which the harness restarts under the same App ID. Diagrid resumes the workflow execution. Set `DEMO_PORT` to change the view's port or `DEMO_DATA_DIR` to change where the simulator keeps its SQLite and Relate files.

### Live sequence

1. In the demo tab, open browser **DevTools → Network** and filter for `probe`, or use **Console** for the annotated results. Start the migration. The browser sends `POST /api/probe` requests that initially return HTTP 200. Open the matching Diagrid execution beside the demo to show the parent and its child workflows.
2. The first crash happens automatically once staging is complete and the browser has sent about 300 requests. The fixture models a worker preemption and a Target capacity shortfall. Target handles only 35 of its 50 routing slots, so DevTools shows both HTTP 200 and HTTP 503. The harness restarts the worker after six seconds. The same Diagrid run resumes, but the blocked dependencies and mixed responses remain.
3. Watch the plan find a viable region. Its rollback child removes affected completed changes with dependents first. The second crash happens after the test-route removal commits, while the activity is waiting to acknowledge it. The harness restarts the worker again. Show two attempts with one effect.
4. Follow the replacement child as it restores the database and warms the API in parallel. After cutover, requests to Alternate return HTTP 200 again. Compare accepted orders with replicated orders, then show the original Diagrid execution marked completed.

To show the expansion in Diagrid, open **Shared foundation** and expand **Traffic Preflight**, **Data Preflight**, and **Dependency Preflight**. Each has two nested child workflows with individual checks. **Replacement build** has parallel database and API child workflows that join at order reconciliation.

### Automated rehearsal

With the controller running and no demo active, run the same two crashes through the API.

```sh
uv run python -m demo.rehearse --url http://127.0.0.1:8768
uv run python -m demo.rehearse --url http://127.0.0.1:8768 --variant
```

The second fixture removes Alternate's database capacity and makes Spare eligible. It verifies that the planner changes its decision from observed state. Use the primary fixture on stage.

To inspect the execution and recorded activity history from the terminal, use the instance ID shown in the run header.

```sh
diagrid workflow get <instance-id> --project migration-demo --id migration-auto-worker
```

### Nasiko trace

Set `OTEL_EXPORTER_OTLP_ENDPOINT` (or the traces-only `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`) to your workspace's collector in the shell that launches the controller. The default protocol is `grpc`, as in the [Nasiko hack day starter](https://github.com/nasiko-ankit/brief-graph-diagrid). For a protobuf HTTP collector, set `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf`. Standard OTLP authentication headers and TLS environment variables work. Set `NASIKO_TRACE_URL` to your workspace's trace view, using `{trace_id}` where the URL accepts a trace ID.

The exported span carries `diagrid.workflow.instance_id`, the selected region, the observed constraints, and the rollback sequence. The controller sends it outside the workflow so collector availability never gates recovery.

The [demo spec](docs/demo-spec.md) describes the stage sequence and proof requirements. The Diagrid workflow API usage follows the [Python Workflow Quickstart](https://docs.diagrid.io/getting-started/quickstarts/workflow/?language=python).
