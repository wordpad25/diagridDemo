# Migration Console

The console is an engineering view for one workflow run. Put the lifecycle control, workflow and worker states, and actual browser HTTP counts at the top. Keep engine and child-workflow links direct, so the operator can open Diagrid separately.

Use one muted monospace surface, thin dividers, and semantic status colors. The dependency graph uses labeled task nodes with static direction arrows. Red edges show blocked dependencies and amber arrows reverse where a dependent task was rolled back. The graph changes when the server reports a new task state. Routing percentages, capacity, and order reconciliation are separate measurements. Secondary information belongs in the Run details disclosure.

During an active run, the browser sends batches of three real `POST /api/probe` requests with at most one batch in flight. Each response logs its HTTP code and endpoint region in the browser console. The Network panel records the same requests. The browser keeps probing briefly after run completion to show recovery, then stops. The dashboard counts come from the server.
