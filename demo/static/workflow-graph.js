"use strict";

(() => {
  const graph = document.getElementById("workflow-graph");
  const canvas = document.getElementById("workflow-arrows");
  const grid = document.getElementById("workflow-nodes");
  const caption = document.getElementById("dependency-caption");
  const context = canvas.getContext("2d");
  const narrow = window.matchMedia("(max-width: 850px)");
  const labels = {
    queued: "Queued", running: "Running", completed: "Completed", preserved: "Preserved",
    failed: "Failed", blocked: "Blocked", rolled_back: "Rolled back", retired: "Retired",
  };
  const taskLabels = {
    inventory: "Inventory", health: "Traffic check", snapshot: "Save snapshot",
    "source-log": "Keep write log", "target-network": "Target network", "target-canary": "Target API",
    "target-replica": "Target replica", "shadow-reader": "Shadow reader", "shadow-index": "Shadow index",
    "replica-lag": "Replica lag", "dry-run-report": "Dry-run probe", "shadow-audit": "Audit sink",
    "order-audit": "Order audit", "test-route": "Test route", "replay-probe": "Shadow traffic",
    "target-promotion": "Promote Target", "target-cutover": "Target cutover", "retire-source": "Retire Source",
    "recovery-network": "Recovery network", "recovery-db": "Seed database", "recovery-api": "Warm API",
    "replay-log": "Catch up writes", "capacity-check": "Capacity check", "recovery-audit": "Reconcile orders",
    "recovery-switch": "Switch traffic", "drain-canary": "Drain Target API",
  };
  const lanes = ["Shared", "Target", "Recovery"];
  const laneLabels = ["Shared work", "Target path", "Recovery path"];
  const bad = new Set(["failed", "blocked"]);
  const healthy = new Set(["completed", "preserved"]);
  const phaseNames = {
    ready: "Ready", staging: "Staging", "awaiting-crash": "Staged", cascade: "Failure cascade", diagnosing: "Diagnosing",
    blocked: "Migration blocked", replanning: "Replanning", rollback: "Rolling back",
    rebuilding: "Rebuilding", verifying: "Verifying recovery", completed: "Completed",
  };
  let previous = "";
  let phase = "ready";
  let nodes = new Map();
  let views = new Map();
  let edges = [];
  let paths = [];
  let frame = 0;
  let canvasArea = { width: 0, height: 0 };

  function nodeElement(tag, className, content) {
    const node = document.createElement(tag);
    node.className = className;
    if (content) node.textContent = content;
    return node;
  }

  function laneIndex(node) {
    const found = lanes.indexOf(node.lane);
    return found >= 0 ? found : node.kind === "recovery" ? 2 : node.kind === "original" ? 1 : 0;
  }

  function level(node) {
    return Math.max(0, Math.trunc(Number(node.level) || 0));
  }

  function renderTopology() {
    views = new Map();
    grid.replaceChildren();
    grid.dataset.empty = String(!nodes.size);
    if (!nodes.size) {
      grid.append(nodeElement("p", "map-empty", "Run tasks appear here when the migration starts."));
      return;
    }
    const groups = new Map();
    const allNodes = [...nodes.values()].sort((a, b) => level(a) - level(b) || laneIndex(a) - laneIndex(b));
    const includedLanes = lanes.map((_, index) => index).filter((index) => allNodes.some((node) => laneIndex(node) === index));
    const lanePositions = new Map(includedLanes.map((index, position) => [index, position + 1]));
    grid.style.setProperty("--levels", Math.max(...allNodes.map(level)) + 1);
    grid.style.setProperty("--lane-count", includedLanes.length);
    for (const index of includedLanes) {
      const label = nodeElement("div", "workflow-lane", laneLabels[index]);
      label.dataset.lane = ["shared", "original", "recovery"][index];
      label.style.setProperty("--lane", lanePositions.get(index));
      grid.append(label);
    }

    for (const node of allNodes) {
      const lane = lanePositions.get(laneIndex(node));
      const column = level(node);
      const key = lane + ":" + column;
      if (!groups.has(key)) {
        const group = nodeElement("div", "workflow-cell");
        group.style.setProperty("--lane", lane);
        group.style.setProperty("--level", column);
        groups.set(key, group);
        grid.append(group);
      }
      const item = nodeElement("article", "workflow-node");
      item.dataset.node = node.id;
      item.title = node.label;
      const requirement = edges.filter((edge) => edge.to === node.id).map((edge) => nodes.get(edge.from)?.label).filter(Boolean);
      const status = nodeElement("span", "node-status");
      item.append(nodeElement("h3", "node-name", taskLabels[node.id] || node.label), status);
      if (requirement.length) item.append(nodeElement("span", "sr-only", "Depends on " + requirement.join(", ")));
      groups.get(key).append(item);
      views.set(node.id, { item, status });
    }
  }

  function styleOf(edge) {
    const source = nodes.get(edge.from);
    const target = nodes.get(edge.to);
    const sameOriginal = laneIndex(source) === 1 && laneIndex(target) === 1;
    if (sameOriginal && target.status === "rolled_back") {
      return { color: "#d9b680", dash: [5, 4], reverse: true };
    }
    if (bad.has(source.status) || bad.has(target.status)) {
      return { color: "#e6a0a0", dash: [4, 4], reverse: false };
    }
    if (target.status === "running") return { color: "#ededed", dash: [], reverse: false };
    if (healthy.has(source.status) && healthy.has(target.status)) {
      return { color: "#a6c99b", dash: [], reverse: false };
    }
    return { color: "#929292", dash: [3, 5], reverse: false };
  }

  function rectOf(view, origin) {
    const bounds = view.item.getBoundingClientRect();
    return {
      left: bounds.left - origin.left, right: bounds.right - origin.left,
      top: bounds.top - origin.top, bottom: bounds.bottom - origin.top,
      x: (bounds.left + bounds.right) / 2 - origin.left,
      y: (bounds.top + bounds.bottom) / 2 - origin.top,
    };
  }

  function geometry() {
    const area = canvas.getBoundingClientRect();
    canvasArea = area;
    const scale = Math.min(2, window.devicePixelRatio || 1);
    canvas.width = Math.max(1, Math.round(area.width * scale));
    canvas.height = Math.max(1, Math.round(area.height * scale));
    context.setTransform(scale, 0, 0, scale, 0, 0);
    const rectangles = new Map([...views].map(([id, view]) => [id, rectOf(view, area)]));
    paths = edges.flatMap((edge) => {
      if (!rectangles.has(edge.from) || !rectangles.has(edge.to)) return [];
      const style = styleOf(edge);
      const source = rectangles.get(style.reverse ? edge.to : edge.from);
      const target = rectangles.get(style.reverse ? edge.from : edge.to);
      const vertical = narrow.matches ? Math.abs(target.y - source.y) > 24 : Math.abs(target.x - source.x) < 38;
      let points;
      if (vertical) {
        const sign = Math.sign(target.y - source.y) || 1;
        const start = { x: source.x, y: sign > 0 ? source.bottom : source.top };
        const end = { x: target.x, y: (sign > 0 ? target.top : target.bottom) - sign };
        const distance = Math.max(3, Math.abs(end.y - start.y) * 0.48);
        points = [start, { x: start.x, y: start.y + sign * distance }, { x: end.x, y: end.y - sign * distance }, end];
      } else {
        const sign = Math.sign(target.x - source.x) || 1;
        const start = { x: sign > 0 ? source.right : source.left, y: source.y };
        const end = { x: (sign > 0 ? target.left : target.right) - sign, y: target.y };
        const distance = Math.max(3, Math.abs(end.x - start.x) * 0.48);
        points = [start, { x: start.x + sign * distance, y: start.y }, { x: end.x - sign * distance, y: end.y }, end];
      }
      return [{ points, style }];
    });
  }

  function drawArrow({ points: [start, controlA, controlB, end], style }) {
    context.strokeStyle = style.color;
    context.lineWidth = 1.35;
    context.setLineDash(style.dash);
    context.beginPath();
    context.moveTo(start.x, start.y);
    context.bezierCurveTo(controlA.x, controlA.y, controlB.x, controlB.y, end.x, end.y);
    context.stroke();
    context.setLineDash([]);

    const angle = Math.atan2(end.y - controlB.y, end.x - controlB.x);
    context.fillStyle = style.color;
    context.beginPath();
    context.moveTo(end.x, end.y);
    context.lineTo(end.x - 5 * Math.cos(angle - 0.52), end.y - 5 * Math.sin(angle - 0.52));
    context.lineTo(end.x - 5 * Math.cos(angle + 0.52), end.y - 5 * Math.sin(angle + 0.52));
    context.closePath();
    context.fill();
  }

  function paint() {
    frame = 0;
    if (!context) return;
    geometry();
    context.clearRect(0, 0, canvasArea.width, canvasArea.height);
    for (const path of paths) drawArrow(path);
  }

  function invalidate() {
    if (!frame) frame = requestAnimationFrame(paint);
  }

  function episode(state) {
    const root = document.getElementById("dependency-episode");
    root.dataset.tone = ["cascade", "blocked", "diagnosing"].includes(phase) ? "failure"
      : phase === "rollback" ? "rollback" : phase === "completed" ? "healthy" : "";
    const name = phaseNames[phase] || "Running";
    const counts = [];
    if (state.blocked_count) {
      const historical = ["rollback", "rebuilding", "verifying", "completed"].includes(phase);
      counts.push(state.blocked_count + (historical ? " impacted" : " blocked"));
    }
    if (state.rollback_count) counts.push(state.rollback_count + " rolled back");
    const label = document.getElementById("episode-label");
    const destination = document.getElementById("episode-destination");
    const evidence = document.getElementById("episode-counts");
    const target = state.plan?.blocked ? null : state.plan?.destination;
    if (label.textContent !== name) label.textContent = name;
    destination.hidden = !target;
    if (target && destination.textContent !== "Recovery → " + target) destination.textContent = "Recovery → " + target;
    if (evidence.textContent !== counts.join(" · ")) evidence.textContent = counts.join(" · ");
    const originalLane = grid.querySelector('.workflow-lane[data-lane="original"]');
    if (originalLane) {
      const name = phase === "completed" ? "Target plan · abandoned" : laneLabels[1];
      if (originalLane.textContent !== name) originalLane.textContent = name;
    }
    if (phase === "rollback") caption.textContent = "Amber arrows run backward as dependent tasks are undone.";
    else if (["cascade", "blocked", "diagnosing"].includes(phase)) caption.textContent = "Red arrows show how the failure blocks dependent tasks.";
    else if (phase === "completed") caption.textContent = "The original Target plan stayed blocked. The recovery path reused preserved work.";
    else if (["rebuilding", "verifying"].includes(phase)) caption.textContent = "The recovery path reuses preserved work on its way to cutover.";
    else caption.textContent = "Arrows point from prerequisites to dependent tasks.";
  }

  function update(state) {
    phase = state.phase ?? "ready";
    const graphState = state.graph ?? {};
    const next = new Map((graphState.nodes ?? []).map((node) => [node.id, node]));
    const nextEdges = graphState.edges ?? [];
    const topology = JSON.stringify([[...next.values()].map(({ id, label, lane, level, kind }) =>
      [id, label, lane, level, kind]), nextEdges]);
    const statesChanged = new Set([...next.values()].filter((node) => nodes.get(node.id)?.status !== node.status).map((node) => node.id));
    const redraw = topology !== previous;
    nodes = next;
    edges = nextEdges;
    if (redraw) {
      previous = topology;
      renderTopology();
    }
    if (redraw || statesChanged.size) {
      for (const node of nodes.values()) {
        if (!redraw && !statesChanged.has(node.id)) continue;
        const view = views.get(node.id);
        view.item.dataset.status = node.status;
        view.status.textContent = labels[node.status] || node.status;
      }
      invalidate();
    }
    episode(state);
  }

  document.addEventListener("workflow-live-state", (event) => update(event.detail));
  window.addEventListener("resize", () => invalidate());
  new ResizeObserver(() => invalidate()).observe(graph);
})();
