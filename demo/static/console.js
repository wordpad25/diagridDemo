"use strict";

const byId = (id) => document.getElementById(id);
const action = byId("action");
const variant = byId("variant");
const terminal = new Set(["completed", "failed", "blocked"]);
const states = {
  ready: "Ready", pending: "Pending", running: "Running", completed: "Completed",
  failed: "Failed", blocked: "Blocked", online: "Online", offline: "Offline",
};
const timeFormat = new Intl.DateTimeFormat(undefined, {
  hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
  timeZoneName: "short",
});
const eventTimeFormat = new Intl.DateTimeFormat(undefined, {
  hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
});
const formatNumber = new Intl.NumberFormat();
const graphCache = new Map();
let current = null;
let busy = false;
let message = "";
let connected = false;
let requestGeneration = 0;

function text(id, value) {
  const target = byId(id);
  if (target.textContent !== String(value)) target.textContent = value;
}

function element(tag, className, value) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (value !== undefined) node.textContent = value;
  return node;
}

function formatTime(value, format) {
  if (!value) return "—";
  const timestamp = new Date(value);
  return Number.isNaN(timestamp.valueOf()) ? "—" : format.format(timestamp);
}

function number(value) {
  return typeof value === "number" ? formatNumber.format(value) : "—";
}

function link(id, value) {
  const anchor = byId(id);
  let href = "";
  try {
    const url = new URL(value);
    if (["https:", "http:"].includes(url.protocol)) {
      href = url.toString();
    }
  } catch {
    // Unset, relative, and invalid external links stay hidden.
  }
  if (href && anchor.href !== href) anchor.href = href;
  if (!href) anchor.removeAttribute("href");
  anchor.hidden = !href;
}

function renderOnce(id, data, render) {
  const next = JSON.stringify(data);
  if (next !== graphCache.get(id)) {
    graphCache.set(id, next);
    byId(id).replaceChildren(...render());
  }
}

function tone(kind) {
  if (/crash|fail|fault|block|offline|removed|retired|rollback/i.test(kind)) return "caution";
  if (/complet|resum|healthy|success|start|live|active|online|preserv|reus/i.test(kind)) return "live";
  return "";
}

function stateName(value) {
  const valueText = String(value ?? "").replaceAll("_", " ").replaceAll("-", " ");
  return states[value] ?? (valueText && valueText[0].toUpperCase() + valueText.slice(1)) ?? "";
}

function labelOf(value) {
  return String(value ?? "unknown").replaceAll("_", " ").replaceAll("-", " ");
}

function assetNode(asset, related, assets, rollback, preserve) {
  const node = element("li", "asset");
  const status = String(asset.status ?? "");
  const removed = /removed|retired|deleted|drained|absent/i.test(status);
  const affected = rollback.includes(asset.id) || rollback.includes(asset.label);
  const reused = preserve.includes(asset.id) || preserve.includes(asset.label);
  node.dataset.tone = removed ? "removed" : affected ? "caution" : reused ? "live" : tone(status);
  node.append(element("span", "asset-name", asset.label ?? labelOf(asset.id)));
  const suffix = removed ? "Retired" : affected ? "Scheduled for rollback" : reused ? "Preserved" : stateName(status);
  const dependsOn = related.map((edge) => assets.get(edge.dependency)?.label ?? labelOf(edge.dependency));
  const detail = [suffix, dependsOn.length ? "Needs " + dependsOn.join(", ") : ""].filter(Boolean);
  if (detail.length) node.append(element("span", "asset-state", detail.join(" · ")));
  if (related.length) node.dataset.hasDependency = "true";
  return node;
}

function renderMap(state) {
  const regions = state.regions ?? [];
  renderOnce("regions", [regions, state.leader], () => {
    if (!regions.length) return [element("li", "region", "No routing state.")];
    return regions.map((region) => {
      const node = element("li", "region");
      node.dataset.active = Number(region.traffic) > 0;
      const traffic = element("span", "traffic", number(region.traffic) + "%");
      const capacity = element("span", "capacity", region.database === false
        ? "(DB unavailable)" : "(capacity " + number(region.capacity) + ")");
      capacity.dataset.caution = region.database === false;
      node.append(element("strong", "region-name", region.name), traffic, capacity);
      if (region.name === state.leader) node.append(element("span", "lead-role", "writes"));
      return node;
    });
  });
}

function renderAssets(state) {
  const assets = state.assets ?? [];
  const edges = state.edges ?? [];
  const plan = state.plan ?? {};
  renderOnce("assets", [assets, edges, plan], () => {
    if (!assets.length) return [element("p", "event-detail", "Assets appear as the migration stages.")];
    const inventory = new Map(assets.map((asset) => [asset.id, asset]));
    const groups = new Map();
    for (const asset of assets) {
      const region = asset.region || "Shared";
      if (!groups.has(region)) groups.set(region, []);
      const deps = edges.filter((edge) => edge.resource === asset.id);
      groups.get(region).push(assetNode(asset, deps, inventory, plan.rollback ?? [], plan.preserve ?? []));
    }
    return [...groups.entries()].map(([region, items]) => {
      const group = element("div", "asset-group");
      const list = element("ul", "assets");
      list.append(...items);
      group.append(element("h3", "", region), list);
      return group;
    });
  });
}

function renderDecision(plan) {
  renderOnce("decision", plan ?? null, () => {
    if (!plan) {
      return [element("span", "label", "Original plan"), element("p", "", "Move from Source to Target. Keep Source accepting writes during staging.")];
    }
    const heading = plan.blocked ? "Replanned · blocked" : "Revised plan → " + plan.destination;
    const reasons = Array.isArray(plan.reasons) ? plan.reasons : [];
    const explanation = element("ul");
    for (const reason of reasons) explanation.append(element("li", "", reason));
    return [element("span", "label", heading), explanation];
  });
}

function renderEvents(events) {
  renderOnce("events", events, () => {
    if (!events.length) {
      return [element("li", "event-detail", "Events appear here as the worker stages and migrates the service.")];
    }
    return [...events].reverse().map((event) => {
      const item = element("li", "event");
      item.dataset.tone = tone(event.kind ?? event.title);
      const description = element("div");
      description.append(element("p", "event-name", event.title));
      if (event.detail) description.append(element("p", "event-detail", event.detail));
      const time = element("time", "", formatTime(event.time, eventTimeFormat));
      if (event.time) time.dateTime = event.time;
      item.append(description, time);
      return item;
    });
  });
}

function renderMetrics(state) {
  const { request_count, accepted, failed, latest_status, orders, replicated, attempts, effects } = state.metrics ?? {};
  text("requests", number(request_count ?? 0));
  text("accepted", number(accepted ?? 0));
  text("failures", number(failed ?? 0));
  text("latest-http", number(latest_status));
  byId("latest-http").dataset.tone = latest_status === 200 ? "live" : latest_status === 503 ? "failure" : "";
  byId("failures").dataset.tone = failed ? "failure" : "";
  byId("recovery-proof-metric").hidden = !attempts;
  if (attempts) {
    text("recovery-proof", number(attempts) + (attempts === 1 ? " attempt" : " attempts")
      + ", " + number(effects) + (effects === 1 ? " effect" : " effects"));
  }
  const reconciled = state.status === "completed" && Number.isFinite(orders) && Number.isFinite(replicated);
  byId("orders-metric").hidden = !reconciled;
  if (reconciled) {
    text("orders", number(replicated) + " / " + number(orders) + " (" + number(orders - replicated) + " missing)");
    byId("orders").dataset.tone = orders === replicated ? "live" : "failure";
  }
}

function getAction(state) {
  if (!state || !connected) return { label: "Connecting…" };
  if (!state.id || terminal.has(state.status)) {
    return { label: state.id ? "Start another run" : "Start migration", endpoint: "start" };
  }
  if (state.automatic) return { hidden: true, label: "" };
  if (state.worker === "offline") return { label: "Restart worker", endpoint: "restart" };
  if (state.gate) return { label: "Crash worker", endpoint: "crash" };
  if (state.phase === "blocked" || state.phase === "diagnosing") {
    return { label: "Finding a recovery path…" };
  }
  return { label: "Migration running" };
}

function stageIndication(state) {
  if (!state.id) return ["Ready", "", ""];
  if (state.status === "completed") {
    const destination = state.plan?.destination;
    return ["Completed", destination ? "Routing all requests to " + destination : "", "live"];
  }
  if (state.status === "failed" || state.status === "blocked") return ["Run stopped", "See run details.", "caution"];
  if (state.worker === "offline") {
    const detail = state.phase === "cascade" ? "Some Target requests now return HTTP 503."
      : state.automatic ? "The rollback activity will retry after the worker restarts." : "Restart to resume this run.";
    return ["Worker stopped", detail, "caution"];
  }
  if (state.gate === "observe") {
    if (state.automatic) return ["Staging complete", "Fault injection armed at 300 requests.", ""];
    const detail = state.graph ? "Crash worker to trigger HTTP 503 on Target." : "Crash before capacity check.";
    return ["Staging complete", detail, ""];
  }
  if (state.gate === "remove-test-route") {
    const detail = state.automatic ? "Removal committed. Activity acknowledgment pending." : "Crash before the activity returns.";
    return ["Test route removed", detail, "caution"];
  }
  if (state.phase === "blocked") return ["Worker online · migration still blocked", "Target database unavailable.", "caution"];
  if (state.phase === "cascade" || state.phase === "diagnosing") return ["Dependency failure", "Checking affected tasks.", "caution"];
  if (state.phase === "replanning") return ["Replanning", "", ""];
  if (state.phase === "rollback") return ["Rolling back Target", "", "caution"];
  if (state.phase === "rebuilding") return ["Building replacement", state.plan?.destination || "", ""];
  if (state.phase === "verifying") return ["Verifying cutover", "", ""];
  return ["Staging", "", ""];
}

function renderControls() {
  const nextAction = getAction(current);
  action.hidden = Boolean(nextAction.hidden);
  action.disabled = busy || !nextAction.endpoint;
  action.classList.toggle("danger", nextAction.endpoint === "crash");
  text("action", busy ? "Working…" : nextAction.label);
  byId("variant-label").hidden = nextAction.endpoint !== "start";
  const error = byId("error");
  const detail = message || current?.error;
  error.hidden = !detail;
  text("error", detail || "");
}

function renderBranchLinks(branches) {
  renderOnce("branch-links", branches, () => {
    const links = [];
    for (const branch of branches) {
      let url;
      try {
        url = new URL(branch.url);
      } catch {
        continue;
      }
      if (url.protocol !== "https:" && url.protocol !== "http:") continue;
      const anchor = element("a", "", branch.label);
      anchor.href = url.href;
      anchor.target = "_blank";
      anchor.rel = "noopener noreferrer";
      const icon = element("span", "", "↗");
      icon.setAttribute("aria-hidden", "true");
      anchor.append(icon);
      links.push(anchor);
    }
    byId("branch-links").hidden = !links.length;
    return links.length ? [element("span", "", "Diagrid branches"), ...links] : [];
  });
}

function renderState(state) {
  current = state;
  const local = state.engine === "Local Dapr";
  text("engine", local ? "Local Dapr" : state.engine || "Diagrid Cloud");
  text("instance-label", local ? "Dapr run ID" : "Diagrid run ID");
  text("run-id", state.id || "Awaiting start");
  text("run-start", formatTime(state.created_at, timeFormat));
  if (state.created_at) byId("run-start").dateTime = state.created_at;
  else byId("run-start").removeAttribute("datetime");
  text("workflow", stateName(state.status));
  byId("workflow").dataset.state = state.status;
  text("worker", stateName(state.worker));
  text("boot-id", state.boot || "—");
  byId("worker").dataset.state = state.worker;
  const [title, stage, stageTone] = stageIndication(state);
  text("stage-title", title);
  text("stage", stage);
  byId("stage-block").dataset.tone = stageTone;
  const consoleUrl = local ? null : state.console_url || "https://catalyst.diagrid.io/";
  link("console-link", consoleUrl);
  renderBranchLinks(local ? [] : (state.child_links ?? []));
  link("trace-link", state.trace_url);
  renderMap(state);
  renderAssets(state);
  renderDecision(state.plan);
  renderEvents(state.events ?? []);
  renderMetrics(state);
  renderControls();
  document.dispatchEvent(new CustomEvent("workflow-live-state", { detail: state }));
}

async function request(path, options) {
  const response = await fetch(path, { cache: "no-store", ...options });
  if (response.ok) return response.status === 204 ? null : response.json();
  const data = await response.json().catch(() => ({}));
  throw new Error(typeof data.detail === "string" ? data.detail : "Request failed (" + response.status + ").");
}

async function update() {
  const generation = ++requestGeneration;
  const state = await request("/api/state");
  if (generation !== requestGeneration) return;
  connected = true;
  if (message.startsWith("Connection lost")) message = "";
  renderState(state);
}

action.addEventListener("click", async () => {
  const { endpoint } = getAction(current);
  if (busy || !endpoint) return;
  busy = true;
  message = "";
  renderControls();
  try {
    ++requestGeneration;
    const options = { method: "POST" };
    if (endpoint === "start") {
      document.dispatchEvent(new Event("workflow-starting"));
      options.headers = { "Content-Type": "application/json" };
      options.body = JSON.stringify({ variant: variant.checked });
    }
    await request("/api/" + endpoint, options);
    await update();
  } catch (error) {
    message = error.message;
  } finally {
    busy = false;
    renderControls();
  }
});

async function poll() {
  try {
    if (!busy) await update();
  } catch {
    connected = false;
    if (!message) message = "Connection lost. Retrying the demo server…";
    document.dispatchEvent(new Event("workflow-connection-lost"));
    renderControls();
  } finally {
    window.setTimeout(poll, 750);
  }
}

poll();
