"use strict";

(() => {
  const batchSize = 3;
  const interval = 300;
  const recoveryWindow = 2400;
  const completionLimit = 10000;
  const status = document.getElementById("probe-state");
  let session = null;
  let finishedRun = null;
  let lastState = null;
  let pageAvailable = true;

  function setStatus(label, tone = "") {
    if (status.textContent !== label) status.textContent = label;
    status.dataset.tone = tone;
  }

  function stop() {
    if (!session) return;
    window.clearTimeout(session.timer);
    session.controller?.abort();
    session = null;
  }

  function finish(run, healthy) {
    finishedRun = run.id;
    stop();
    setStatus(healthy ? "Stopped after recovery" : "Stopped", healthy ? "live" : "");
  }

  async function probe(signal) {
    try {
      const response = await fetch("/api/probe", {
        method: "POST",
        cache: "no-store",
        headers: { Accept: "application/json" },
        signal,
      });
      const data = await response.json().catch(() => null);
      const region = data?.region ? " (" + data.region + ")" : "";
      const message = "POST /api/probe → " + response.status + region;
      if (response.ok) console.info(message);
      else console.error(message);
      return response.status;
    } catch (error) {
      if (!signal.aborted) console.warn("POST /api/probe failed:", error.message);
      return null;
    }
  }

  async function batch(run) {
    if (session !== run) return;
    const began = performance.now();
    const controller = new AbortController();
    run.controller = controller;
    const timeout = window.setTimeout(() => controller.abort(), 2500);
    const results = await Promise.all(Array.from({ length: batchSize }, () => probe(controller.signal)));
    window.clearTimeout(timeout);
    if (session !== run) return;
    run.controller = null;
    const now = performance.now();
    if (run.completing !== null) {
      run.healthySince = results.every((code) => code === 200) ? (run.healthySince ?? now) : null;
      const recovered = run.healthySince !== null && now - run.healthySince >= recoveryWindow;
      if (recovered || now - run.completing >= completionLimit) {
        finish(run, recovered);
        return;
      }
    }
    run.timer = window.setTimeout(() => batch(run), Math.max(0, interval - (now - began)));
  }

  function update(state) {
    lastState = state;
    if (!pageAvailable) return;
    const { id, status: workflow } = state;
    if (session && session.id !== id) stop();
    if (!id) {
      setStatus("Idle");
      return;
    }
    if (id === finishedRun) return;
    if (workflow === "completed" && session) {
      session.completing ??= performance.now();
      setStatus("Checking recovery");
      return;
    }
    if (workflow !== "running" && workflow !== "pending") {
      if (session) finish(session, false);
      else setStatus("Idle");
      return;
    }
    if (!session) {
      session = { id, timer: 0, controller: null, completing: null, healthySince: null };
      setStatus("Active");
      void batch(session);
    }
  }

  document.addEventListener("workflow-live-state", (event) => update(event.detail));
  document.addEventListener("workflow-starting", stop);
  document.addEventListener("workflow-connection-lost", () => {
    if (!session) return;
    stop();
    setStatus("Waiting for connection");
  });
  window.addEventListener("pagehide", () => {
    pageAvailable = false;
    stop();
  });
  window.addEventListener("pageshow", () => {
    pageAvailable = true;
    if (lastState) update(lastState);
  });
})();
