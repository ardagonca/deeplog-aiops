import assert from "node:assert/strict";
import { test } from "node:test";

import { LIMIT, initialState, kpis, percentile, reduce } from "./state.js";

const T = "2026-12-09T10:00:00.000Z";
const at = (s) => new Date(Date.parse(T) + s * 1000).toISOString();
const alert = (id, delay = 2) => ({ alert_id: id, event_time: T, alert_time: at(delay) });
const action = (id, status, action = "docker:restart") =>
  ({ action_id: id, status, action, alert_time: T, finished_at: at(5) });

test("snapshot replaces lists newest first", () => {
  const s = reduce(initialState, {
    type: "snapshot",
    data: { alerts: [alert("a1"), alert("a2")], actions: [], logs: [{ id: "l1" }] },
  });
  assert.deepEqual(s.alerts.map((a) => a.alert_id), ["a2", "a1"]);
  assert.equal(s.logs.length, 1);
});

test("live messages prepend, dedupe and cap", () => {
  let s = reduce(initialState, { type: "alert", data: alert("a1") });
  s = reduce(s, { type: "alert", data: alert("a1") });
  assert.equal(s.alerts.length, 1);
  for (let i = 0; i < LIMIT + 5; i++) s = reduce(s, { type: "log", data: { id: `l${i}` } });
  assert.equal(s.logs.length, LIMIT);
  assert.equal(s.logs[0].id, `l${LIMIT + 4}`);
  assert.equal(reduce(s, { type: "bogus", data: {} }), s);
});

test("panel latency only from live alerts", () => {
  let s = reduce(initialState, { type: "snapshot", data: { alerts: [alert("a0")] } });
  s = reduce(s, { type: "alert", data: alert("a1"), received: Date.parse(at(3.5)) });
  assert.deepEqual(s.panelLatencies, [1500]);
});

test("percentile nearest rank", () => {
  assert.equal(percentile([], 95), null);
  assert.equal(percentile([3, 1, 2], 50), 2);
  assert.equal(percentile([...Array(20).keys()], 95), 18);
});

test("kpis count only executed actions and successful remediation time", () => {
  let s = initialState;
  for (const m of [
    { type: "alert", data: alert("a1", 2) },
    { type: "alert", data: alert("a2", 4) },
    { type: "action", data: action("x1", "success") },
    { type: "action", data: action("x2", "failed") },
    { type: "action", data: action("x3", "skipped_unknown", "none") },
    { type: "action", data: action("x4", "skipped_cooldown") },
  ]) s = reduce(s, m);
  const k = kpis(s);
  assert.equal(k.alerts, 2);
  assert.equal(k.actions, 2);
  assert.equal(k.succeeded, 1);
  assert.equal(k.detectP95, 4000);
  assert.equal(k.remediateP95, 5000);
  assert.equal(k.panelP95, null);
});
