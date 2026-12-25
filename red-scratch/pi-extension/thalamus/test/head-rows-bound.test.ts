// How far a request's walk over Pi's session goes when its plan names an entry the active
// path doesn't hold (`activeRows` in head/step.ts): it stops near the plan's window
// instead of walking to the session's first entry, and a plan that names only entries on
// the path still gets all of them however far apart they are.
import assert from "node:assert/strict";
import test from "node:test";
import { activeRows } from "../head/step.ts";
import type { HostPlan } from "../wire.ts";
import { FakeSessionManager, message } from "./fake-pi.ts";
import { fake } from "./fakes.ts";

const SIZE = 5_000;
const id = (n: number) => `m${String(n).padStart(6, "0")}`;
// Pi stamps entries with the time it appends them: one second apart here.
const at = (n: number) => new Date(Date.UTC(2026, 10, 24) + n * 1_000).toISOString();

function session() {
  const entries = Array.from({ length: SIZE }, (_, n) =>
    ({ ...message(id(n), n ? id(n - 1) : null, n % 2 ? "assistant" : "user"), timestamp: at(n) }));
  const manager = new FakeSessionManager(entries);
  // A branch the person left, older than the plan's window.
  manager.append({ ...message("x", id(SIZE - 300), "user", "abandoned"), timestamp: at(SIZE - 299) });
  manager.branch(id(SIZE - 1));
  return manager;
}
const plan = (...mids: string[]) =>
  fake<HostPlan>({ through: id(SIZE - 1), items: mids.map((mid) => ({ item: "entry", mid, parts: [] })) });

test("a plan naming an entry the session doesn't hold stops the walk near its window", () => {
  const manager = session();
  manager.resetCounters();
  activeRows(manager, plan(id(SIZE - 10), "gone"));
  assert.ok(manager.calls.getEntry < 200, `${manager.calls.getEntry} lookups`);
});

test("a plan naming an entry on another branch stops the walk once past that entry's time", () => {
  const manager = session();
  manager.resetCounters();
  activeRows(manager, plan(id(SIZE - 10), "x"));
  assert.ok(manager.calls.getEntry < 500, `${manager.calls.getEntry} lookups`);
});

test("a plan whose entries are far apart on the path still gets every one of them", () => {
  const manager = session();
  const rows = activeRows(manager, plan(id(SIZE - 2_000), id(SIZE - 10)));
  const ids = new Set(rows.map((row) => row.id));
  assert.ok(ids.has(id(SIZE - 2_000)) && ids.has(id(SIZE - 10)));
});
