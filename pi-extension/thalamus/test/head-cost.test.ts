import assert from "node:assert/strict";
import test from "node:test";
import { createMarker } from "../head/marker.ts";
import type { BoundaryEvent } from "../head/marker.ts";
import { activeRows } from "../head/step.ts";
import type { HeadConnection } from "../head/connect.ts";
import type { HostPlan } from "../wire.ts";
import { FakeSessionManager, message } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// What the extension's walks over Pi's session cost on Pi's event loop, at 1,000 and
// 150,000 entries of about 1 KB: each operation's time and how many entries it looked
// up. The extension hands the module no entry (the module reads Pi's journal), so these
// are its only walks: a marker's check and a request's rows.
// A measurement, not a check: it runs only with THALAMUS_COST=1, and
// THALAMUS_COST_SIZES (comma-separated) measures only those sizes. Run with
// `node --test test/head-cost.test.ts`.
const SIZES = (process.env.THALAMUS_COST_SIZES ?? "1000,150000").split(",").map(Number);
// How far back from the leaf a provider's view cuts, as a model request's window does.
const WINDOW = 700;

const id = (n: number) => `m${String(n).padStart(6, "0")}`;

function session(size: number) {
  const body = "x".repeat(1_000);
  const entries = Array.from({ length: size }, (_, n) => message(id(n), n ? id(n - 1) : null, n % 2 ? "assistant" : "user", body));
  const manager = new FakeSessionManager(entries);
  // A branch the person left: an entry off the active path.
  manager.append(message("x", id(size - WINDOW / 2), "user", "abandoned"));
  manager.branch(id(size - 1));
  return manager;
}

test("extension walk cost at 1k and 150k entries", { skip: process.env.THALAMUS_COST !== "1" }, async () => {
  for (const size of SIZES) {
    const rows: string[] = [];
    const measure = async (name: string, manager: FakeSessionManager, run: () => unknown) => {
      manager.resetCounters();
      const started = performance.now();
      const answer = await run();
      rows.push(`${name} | ${(performance.now() - started).toFixed(2)} ms | ${manager.calls.getEntry} lookups | ${answer}`);
    };

    const manager = session(size);
    const through = id(size - WINDOW - 1);
    const marker = createMarker({
      connection: fake<Pick<HeadConnection, "marker">>({
        marker: async () => ({ id: "mk", summary: "summary", checkpoint: { checkpoint: 1, through } }) }) });
    marker.install({ marker: "mk" });
    await measure("marker at a turn boundary, a marker pending", manager, async () => {
      const appended = await marker.boundary(fake<BoundaryEvent>({}), manager);
      return `first kept ${(appended?.entries?.[0] as Observed | undefined)?.firstKeptEntryId}`;
    });

    const stale = fake<HostPlan>({ through: "x", items: [] });
    await measure("rows of a plan naming an entry off the path", manager, () => `${activeRows(manager, stale).length} rows`);
    const current = fake<HostPlan>({ through, items: [] });
    await measure("rows of a plan cut 700 entries back", manager, () => `${activeRows(manager, current).length} rows`);

    for (const row of rows) console.log(`extension walk cost: entries=${size} | ${row}`);
  }
});
