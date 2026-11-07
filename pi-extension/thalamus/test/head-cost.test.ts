import assert from "node:assert/strict";
import test from "node:test";
import { createMarker } from "../head/marker.ts";
import type { BoundaryEvent } from "../head/marker.ts";
import { activeRows } from "../head/step.ts";
import { createWindow } from "../head/window.ts";
import type { HeadConnection } from "../head/connect.ts";
import type { HostPlan } from "../wire.ts";
import type { QueueClient } from "../shim/queue.ts";
import { FakeSessionManager, message } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// What the extension's walks over Pi's session cost on Pi's event loop, at 1,000 and
// 150,000 entries of about 1 KB: each operation's time, how many entries it looked up,
// and, for a window, how many messages it sent the module and the bytes they took.
// A measurement, not a check: it runs only with THALAMUS_COST=1, and
// THALAMUS_COST_SIZES (comma-separated) measures only those sizes. Run with
// `node --expose-gc --test test/head-cost.test.ts` to see the memory a window keeps.
const SIZES = (process.env.THALAMUS_COST_SIZES ?? "1000,150000").split(",").map(Number);
// How far back from the leaf a provider's view cuts, as a model request's window does.
const WINDOW = 700;

const id = (n: number) => `m${String(n).padStart(6, "0")}`;
const gc = (globalThis as { gc?: () => void }).gc;
const heap = () => { gc?.(); return process.memoryUsage().heapUsed; };

function session(size: number) {
  const body = "x".repeat(1_000);
  const entries = Array.from({ length: size }, (_, n) => message(id(n), n ? id(n - 1) : null, n % 2 ? "assistant" : "user", body));
  const manager = new FakeSessionManager(entries);
  // A branch the person left: an entry off the active path.
  manager.append(message("x", id(size - WINDOW / 2), "user", "abandoned"));
  manager.branch(id(size - 1));
  return manager;
}

// A window whose stand-in module numbers what it is sent, and the messages and bytes of
// every batch it was sent.
function windowOf(initial: Observed) {
  const sent = { messages: 0, bytes: 0, resyncs: 0 };
  const numbered = new Map<string, number>();
  const window = createWindow({ initial: fake(initial),
    client: fake<QueueClient>({
      async batch(batch: Observed, encoded?: string[]) {
        sent.messages += batch.messages.length;
        sent.bytes += (encoded ?? []).reduce((sum, text) => sum + text.length, 0);
        if (batch.resync) sent.resyncs++;
        return { accepted: true, assigned: batch.messages.map(({ mid }: { mid: string }) => {
          if (!numbered.has(mid)) numbered.set(mid, numbered.size);
          return { mid, ordinal: numbered.get(mid) };
        }) };
      },
      async probe() { return { accepted: true }; },
    }) });
  return { window, sent };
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
    const marker = createMarker({ queue: { idle: async () => {} },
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

    // A head the module holds up to its newest entry, attaching after Pi started. The
    // module's reply to the extension's open call names the newest entry it holds as
    // `acked`; it never lists every entry it holds.
    const acknowledged = { lineage: "line", first_ordinal: 1, acked: { mid: id(size - 1), ordinal: size } };
    const before = heap();
    const recovered = windowOf(acknowledged);
    await measure("first handoff of a head already acknowledged", manager, async () => {
      const handed = recovered.window.context({}, manager);
      await recovered.window.queue.idle();
      return `reason ${handed.reason}, ${recovered.sent.messages} messages sent`;
    });
    rows.push(`memory the recovered window keeps | ${gc ? `${((heap() - before) / 2 ** 20).toFixed(2)} MiB` : "run with --expose-gc"}`);
    assert.ok(recovered.window.queue);

    // An edit Pi appends to an entry 300 back, once the window is running.
    manager.append({ type: "context_edit", id: "edit", parentId: id(size - 1), targetId: id(size - 300), replacement: null });
    const sentBefore = { ...recovered.sent };
    await measure("handoff after a context edit 300 entries back", manager, async () => {
      const handed = recovered.window.context({}, manager);
      await recovered.window.queue.idle();
      return `reason ${handed.reason}, ${recovered.sent.messages - sentBefore.messages} messages, ${recovered.sent.bytes - sentBefore.bytes} bytes sent`;
    });
    recovered.window.queue.close();

    for (const row of rows) console.log(`extension walk cost: entries=${size} | ${row}`);
  }
});
