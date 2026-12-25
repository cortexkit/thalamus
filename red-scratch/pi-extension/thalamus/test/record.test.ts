// The step recorder (head/record.ts): when it records, what a record holds, and that a
// record alone is enough to render its request again.
import assert from "node:assert/strict";
import { mkdtempSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { createRecorder, SWITCH_FILE, watched } from "../head/record.ts";
import type { StepRecord } from "../head/record.ts";
import { createStep } from "../head/step.ts";
import type { EntryReader, StepOptions } from "../head/step.ts";
import type { ToMessages } from "../head/plan.ts";
import type { TestEntry } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import { replay } from "./replay.ts";

const message = (id: string, parentId: string | null, role: string, text: string): TestEntry =>
  ({ type: "message", id, parentId, message: { role, content: [{ type: "text", text }] } });
function manager(entries: readonly TestEntry[]) {
  const byId = new Map(entries.map((entry) => [entry.id, entry]));
  return fake<EntryReader>({ getLeafId: () => entries.at(-1)?.id ?? null, getEntry: (id: string) => byId.get(id) });
}
const toMessages: ToMessages = (entry) => (entry.type === "message" ? [entry.message] : []);
const clean = async () => (text: string) => text.replace(/^\s*\d+\s*/, "");
const module = (answer: unknown) => ({
  step: async () => answer, stepRefused: async () => ({}), stepRendered: async () => ({}),
  available: async () => {}, inOutage: () => false, outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
});

// The records written under `dir`, once `count` of them are whole.
async function written(dir: string, count: number): Promise<StepRecord[]> {
  for (let tried = 0; tried < 200; tried += 1) {
    let names: string[] = [];
    try {
      names = readdirSync(dir).filter((name) => name.endsWith(".json")).sort();
    } catch { /* not made yet */ }
    if (names.length >= count) return names.map((name) => JSON.parse(readFileSync(join(dir, name), "utf8")) as StepRecord);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`fewer than ${count} records under ${dir}`);
}

test("recording is off without a valid, unexpired switch file, and limited to the sessions it lists", () => {
  const state = mkdtempSync(join(tmpdir(), "thalamus-pi-records-"));
  const out = join(state, "out");
  let clock = 1_000;
  assert.equal(createRecorder(undefined, () => clock).wanted("s1"), undefined, "no folder to read a switch from");
  assert.equal(createRecorder(state, () => clock).wanted("s1"), undefined, "no switch file");
  for (const body of ["not json", "null", { until_ms: "soon", dir: out }, { until_ms: 2_000 }, { until_ms: 2_000, dir: "relative" }]) {
    writeFileSync(join(state, SWITCH_FILE), typeof body === "string" ? body : JSON.stringify(body));
    assert.equal(createRecorder(state, () => clock).wanted("s1"), undefined, JSON.stringify(body));
  }
  writeFileSync(join(state, SWITCH_FILE), JSON.stringify({ until_ms: 500, dir: out }));
  assert.equal(createRecorder(state, () => clock).wanted("s1"), undefined, "its time has passed");

  writeFileSync(join(state, SWITCH_FILE), JSON.stringify({ until_ms: 20_000, dir: out, sessions: ["s1"] }));
  const recorder = createRecorder(state, () => clock);
  assert.equal(recorder.wanted("s1"), join(out, "s1"));
  assert.equal(recorder.wanted("s2"), undefined, "a session the switch doesn't list");
  // The switch is read again only after a few seconds, and recording stops at its time.
  writeFileSync(join(state, SWITCH_FILE), JSON.stringify({ until_ms: 20_000, dir: out }));
  assert.equal(recorder.wanted("s2"), undefined, "the earlier read is still trusted");
  clock += 6_000;
  assert.equal(recorder.wanted("s2"), join(out, "s2"), "read again: every session now");
  clock = 20_000;
  assert.equal(recorder.wanted("s1"), undefined, "the switch's time has come");
});

test("a watched reader keeps the leaf and every entry asked for, absent ones as null", () => {
  const entries = [message("a", null, "user", "first"), message("b", "a", "assistant", "reply")];
  const { reader, seen } = watched(manager(entries));
  assert.equal(reader.getLeafId(), "b");
  assert.deepEqual(reader.getEntry("b"), entries[1]);
  assert.equal(reader.getEntry("gone"), undefined);
  assert.deepEqual(seen, { leaf: "b", entries: { b: entries[1], gone: null } });
});

test("a recorded render holds what it read and answered, and replays to the same bytes from the record alone", async () => {
  const state = mkdtempSync(join(tmpdir(), "thalamus-pi-records-"));
  const out = join(state, "out");
  writeFileSync(join(state, SWITCH_FILE), JSON.stringify({ until_ms: Date.now() + 60_000, dir: out }));
  // The view summarises `a` and keeps `b`; `c` is newer than the view. Entry `old` is
  // before the plan's window, so the render never reads it.
  const entries = [message("old", null, "user", "long ago"), message("a", "old", "user", "first"),
    message("b", "a", "assistant", " 3 reply"), message("c", "b", "user", "second")];
  const answer = { view_version: 4, plan: {
    items: [{ item: "insert", id: "summary", role: "user", texts: ["summary of a"] }, { item: "keep", mid: "b", parts: [] }],
    through: "b", last_tag: 3,
  } };
  const step = createStep(fake<StepOptions>({ connection: module(answer), helpers: { toMessages }, clean,
    recorder: createRecorder(state), session: "s1" }));
  const event = { messages: [{ role: "user", content: "as Pi built it" }] };
  const rendered = await step.render(fake(event), manager(entries), {}, "probe");
  assert.ok(Array.isArray(rendered));

  const [record] = await written(join(out, "s1"), 1);
  assert.equal(record!.session, "s1");
  assert.equal(record!.n, 1);
  assert.equal(record!.model, "probe");
  assert.equal(record!.input, JSON.stringify(event.messages));
  assert.equal(record!.output, JSON.stringify(rendered));
  assert.deepEqual(record!.answer, answer);
  assert.equal(record!.leaf, "c");
  assert.deepEqual(Object.keys(record!.entries).sort(), ["b", "c"], "only the entries the render read");

  assert.equal(await replay(record!, { toMessages }, clean), record!.output);
  // The replay renders from the record: with another answer recorded, other bytes.
  const other = { ...record!, answer: { view_version: 4, plan: { ...answer.plan, items: [answer.plan.items[1]] } } };
  assert.notEqual(await replay(fake<StepRecord>(other), { toMessages }, clean), record!.output);
});

test("a request that goes out as Pi built it is recorded with no output, and a refused one is not recorded", async () => {
  const state = mkdtempSync(join(tmpdir(), "thalamus-pi-records-"));
  const out = join(state, "out");
  writeFileSync(join(state, SWITCH_FILE), JSON.stringify({ until_ms: Date.now() + 60_000, dir: out }));
  const recorder = createRecorder(state);
  const entries = [message("a", null, "user", "first")];
  const plain = createStep(fake<StepOptions>({ connection: module({ view_version: null }), helpers: { toMessages }, clean, recorder, session: "s1" }));
  assert.equal(await plain.render(fake({ messages: [] }), manager(entries)), undefined);
  const refusing = createStep(fake<StepOptions>({ connection: module({ refused: "compaction_unavailable" }), helpers: { toMessages }, clean, recorder, session: "s1" }));
  await assert.rejects(Promise.resolve(refusing.render(fake({ messages: [] }), manager(entries))));

  // A record is written without being awaited; give a wrongly written one time to land.
  await new Promise((resolve) => setTimeout(resolve, 100));
  const records = await written(join(out, "s1"), 1);
  assert.equal(records.length, 1, "the refused request wrote no record");
  assert.equal(records[0]!.output, null);
  assert.equal(await replay(records[0]!, { toMessages }, clean), null);
});

test("a step with no recorder, or no switch, writes nothing and renders the same", async () => {
  const state = mkdtempSync(join(tmpdir(), "thalamus-pi-records-"));
  const entries = [message("a", null, "user", "first"), message("b", "a", "assistant", "reply")];
  const answer = { view_version: 1, plan: { items: [{ item: "keep", mid: "a", parts: [] }, { item: "keep", mid: "b", parts: [] }], through: "b", last_tag: 2 } };
  const render = (options: object) => createStep(fake<StepOptions>({ connection: module(answer), helpers: { toMessages }, clean, ...options }))
    .render(fake({}), manager(entries));
  const bare = JSON.stringify(await render({}));
  assert.equal(JSON.stringify(await render({ recorder: createRecorder(state), session: "s1" })), bare);
  assert.deepEqual(readdirSync(state), [], "nothing was written without a switch file");
});
