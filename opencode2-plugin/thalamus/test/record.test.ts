import assert from "node:assert/strict";
import { mkdtempSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { HostContext, SessionContext } from "../host.ts";
import { createThalamus } from "../index.ts";
import { createRecorder, requestText, SWITCH_FILE } from "../record.ts";
import type { StepRecord } from "../record.ts";
import type { ModuleCall } from "../wire.ts";
import { fake, offeredEvent } from "./fakes.ts";

const folder = (name: string) => mkdtempSync(join(tmpdir(), `thalamus-${name}-`));
const turnOn = (state: string, body: unknown) => writeFileSync(join(state, SWITCH_FILE), JSON.stringify(body));

test("nothing is recorded without a switch file, with a malformed one, or past its time", () => {
  const state = folder("record-off");
  const out = folder("record-out");
  let clock = 1_000;
  assert.equal(createRecorder(undefined, () => clock).wanted("ses_1"), undefined, "a server without a state folder");
  assert.equal(createRecorder(state, () => clock).wanted("ses_1"), undefined, "no switch file");
  for (const body of ["not json", { until_ms: 2_000 }, { until_ms: 2_000, dir: "relative/folder" }, { until_ms: "soon", dir: out }, null]) {
    writeFileSync(join(state, SWITCH_FILE), typeof body === "string" ? body : JSON.stringify(body));
    assert.equal(createRecorder(state, () => clock).wanted("ses_1"), undefined, JSON.stringify(body));
  }
  turnOn(state, { until_ms: 2_000, dir: out });
  clock = 2_000;
  assert.equal(createRecorder(state, () => clock).wanted("ses_1"), undefined, "its time has passed");
});

test("a switch names the folder, may list sessions, is read again after a few seconds and ends by itself", () => {
  const state = folder("record-on");
  const out = folder("record-out");
  let clock = 1_000;
  turnOn(state, { until_ms: 60_000, dir: out, sessions: ["ses_1"] });
  const recorder = createRecorder(state, () => clock);
  assert.equal(recorder.wanted("ses_1"), join(out, "ses_1"));
  assert.equal(recorder.wanted("ses_2"), undefined, "a session the switch doesn't list");
  // A change to the switch is seen once the last read is a few seconds old.
  turnOn(state, { until_ms: 60_000, dir: out });
  clock += 1_000;
  assert.equal(recorder.wanted("ses_2"), undefined, "the earlier read still stands");
  clock += 5_000;
  assert.equal(recorder.wanted("ses_2"), join(out, "ses_2"), "every session, once the switch lists none");
  // A session id is one folder name, whatever it holds.
  assert.equal(recorder.wanted("a/b"), join(out, "a%2Fb"));
  clock = 60_000;
  assert.equal(recorder.wanted("ses_1"), undefined, "recording ends at the switch's time");
});

test("a recorded render writes the request as it was handed over and as it left, with what it was rendered from", async () => {
  const state = folder("record-render");
  const out = folder("record-out");
  turnOn(state, { until_ms: Date.now() + 60_000, dir: out });
  const surface = {
    managed: true, generation: 1, system_text: "You are the plan's agent.",
    tools: [{ name: "board", description: "The board.", input_schema: { type: "object", properties: {} } }],
    view_version: 2,
    plan: { items: [{ item: "entry", mid: "msg_u", parts: [{ id: "text", tag: 7, prefix: true }] }], drop: {}, through: "msg_u", last_tag: 7 },
  };
  const rows = [{ id: "msg_u", type: "user", text: "hi" }];
  const call = fake<ModuleCall>(async (path: string) => (path === "/oc2/surface" ? surface : {}));
  const ctx = fake<HostContext>({ session: { async context() { return rows; } } });
  const thalamus = createThalamus({ call, clean: async () => (text: string) => text, recorder: createRecorder(state) });
  const event = fake<SessionContext>(offeredEvent({
    sessionID: "ses_1", model: { providerID: "probe", id: "probe" }, system: [{ type: "text", text: "OpenCode's own prompt" }],
    tools: { board: {} }, options: {}, messages: [{ id: "msg_u", role: "user", content: [{ type: "text", text: "hi" }] }],
  }));
  const handed = requestText(event);
  await thalamus.context(ctx, event);
  const left = requestText(event);
  assert.notEqual(left, handed, "the render changed the request");

  // The record is written after the hook returns, and has its name once it is whole.
  const dir = join(out, "ses_1");
  const written = () => (readdirSync(out).includes("ses_1") ? readdirSync(dir).filter((name) => name.endsWith(".json")) : []);
  for (let waited = 0; waited < 2_000 && written().length === 0; waited++) await new Promise((resolve) => setTimeout(resolve, 5));
  const files = written();
  assert.deepEqual(readdirSync(dir), files, "nothing is left beside the record");
  assert.equal(files.length, 1);
  assert.match(files[0]!, /^000001-\d+\.json$/);
  const record = JSON.parse(readFileSync(join(dir, files[0]!), "utf8")) as StepRecord;
  assert.equal(record.session, "ses_1");
  assert.equal(record.n, 1);
  assert.equal(record.input, handed, "the request as the hook received it");
  assert.equal(record.output, left, "the request as the hook left it");
  assert.deepEqual((record.surface as { plan: unknown }).plan, surface.plan);
  assert.deepEqual(record.rows, rows);
  assert.ok(left.includes("\u00a77\u00a7 hi"), left);
});

test("a render that isn't recorded writes nothing", async () => {
  const state = folder("record-none");
  const out = folder("record-out");
  turnOn(state, { until_ms: Date.now() + 60_000, dir: out, sessions: ["ses_other"] });
  const surface = { managed: true, generation: 1, system_text: null, tools: [] };
  const thalamus = createThalamus({
    call: fake<ModuleCall>(async (path: string) => (path === "/oc2/surface" ? surface : {})),
    recorder: createRecorder(state),
  });
  const event = fake<SessionContext>({ sessionID: "ses_1", tools: {}, messages: [{ role: "user", content: "hi" }] });
  await thalamus.context(fake<HostContext>({ session: { async context() { return []; } } }), event);
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.deepEqual(readdirSync(out), []);
});
