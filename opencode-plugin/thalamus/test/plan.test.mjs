import { test } from "node:test";
import assert from "node:assert/strict";

import { CLEARED_RESULT, COMPACTION_PROMPT, INTERRUPTED_CALL, renderWithPlan } from "../shim/plan.mjs";

const S = "\u00a7";
// A stand-in for the view library's `clean_reply`: drops a leading number. The real
// rule is the library's; these tests only check where cleaned text goes.
const clean = (text) => text.replace(new RegExp(`^${S}\\d+${S}\\s*`), "").trim();
const options = { clean, model: { providerID: "anthropic", modelID: "claude-opus-5-5" } };

const user = (id, parts) => ({ info: { id, sessionID: "ses", role: "user" }, parts });
const assistant = (id, parts, extra = {}) => ({ info: { id, sessionID: "ses", role: "assistant", ...extra }, parts });
const text = (id, value) => ({ id, sessionID: "ses", messageID: "m", type: "text", text: value });
const tool = (id, state) => ({ id, type: "tool", callID: `call_${id}`, tool: "bash", state });
const entry = (mid, parts) => ({ item: "entry", ordinal: 0, mid, parts });
const keep = (id, tag, extra = {}) => ({ id, tag, prefix: tag != null, ...extra });

test("kept_messages_go_out_as_stored_apart_from_prefixes_and_dropped_parts", () => {
  const signed = { id: "r1", type: "reasoning", text: "x", metadata: { anthropic: { signature: "sig" } } };
  const messages = [
    user("c1", [{ id: "cp", type: "compaction" }]),
    assistant("s1", [text("sp", "old summary")], { summary: true, finish: "stop", parentID: "c1" }),
    user("u1", [text("t1", "question"), text("t2", "dropped")]),
    assistant("a1", [{ id: "ss", type: "step-start" }, signed, text("x", `${S}9${S} answer`), { id: "sf", type: "step-finish" }]),
  ];
  const plan = {
    items: [
      { item: "insert", id: "head", role: "user", texts: ["what happened before"] },
      entry("u1", [keep("t1", 11)]),
      entry("a1", [keep("r1", null), keep("x", 13)]),
    ],
    drop: { u1: ["t2"] },
    through: "a1",
    last_tag: 13,
  };
  const out = renderWithPlan(messages, plan, options);
  assert.deepEqual(out.map((message) => message.info.id), ["head", "u1", "a1"], "the marker pair is left out");
  assert.deepEqual(out[0].parts.map((part) => part.text), ["what happened before"]);
  assert.equal(out[0].info.sessionID, "ses");
  assert.deepEqual(out[1].parts.map((part) => part.text), [`${S}11${S} question`]);
  assert.deepEqual(out[2].parts.map((part) => part.id), ["ss", "r1", "x", "sf"], "bookkeeping parts stay");
  assert.equal(out[2].parts[1], signed, "signed reasoning goes out as the same stored object");
  assert.equal(out[2].parts[2].text, `${S}13${S} answer`);
});

test("replaced_fields_are_final_and_land_where_opencode_reads_them", () => {
  const messages = [
    user("u1", [{ id: "img", type: "file", mime: "image/png", url: "data:image/png;base64,AAAA" }]),
    assistant("a1", [
      tool("t1", { status: "error", input: { command: "ls" }, error: "a long failure" }),
      tool("t2", { status: "completed", input: { path: "a", content: "big" }, output: "ok", time: { start: 1, end: 2 } }),
      tool("t3", { status: "completed", input: {}, output: "", time: { start: 1, end: 2 },
        attachments: [{ id: "k", type: "file", mime: "image/png", url: "data:image/png;base64,AAAA" },
                      { id: "d", type: "file", mime: "image/png", url: "data:image/png;base64,BBBB" }] }),
    ]),
  ];
  const plan = {
    items: [
      entry("u1", [{ id: "img", prefix: false, replaces: [{ field: "text", value: "[image stripped]" }] }]),
      entry("a1", [
        { id: "t1", tag: 5, prefix: false, replaces: [{ field: "output", value: `[dropped ${S}5${S}]` }] },
        { id: "t2", tag: 6, prefix: true, replaces: [{ field: "input.content", value: "[cut]" }] },
        { id: "t3", tag: 7, prefix: true, empty_result_label: "[image]", replaces: [{ field: "attachments", value: ["k"] }] },
      ]),
    ],
    drop: {},
    through: "a1",
    last_tag: 7,
  };
  const [u1, a1] = renderWithPlan(messages, plan, options);
  assert.deepEqual(u1.parts, [{ id: "img", type: "text", text: "[image stripped]" }], "a file becomes text in its place");
  assert.equal(a1.parts[0].state.error, `[dropped ${S}5${S}]`, "a failed call's result is its error");
  assert.deepEqual(a1.parts[1].state.input, { path: "a", content: "[cut]" });
  assert.equal(a1.parts[1].state.output, `${S}6${S} ok`);
  assert.deepEqual(a1.parts[2].state.attachments.map((file) => file.id), ["k"]);
  assert.equal(a1.parts[2].state.output, `${S}7${S} [image]`);
});

test("newer_messages_are_numbered_after_the_plan", () => {
  const messages = [
    user("u1", [text("t1", "q")]),
    user("u2", [text("t2", "follow up"), { id: "cp", type: "compaction" }]),
    assistant("a2", [
      text("x", `${S}3${S} reply`),
      tool("run", { status: "running", input: {} }),
      tool("old", { status: "completed", input: {}, output: "long", time: { start: 1, end: 2, compacted: 3 } }),
    ]),
  ];
  const plan = { items: [entry("u1", [keep("t1", 1)])], drop: {}, through: "u1", last_tag: 1 };
  const [, u2, a2] = renderWithPlan(messages, plan, options);
  assert.deepEqual(u2.parts.map((part) => part.text), [`${S}2${S} follow up`, `${S}3${S} ${COMPACTION_PROMPT}`]);
  assert.equal(a2.parts[0].text, `${S}4${S} reply`);
  assert.deepEqual([a2.parts[1].state.status, a2.parts[1].state.error], ["error", `${S}5${S} ${INTERRUPTED_CALL}`]);
  assert.equal(a2.parts[2].state.output, `${S}6${S} ${CLEARED_RESULT}`);
  assert.equal(a2.parts[2].state.time.compacted, undefined);
});

test("a_plan_naming_what_the_step_lacks_is_refused", () => {
  const messages = [user("u1", [text("t1", "q")])];
  const missing = { items: [entry("gone", [])], drop: {}, through: "u1", last_tag: 0 };
  assert.throws(() => renderWithPlan(messages, missing, options), { code: "plan_stale" });
  const past = { items: [], drop: {}, through: "gone", last_tag: 0 };
  assert.throws(() => renderWithPlan(messages, past, options), { code: "plan_stale" });
});
