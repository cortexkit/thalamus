// The mod's hooks, called as Claude Code calls them: each with its event's input and a
// `next` standing for Claude Code's own behaviour. Run with `node --test`.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { register } from "../hooks/thalamus.mjs";

function hooks() {
  const registered = new Map();
  register((event, handler) => {
    assert.equal(typeof handler, "function", event);
    assert.ok(!registered.has(event), `${event} registered twice`);
    registered.set(event, handler);
  });
  return registered;
}

// A `next` that must not be reached, and one that fails as a broken Claude Code would.
const unreached = () => assert.fail("Claude Code's own behaviour ran");
const failing = () => { throw new Error("next failed"); };

// The hooks that hand Claude Code's own behaviour on as it comes, failures included: they
// only watch, or set a run's model and effort.
const PASSED_ON = new Set(["session.append", "turn.start", "turn.step"]);

// The attachments a Claude Code 2.1.318 session injects, as recorded from a real session
// run against a stand-in model service.
const INJECTED = [
  ["environment", "# Environment\nYou have been invoked in the following environment: \n - Primary working directory: /work"],
  ["model", "You are powered by the model named Haiku 5.5. The exact model ID is claude-haiku-5-5."],
  ["deferred_tools_delta", "The following deferred tools are now available via ToolSearch."],
  ["agent_listing_delta", "Available agent types for the Agent tool:\n- claude: Catch-all"],
  ["skill_listing", "The following skills are available for use with the Skill tool:"],
  ["total_tokens_reminder", "<total_tokens>15000000 tokens left</total_tokens>"],
  ["date", "Today's date is 2026-11-06."],
  ["remote_session_change", "Attribution for git commits and pull requests you create from here on"],
  ["todo_reminder", "The todo list is empty."],
  ["file", "Called the Read tool with the following input"],
  // A kind no build has yet: dropped as well.
  ["a_kind_added_later", "something new"],
];

test("every attachment Claude Code injects on its own is left out of the request", async () => {
  const attachment = hooks().get("prompt.attachment");
  for (const [type, text] of INJECTED) {
    const e = { type, text, origin: { kind: "engine" } };
    // Claude Code's own rendering, which would keep the text, is never asked.
    const asked = [];
    const render = async (input) => { asked.push(input); return { text: input.text }; };
    assert.deepEqual(await attachment({}, e, render), { text: null }, type);
    assert.deepEqual(asked, [], type);
  }
});

test("a prompt delivered into a running turn is kept as Claude Code renders it", async () => {
  const attachment = hooks().get("prompt.attachment");
  const e = { type: "queued_command", text: "The user sent a new message while you were working:\nsteer", origin: { kind: "engine" } };
  assert.deepEqual(await attachment({}, e, async (input) => ({ text: `${input.text}!` })), { text: `${e.text}!` });
  // Claude Code's own rendering failing keeps the text it handed the hook.
  assert.deepEqual(await attachment({}, e, failing), { text: e.text });
  assert.deepEqual(await attachment({}, e, async () => ({})), { text: e.text });
});

test("no context block reaches the first user message", async () => {
  const context = hooks().get("prompt.context");
  const e = {
    blocks: [
      { name: "claudeMd", text: "# Project instructions" },
      { name: "userEmail", text: "# userEmail\nperson@example.com" },
      { name: "currentDate", text: "Today's date is 2026-11-06." },
    ],
    instructionFiles: [{ path: "/work/CLAUDE.md" }],
  };
  assert.deepEqual(await context({}, e, unreached), { blocks: [], instructionFiles: [] });
});

test("Claude Code's system prompt sections and attribution lines are dropped", async () => {
  const registered = hooks();
  const sections = [{ id: "lean_body", text: "You are an agent", scope: "shared" }];
  assert.deepEqual(await registered.get("prompt.compose")({}, { sections }, unreached), { sections: [] });
  assert.deepEqual(await registered.get("attribution.text")({}, { kind: "commit", text: "Co-Authored-By: Claude" }, unreached),
    { text: "" });
});

// The marker the module writes after `/compact`, as Claude Code hands it to the hook.
const MARKER = '<thalamus-marker id="0b8f5c1e-7d2a-4c1b-9e3f-5a6b7c8d9e0f" checkpoint="42"/>';

test("the module's marker is stored as the compaction's only message, without a model call", async () => {
  const compact = hooks().get("session.compact");
  const messages = [{ role: "user", text: "a prompt", toolUses: [], handle: "row-1" },
    { role: "assistant", text: "an answer", toolUses: [], handle: "row-2" }];
  const answer = await compact({}, { trigger: "manual", instructions: MARKER, messages }, unreached);
  // Exactly this shape: one user message holding the marker, none of the history kept,
  // and the empty `toolUses` list, without which Claude Code refuses the answer and asks
  // the model for a summary instead.
  assert.deepEqual(answer, { messages: [{ role: "user", text: MARKER, toolUses: [] }] });
  assert.ok(Array.isArray(answer.messages[0].toolUses));
  assert.equal(answer.messages[0].toolUses.length, 0);
  assert.equal(answer.skip, undefined);
  assert.equal(answer.messages[0].handle, undefined);
  const zero = MARKER.replace('checkpoint="42"', 'checkpoint="0"');
  assert.deepEqual(await compact({}, { trigger: "manual", instructions: zero, messages: [] }, unreached),
    { messages: [{ role: "user", text: zero, toolUses: [] }] });
});

test("any compaction but the module's marker is refused without a model call", async () => {
  const compact = hooks().get("session.compact");
  const refused = [
    // A `/compact` with no text, or with a person's.
    undefined, "", "keep the file names",
    // A marker with anything around it, or two of them.
    ` ${MARKER}`, `${MARKER} `, `${MARKER}\nsecond line`, `text ${MARKER}`, `${MARKER}${MARKER}`,
    // Not the module's marker form.
    '<thalamus-marker id="" checkpoint="4"/>', '<thalamus-marker id="m1" checkpoint=""/>',
    '<thalamus-marker id="m1" checkpoint="-4"/>', '<thalamus-marker id="m1" checkpoint="4">',
    '<thalamus-marker id="a"b" checkpoint="4"/>', '<thalamus-marker checkpoint="4" id="m1"/>',
    // Not text.
    7, null, { text: MARKER }, [MARKER],
  ];
  for (const trigger of ["manual", "auto", "plugin", "precompute"]) {
    for (const instructions of refused) {
      const e = { trigger, messages: [] };
      if (instructions !== undefined) e.instructions = instructions;
      const answer = await compact({}, e, unreached);
      assert.equal(typeof answer.skip, "string", `${trigger} ${String(instructions)}`);
      assert.ok(answer.skip.length > 0);
      assert.equal(answer.messages, undefined);
    }
  }
});

test("no hook throws, whatever its input", async () => {
  const hostile = [undefined, null, 0, "text", [], {}, { type: null }, { type: "queued_command" },
    { type: "queued_command", text: 7 }, { get type() { throw new Error("getter"); } }];
  for (const [event, handler] of hooks()) {
    // The hooks that hand Claude Code's own behaviour on are checked below.
    if (PASSED_ON.has(event)) continue;
    for (const e of hostile) {
      for (const next of [failing, async () => { throw new Error("async next failed"); }, async () => null]) {
        const answer = await handler({}, e, next);
        assert.ok(answer && typeof answer === "object", `${event} answered ${answer}`);
      }
    }
  }
});

const HOSTILE = [undefined, null, 0, "text", [], {}, { door: "prompt" }, { turnId: 7 },
  { door: "prompt", uuid: 7, message: { type: "user" } }, { agentId: "a", turnId: "t" },
  { get door() { throw new Error("getter"); }, get turnId() { throw new Error("getter"); } }];

test("the watching hooks hand on Claude Code's own behaviour, whatever their input", async () => {
  const registered = hooks();
  for (const event of ["session.append", "turn.start"]) {
    for (const e of HOSTILE) {
      const handed = [];
      const answer = await registered.get(event)({}, e, async (input) => { handed.push(input); return { stored: true }; });
      assert.deepEqual(answer, { stored: true }, event);
      assert.equal(handed.length, 1, event);
      assert.equal(handed[0], e, event);
    }
    // Claude Code's own failure reaches Claude Code, which then runs its own behaviour.
    await assert.rejects(registered.get(event)({}, { door: "prompt" }, failing), /next failed/);
  }
});

// Where the module names the run selection file in these tests.
const SELECTION_FILE = "/sessions/s/run-selection.json";

// Claude Code's interface as the `turn.step` hook uses it: the environment names the run
// selection file, and `read()` answers reading it.
function interface_(read, file = SELECTION_FILE) {
  return {
    env: { get: async (name) => (name === "THALAMUS_RUN_SELECTION" ? file : undefined) },
    fs: { read: async (path) => { assert.equal(path, file); return read(); } },
  };
}

// Start a main-loop turn `turnId` as Claude Code does: the row of its prompt `uuid` is
// appended, then the turn starts.
async function startTurn(registered, uuid, turnId) {
  const pass = async (input) => input;
  await registered.get("session.append")({}, { door: "prompt", uuid, message: { type: "user", role: "user" } }, pass);
  await registered.get("turn.start")({}, { turnId, text: "a prompt" }, pass);
}

// Run the `turn.step` hook on `e` as Claude Code does, with `$` as given: answers the step
// Claude Code's own behaviour was handed, and what the hook passed back of it.
async function step(registered, $, e) {
  const handed = [];
  async function* next(input) {
    handed.push(input);
    yield { text: "a delta" };
    return { answer: "done", toolUses: [] };
  }
  const chunks = [];
  const steps = registered.get("turn.step")($, e, next);
  let item;
  while (!(item = await steps.next()).done) chunks.push(item.value);
  assert.deepEqual(chunks, [{ text: "a delta" }]);
  assert.deepEqual(item.value, { answer: "done", toolUses: [] });
  assert.equal(handed.length, 1);
  return handed[0];
}

const STEP = { turnId: "turn-1", index: 0, model: "claude-haiku-5-5", effort: "medium", messageCount: 6 };

test("every step of a run's turn goes out on the run's model and effort", async () => {
  const registered = hooks();
  await startTurn(registered, "prompt-1", "turn-1");
  const file = JSON.stringify({ prompts: ["prompt-1"], model: "claude-opus-4-5", effort: "high" });
  for (const index of [0, 1, 2]) {
    const e = { ...STEP, index };
    assert.deepEqual(await step(registered, interface_(() => file), e),
      { ...e, model: "claude-opus-4-5", effort: "high" });
  }
  // A run naming no effort keeps the effort Claude Code renders.
  const unnamed = JSON.stringify({ prompts: ["prompt-1"], model: "claude-opus-4-5" });
  assert.deepEqual(await step(registered, interface_(() => unnamed), STEP), { ...STEP, model: "claude-opus-4-5" });
  // A steer that came after the running turn ended starts a turn of the same run.
  await startTurn(registered, "steer-1", "turn-2");
  const steered = JSON.stringify({ prompts: ["prompt-1", "steer-1"], model: "claude-opus-4-5", effort: "low" });
  const e = { ...STEP, turnId: "turn-2" };
  assert.deepEqual(await step(registered, interface_(() => steered), e), { ...e, model: "claude-opus-4-5", effort: "low" });
});

// Claude Code goes on with a turn that a restart cut by itself, as the first turn of its
// process, and the module never sent the prompt that it names.
test("a resumed turn goes out on its run's model and effort, and no later turn does", async () => {
  const { register } = await import("../hooks/thalamus.mjs?resumed");
  const registered = new Map();
  register((name, hook) => registered.set(name, hook));
  const resumes = JSON.stringify({ prompts: [], model: "claude-opus-4-5", effort: "xhigh", resumes: true });
  await startTurn(registered, "written-by-claude-code", "turn-1");
  for (const index of [0, 1]) {
    const e = { ...STEP, index };
    assert.deepEqual(await step(registered, interface_(() => resumes), e), { ...e, model: "claude-opus-4-5", effort: "xhigh" });
  }
  await startTurn(registered, "somebody-elses", "turn-2");
  const later = { ...STEP, turnId: "turn-2" };
  assert.equal(await step(registered, interface_(() => resumes), later), later);
  // A process that resumes nothing leaves its first turn alone, too.
  const plain = JSON.stringify({ prompts: ["prompt-1"], model: "claude-opus-4-5", effort: "xhigh" });
  assert.equal(await step(registered, interface_(() => plain), STEP), STEP);
});

test("a step is left as Claude Code built it when the run's selection is missing, malformed or another run's", async () => {
  const registered = hooks();
  await startTurn(registered, "prompt-2", "turn-3");
  const e = { ...STEP, turnId: "turn-3" };
  const missing = [
    interface_(() => { throw new Error("ENOENT: no such file"); }),
    interface_(() => { throw new Error("unreadable"); }),
    { env: { get: async () => undefined }, fs: { read: () => assert.fail("read without a file") } },
    { env: { get: async () => "" }, fs: { read: () => assert.fail("read without a file") } },
    { env: { get: async () => { throw new Error("env failed"); } }, fs: {} },
    {},
  ];
  const malformed = ["", "not json", "null", "[]", "7", JSON.stringify({ model: "claude-opus-4-5" }),
    JSON.stringify({ prompts: "prompt-2", model: "claude-opus-4-5" }),
    JSON.stringify({ prompts: ["prompt-2"] }),
    JSON.stringify({ prompts: ["prompt-2"], model: "" }),
    JSON.stringify({ prompts: ["prompt-2"], model: 7 }),
    // An effort Claude Code doesn't name would make its own `next()` refuse the step.
    JSON.stringify({ prompts: ["prompt-2"], model: "claude-opus-4-5", effort: "turbo" }),
    JSON.stringify({ prompts: ["prompt-2"], model: "claude-opus-4-5", effort: 4000 }),
    JSON.stringify({ prompts: ["prompt-2"], model: "claude-opus-4-5", effort: null })];
  const anotherRun = [JSON.stringify({ prompts: ["prompt-1"], model: "claude-opus-4-5", effort: "high" }),
    JSON.stringify({ prompts: [], model: "claude-opus-4-5" })];
  const cases = [...missing, ...[...malformed, ...anotherRun].map((text) => interface_(() => text))];
  for (const $ of cases) {
    assert.equal(await step(registered, $, e), e);
  }
});

test("a turn the hook saw no prompt start is left alone, its selection never read", async () => {
  const registered = hooks();
  const unread = interface_(() => assert.fail("the selection was read"));
  // A turn started with no prompt appended since the last turn started.
  await startTurn(registered, "prompt-3", "turn-4");
  await registered.get("turn.start")({}, { turnId: "turn-5" }, async (input) => input);
  for (const e of [{ ...STEP, turnId: "turn-5" }, { ...STEP, turnId: "never-started" },
    { ...STEP, turnId: "turn-4", agentId: "agent-1" }]) {
    assert.equal(await step(registered, unread, e), e);
  }
  // A prompt row appended under another door starts no turn the hook knows.
  await registered.get("session.append")({}, { door: "queue", uuid: "queued-1", message: { type: "user" } },
    async (input) => input);
  await registered.get("turn.start")({}, { turnId: "turn-6" }, async (input) => input);
  const queued = { ...STEP, turnId: "turn-6" };
  assert.equal(await step(registered, unread, queued), queued);
  for (const e of HOSTILE) {
    assert.equal(await step(registered, unread, e), e);
  }
});

test("the hooks reach nothing Claude Code's worker lacks", () => {
  // Claude Code runs the module in a worker without Node's APIs and refuses some forms
  // of `$` at load; the module needs no imports, and its only use of `$` is the
  // `turn.step` hook's read of the run's selection.
  const source = readFileSync(new URL("../hooks/thalamus.mjs", import.meta.url), "utf8");
  const code = source.split("\n").filter((line) => !line.trimStart().startsWith("//")).join("\n");
  assert.doesNotMatch(code, /^\s*import\b/m);
  const reads = ['$.env.get("THALAMUS_RUN_SELECTION")', "$.fs.read(file)"];
  for (const read of reads) assert.equal(code.split(read).length, 2, read);
  assert.doesNotMatch(reads.reduce((rest, read) => rest.replace(read, ""), code), /\$\./);
  assert.doesNotMatch(code, /\bprocess\b|\brequire\(/);
});

test("hooks.json names the hooks module", () => {
  const manifest = JSON.parse(readFileSync(new URL("../hooks/hooks.json", import.meta.url), "utf8"));
  assert.deepEqual(manifest, { modules: ["./thalamus.mjs"] });
  const plugin = JSON.parse(readFileSync(new URL("../.claude-plugin/plugin.json", import.meta.url), "utf8"));
  assert.equal(plugin.name, "thalamus");
});
