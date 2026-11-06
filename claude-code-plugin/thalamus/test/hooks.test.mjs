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

test("a compaction is refused without a model call", async () => {
  const answer = await hooks().get("session.compact")({}, { trigger: "auto", messages: [] }, unreached);
  assert.equal(typeof answer.skip, "string");
  assert.ok(answer.skip.length > 0);
  assert.equal(answer.messages, undefined);
});

test("no hook throws, whatever its input", async () => {
  const hostile = [undefined, null, 0, "text", [], {}, { type: null }, { type: "queued_command" },
    { type: "queued_command", text: 7 }, { get type() { throw new Error("getter"); } }];
  for (const [event, handler] of hooks()) {
    for (const e of hostile) {
      for (const next of [failing, async () => { throw new Error("async next failed"); }, async () => null]) {
        const answer = await handler({}, e, next);
        assert.ok(answer && typeof answer === "object", `${event} answered ${answer}`);
      }
    }
  }
});

test("the hooks reach nothing Claude Code's worker lacks", () => {
  // Claude Code runs the module in a worker without Node's APIs and refuses some forms
  // of `$` at load; the module needs neither imports nor `$`.
  const source = readFileSync(new URL("../hooks/thalamus.mjs", import.meta.url), "utf8");
  const code = source.split("\n").filter((line) => !line.trimStart().startsWith("//")).join("\n");
  assert.doesNotMatch(code, /^\s*import\b/m);
  assert.doesNotMatch(code, /\$\./);
  assert.doesNotMatch(code, /\bprocess\b|\brequire\(/);
});

test("hooks.json names the hooks module", () => {
  const manifest = JSON.parse(readFileSync(new URL("../hooks/hooks.json", import.meta.url), "utf8"));
  assert.deepEqual(manifest, { modules: ["./thalamus.mjs"] });
  const plugin = JSON.parse(readFileSync(new URL("../.claude-plugin/plugin.json", import.meta.url), "utf8"));
  assert.equal(plugin.name, "thalamus");
});
