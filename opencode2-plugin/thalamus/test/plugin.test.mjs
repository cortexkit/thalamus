import assert from "node:assert/strict";
import { test } from "node:test";
import { DELIVERY_KEY, createThalamus, toolResult } from "../index.mjs";

// A stand-in module endpoint: answers each route from `routes`, recording every call.
function module(routes) {
  const calls = [];
  return {
    calls,
    async call(path, body) {
      calls.push({ path, body });
      const answer = routes[path];
      return typeof answer === "function" ? answer(body) : answer;
    },
  };
}

// A stand-in for the plugin context's tool registry.
function context() {
  const registered = new Map();
  let reloads = 0;
  return {
    registered,
    get reloads() { return reloads; },
    tool: {
      async transform(callback) {
        callback({
          get: (name) => registered.get(name),
          remove: (name) => registered.delete(name),
          add: (tool) => registered.set(tool.name, tool),
        });
        return { dispose: async () => {} };
      },
      async reload() { reloads += 1; },
    },
  };
}

const plan = {
  managed: true,
  generation: 1,
  system_text: "You are the plan's agent.",
  tools: [{ name: "board", description: "The board.", input_schema: { type: "object", properties: {} } }],
};

test("each request carries exactly the plan's system text and tools", async () => {
  const endpoint = module({ "/oc2/surface": plan });
  const ctx = context();
  const thalamus = createThalamus({ call: endpoint.call });
  const event = {
    sessionID: "ses_1",
    system: [{ type: "text", text: "OpenCode's own prompt" }],
    tools: { board: { name: "board" }, shell: { name: "shell" } },
  };
  await thalamus.context(ctx, event);
  assert.deepEqual(event.system, [{ type: "text", text: plan.system_text }]);
  assert.deepEqual(Object.keys(event.tools), ["board"]);
  assert.ok(ctx.registered.has("board"));
  assert.equal(ctx.registered.get("board").options.codemode, false);
  assert.equal(ctx.reloads, 1);
  // The same definition isn't registered again on the next request.
  await thalamus.context(ctx, { ...event, tools: {} });
  assert.equal(ctx.reloads, 1);
});

test("a session the module doesn't host is refused", async () => {
  const thalamus = createThalamus({ call: module({ "/oc2/surface": { managed: false } }).call });
  await assert.rejects(thalamus.context(context(), { sessionID: "ses_x", tools: {} }),
    { code: "thalamus_session_not_hosted" });
});

test("only the plan's tools run", async () => {
  const thalamus = createThalamus({ call: module({ "/oc2/surface": plan }).call });
  await thalamus.context(context(), { sessionID: "ses_1", tools: {} });
  thalamus.gate({ sessionID: "ses_1", tool: "board" });
  assert.throws(() => thalamus.gate({ sessionID: "ses_1", tool: "shell" }), { code: "tool_not_selected" });
  assert.throws(() => thalamus.gate({ sessionID: "ses_2", tool: "board" }), { code: "tool_not_selected" });
});

test("an offered plan change is confirmed once applied", async () => {
  const endpoint = module({
    "/oc2/surface": { ...plan, generation: 2, install: true },
    "/oc2/surface/confirm": { generation: 2 },
  });
  const thalamus = createThalamus({ call: endpoint.call });
  await thalamus.context(context(), { sessionID: "ses_1", tools: {} });
  assert.deepEqual(endpoint.calls.at(-1),
    { path: "/oc2/surface/confirm", body: { session_id: "ses_1", generation: 2, verified: true } });
});

test("typed text passes the pre-user hooks; the runner's deliveries don't", async () => {
  const endpoint = module({ "/oc2/pre_user": { blocks: ["[12:00] hello"] } });
  const thalamus = createThalamus({ call: endpoint.call });
  const typed = { sessionID: "ses_1", prompt: { text: "hello" } };
  await thalamus.prompt(typed);
  assert.equal(typed.prompt.text, "[12:00] hello");
  const delivered = { sessionID: "ses_1", prompt: { text: "hi" }, metadata: { [DELIVERY_KEY]: { mode: "idle_start" } } };
  await thalamus.prompt(delivered);
  assert.equal(delivered.prompt.text, "hi");
  assert.equal(endpoint.calls.length, 1);
});

test("a hook planned to refuse refuses the typed message", async () => {
  const thalamus = createThalamus({ call: module({ "/oc2/pre_user": { refused: "pre_user_unavailable" } }).call });
  await assert.rejects(thalamus.prompt({ sessionID: "ses_1", prompt: { text: "x" } }), { code: "pre_user_unavailable" });
});

test("tool results take OpenCode 2's content shape", () => {
  assert.deepEqual(toolResult("done"), { content: "done" });
  assert.deepEqual(toolResult({ output: "ok" }), { content: "ok" });
  assert.deepEqual(toolResult({ content: [
    { type: "text", text: "a" },
    { type: "image", data: "AAAA", mimeType: "image/png" },
  ] }), { content: [
    { type: "text", text: "a" },
    { type: "file", uri: "data:image/png;base64,AAAA", mime: "image/png" },
  ] });
});
