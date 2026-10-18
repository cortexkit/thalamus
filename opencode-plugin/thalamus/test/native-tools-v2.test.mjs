import assert from "node:assert/strict";
import test from "node:test";
import { setupV2 } from "../bridge-v2.mjs";
import { toolResultV2 } from "../native-tools-v2.mjs";
import { fakeModule } from "./helpers.mjs";
import { contextEvent, envV2, fakeHostV2 } from "./helpers-v2.mjs";

const tools = [{ module_id: "aft", name: "bash", description: "Owner's exact bash description", input_schema: {
  type: "object", properties: { command: { type: "string", description: "command bytes" }, wait: { type: "boolean" } },
  required: ["command"], additionalProperties: false,
}, reply: { max_ms: 180_000 } }, { module_id: "aft", name: "read", description: "Owner's exact read description", input_schema: {
  type: "object", properties: { filePath: { type: "string" }, range: { anyOf: [{ type: "integer" }, { type: "string" }] } },
  required: ["filePath"], additionalProperties: false,
} }];

async function fixture(t, decide = () => ({ result: { outcome: "completed", result: "OWNER" } }), catalogTools = tools) {
  const module = await fakeModule(async (request, response, body) => {
    if (request.url.endsWith("/catalog")) return { catalog: { tools: catalogTools, fallback_ms: 120_000, relay_margin_ms: 10 } };
    if (request.url.endsWith("/execute") || request.url.endsWith("/cancel")) return decide(body, request.url);
    return {};
  });
  // One test closes the module itself; closing a stopped server would wait forever.
  t.after(() => module.server.listening ? module.close() : undefined);
  const host = fakeHostV2();
  const bridge = await setupV2(host.ctx, { env: { ...envV2(module.url), THALAMUS_NATIVE_TOOLS: "true" }, report() {} });
  await bridge.created({ type: "session.created", data: { sessionID: "ses_host" } });
  return { module, host, bridge };
}

function context(id = "call_exact", signal = new AbortController().signal) {
  return { sessionID: "ses_host", agent: "build", messageID: "msg_assistant", id, signal, progress: async () => {} };
}

test("native tools register top-level with owner-exact definitions and replace same-name built-ins", async (t) => {
  const { module, host, bridge } = await fixture(t);
  assert.equal(host.transforms.length, 1);
  assert.equal(bridge.stats().nativeReady, true);
  const registered = host.editor();
  assert.deepEqual([...registered.keys()].sort(), ["bash", "edit", "read", "shell"]);
  for (const owner of tools) {
    const tool = registered.get(owner.name);
    assert.equal(tool.description, owner.description);
    assert.deepEqual(tool.input, owner.input_schema);
    // Without codemode:false OpenCode 2 hides the tool behind its code-mode `execute`.
    assert.deepEqual(tool.options, { codemode: false });
  }
  // A transform that edits its copy cannot change what a later reload registers.
  registered.get("read").input.properties.filePath.type = "number";
  assert.deepEqual(host.editor().get("read").input, tools[1].input_schema);
  await host.session("context", contextEvent("ses_host"));
  assert.equal(module.requests.find((r) => r.path.endsWith("/admit")).body.capabilities.native_tools, true);
  assert.equal(module.requests.filter((r) => r.path.endsWith("/catalog")).length, 1);
});

test("native execution goes through the authenticated module with the host's call id", async (t) => {
  const { module, host } = await fixture(t);
  const result = await host.editor().get("bash").execute({ command: "printf probe", wait: true }, context());
  assert.deepEqual(result, { content: "OWNER" });
  const calls = module.requests.filter((r) => r.path.endsWith("/execute"));
  assert.equal(calls.length, 1, "plugin bypassed module execution");
  assert.equal(calls[0].headers.authorization, "Bearer private-test-token");
  assert.deepEqual(calls[0].body.args, { command: "printf probe", wait: true });
  assert.equal(calls[0].body.tool, "bash");
  assert.equal(calls[0].body.call_id, "call_exact");
  assert.equal(calls[0].body.session_id, "ses_host");
});

test("native results map into OpenCode 2 content, with images as file parts", async (t) => {
  const { host } = await fixture(t, () => ({ result: { outcome: "completed", result: {
    content: [{ type: "text", text: "image preview" }, { type: "image", mimeType: "image/png", data: "aW1hZ2U=" }],
    structuredContent: { success: true },
  } } }));
  assert.deepEqual(await host.editor().get("read").execute({ filePath: "fixture.png" }, context("call_image")), {
    content: [{ type: "text", text: "image preview" }, { type: "file", uri: "data:image/png;base64,aW1hZ2U=", mime: "image/png" }],
    metadata: { aft: { success: true } },
  });
  assert.throws(() => toolResultV2(undefined), { message: "invalid_reply" });
  assert.deepEqual(toolResultV2({ output: "plain" }), { content: [{ type: "text", text: "plain" }] });
});

test("an owner outage is a tool result, not a missing tool", async (t) => {
  const { host } = await fixture(t, () => ({ result: { outcome: "provider_unavailable", provider: "aft" } }));
  assert.deepEqual(await host.editor().get("read").execute({ filePath: "absent" }, context("call_down")), { content: "provider_unavailable: aft" });
});

test("two native providers register unchanged schemas and owner-specific outages", async (t) => {
  const mixed = [tools[0], { ...tools[1], module_id: "repository" }];
  const { host } = await fixture(t, () => ({ result: { outcome: "provider_unavailable" } }), mixed);
  for (const owner of mixed) {
    const tool = host.editor().get(owner.name);
    assert.equal(tool.description, owner.description);
    assert.deepEqual(tool.input, owner.input_schema);
    assert.deepEqual(await tool.execute({}, context(`call_${owner.name}`)), { content: `provider_unavailable: ${owner.module_id}` });
  }
});

test("aborting the host's signal cancels the module call", async (t) => {
  let cancelled;
  const cancel = new Promise((resolve) => { cancelled = resolve; });
  const { module, host } = await fixture(t, async (body, url) => {
    if (url.endsWith("/cancel")) {
      cancelled(body);
      return {};
    }
    await cancel;
    return { result: { outcome: "cancelled" } };
  });
  const controller = new AbortController();
  const running = host.editor().get("bash").execute({ command: "sleep 100" }, context("call_cancel", controller.signal));
  await new Promise((resolve) => setTimeout(resolve, 25));
  controller.abort();
  assert.deepEqual(await running, { content: JSON.stringify({ outcome: "cancelled" }) });
  const [request] = module.requests.filter((r) => r.path.endsWith("/cancel"));
  assert.equal(request.body.session_id, "ses_host");
  assert.equal(request.body.call_id, "call_cancel");
  const aborted = new AbortController();
  aborted.abort();
  await assert.rejects(host.editor().get("bash").execute({ command: "x" }, context("call_late", aborted.signal)), { message: "cancelled" });
});

test("an unreachable module makes a native call fail rather than answer locally", async (t) => {
  const { module, host } = await fixture(t);
  const tool = host.editor().get("bash");
  await host.session("context", contextEvent("ses_host"));
  await module.close();
  await assert.rejects(tool.execute({ command: "x" }, context("call_gone")), { message: "unreachable" });
});
