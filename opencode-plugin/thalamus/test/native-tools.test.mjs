import test from "node:test";
import assert from "node:assert/strict";
import { createBridge } from "../bridge.mjs";
import { fakeModule, envFor, history, json, observeCall } from "./helpers.mjs";

const tools = [{ module_id: "aft", name: "bash", description: "Owner's exact bash description", input_schema: {
  type: "object", properties: { command: { type: "string", description: "command bytes" }, wait: { type: "boolean" } },
  required: ["command"], additionalProperties: false,
}, reply: { max_ms: 180_000 } }, { module_id: "aft", name: "read", description: "Owner's exact read description", input_schema: {
  type: "object", properties: { filePath: { type: "string" }, range: { anyOf: [{ type: "integer" }, { type: "string" }] } },
  required: ["filePath"], additionalProperties: false,
} }];

async function fixture(t, decide = () => ({}), catalogTools = tools, heldCalls = false) {
  const module = await fakeModule(async (request, response, body) => {
    if (request.url.endsWith("/catalog")) return { catalog: { tools: catalogTools, fallback_ms: 120_000, relay_margin_ms: 10, held_calls: heldCalls } };
    if (request.url.endsWith("/execute")) return decide(body);
    return {};
  });
  t.after(() => module.close());
  const bridge = createBridge({ env: { ...envFor(module.url), THALAMUS_NATIVE_TOOLS: "true" }, report() {} });
  await bridge.initializeNativeTools();
  for (const definition of Object.values(bridge.hooks.tool ?? {})) {
    const execute = definition.execute;
    definition.execute = (args, context) => {
      observeCall(bridge, context);
      return execute(args, context);
    };
  }
  return { module, bridge };
}

test("native plugin executes only through authenticated module", async (t) => {
  const { module, bridge } = await fixture(t, () => ({ result: { outcome: "completed", result: { content: [{ type: "text", text: "OWNER" }] } } }));
  const result = await bridge.hooks.tool.bash.execute({ command: "printf probe", wait: true }, { sessionID: "ses_host", callID: "call_exact" });
  assert.equal(result, "OWNER");
  const calls = module.requests.filter((r) => r.path.endsWith("/execute"));
  assert.equal(calls.length, 1, "plugin bypassed module execution");
  assert.equal(calls[0].headers.authorization, "Bearer private-test-token");
  assert.deepEqual(calls[0].body.args, { command: "printf probe", wait: true });
  assert.equal(calls[0].body.call_id, "prt_call_exact");
  assert.equal(calls[0].body.tool_call_id, "call_exact");
  assert.equal(calls[0].body.session_id, "ses_host");
  const admission = module.requests.find((r) => r.path.endsWith("/admit"));
  assert.equal(admission.body.capabilities.native_tools, true);
});

test("sibling calls and a reused model id dispatch their own durable part keys", async (t) => {
  const module = await fakeModule((request) => request.url.endsWith("/catalog")
    ? { catalog: { tools, fallback_ms: 120_000, relay_margin_ms: 10 } }
    : { result: { outcome: "completed", result: "ok" } });
  t.after(() => module.close());
  const bridge = createBridge({ env: { ...envFor(module.url), THALAMUS_NATIVE_TOOLS: "true" }, report() {} });
  await bridge.initializeNativeTools();
  const first = { sessionID: "ses_keys", callID: "call_0" };
  const sibling = { sessionID: "ses_keys", callID: "call_1" };
  observeCall(bridge, first, "prt_first", "msg_first_step");
  observeCall(bridge, sibling, "prt_sibling", "msg_first_step");
  await Promise.all([bridge.hooks.tool.bash.execute({}, first), bridge.hooks.tool.bash.execute({}, sibling)]);
  observeCall(bridge, first, "prt_reused", "msg_second_step");
  await bridge.hooks.tool.bash.execute({}, first);
  const sent = module.requests.filter((request) => request.path.endsWith("/execute")).map((request) => request.body);
  assert.deepEqual(sent.map((call) => [call.call_id, call.tool_call_id]).sort(), [
    ["prt_first", "call_0"], ["prt_reused", "call_0"], ["prt_sibling", "call_1"],
  ]);
  await assert.rejects(bridge.hooks.tool.bash.execute({}, { ...first, callID: "missing" }), { code: "tool_part_not_found" });
  assert.equal(module.requests.filter((request) => request.path.endsWith("/execute")).length, 3);
});

test("native definitions remain owner-exact across model steps and outage", async (t) => {
  const { bridge } = await fixture(t, () => ({ result: { outcome: "provider_unavailable", provider: "aft" } }));
  const snapshot = () => Object.entries(bridge.hooks.tool).map(([name, definition]) => {
    const output = {};
    bridge.hooks["tool.definition"]({ toolID: name }, output);
    return { name, description: definition.description, schema: output.jsonSchema };
  });
  const before = JSON.stringify(snapshot());
  assert.deepEqual(snapshot(), tools.map((t) => ({ name: t.name, description: t.description, schema: t.input_schema })));
  await assert.rejects(bridge.hooks.tool.read.execute({ filePath: "absent" }, { sessionID: "ses_host", callID: "call_down" }), { message: "provider_unavailable: aft" });
  for (let i = 0; i < 3; i++) {
    await bridge.hooks["experimental.chat.messages.transform"]({}, history("ses_host"));
    assert.equal(JSON.stringify(snapshot()), before);
  }
});

test("native execution does not use the one-second gate budget", async (t) => {
  const { bridge } = await fixture(t, async () => {
    await new Promise((resolve) => setTimeout(resolve, 1100));
    return { result: { outcome: "completed", result: "long-running-result" } };
  });
  assert.equal(await bridge.hooks.tool.bash.execute({ command: "wait" }, { sessionID: "ses_host", callID: "call_long" }), "long-running-result");
});

test("native held results outlive the first-reply deadline", async (t) => {
  const { bridge } = await fixture(t, async () => {
    await new Promise((resolve) => setTimeout(resolve, 100));
    return { result: { outcome: "completed", result: "late answer" } };
  }, [{ ...tools[0], reply: { max_ms: 5 } }], true);
  assert.equal(await bridge.hooks.tool.bash.execute({ command: "held" }, { sessionID: "ses_host", callID: "held_call" }), "late answer");
});

test("native flag off does not discover tools or alter capabilities", async (t) => {
  const module = await fakeModule();
  t.after(() => module.close());
  const bridge = createBridge({ env: envFor(module.url), report() {} });
  await bridge.initializeNativeTools();
  assert.equal(bridge.hooks.tool, undefined);
  assert.equal(bridge.hooks["tool.definition"], undefined);
  assert.equal(module.requests.length, 0);
  await bridge.hooks["experimental.chat.messages.transform"]({}, history());
  assert.equal(module.requests[0].body.capabilities.native_tools, false);
  assert.equal(module.requests.some((r) => r.path.includes("native-tools")), false);
});

test("two providers keep exact definitions and name the selected owner on outage", async (t) => {
  const mixed = [tools[0], { ...tools[1], module_id: "repository" }];
  const { bridge, module } = await fixture(t, () => ({ result: { outcome: "provider_unavailable" } }), mixed);
  for (const tool of mixed) {
    const output = {};
    bridge.hooks["tool.definition"]({ toolID: tool.name }, output);
    assert.deepEqual(output, { description: tool.description, jsonSchema: tool.input_schema });
    await assert.rejects(bridge.hooks.tool[tool.name].execute({}, { sessionID: "ses_host", callID: `call_${tool.name}` }), { message: `provider_unavailable: ${tool.module_id}` });
  }
  assert.deepEqual(module.requests.filter((r) => r.path.endsWith("/execute")).map((r) => r.body.tool), ["bash", "read"]);
});

test("a native catalog without module identity fails closed", async (t) => {
  const { module } = await fixture(t);
  const invalid = await fakeModule(() => ({ catalog: { tools: [{ ...tools[0], module_id: undefined }], fallback_ms: 120_000, relay_margin_ms: 10 } }));
  t.after(() => invalid.close());
  const reports = [];
  const bridge = createBridge({ env: { ...envFor(invalid.url), THALAMUS_NATIVE_TOOLS: "true" }, report(entry) { reports.push(entry); } });
  await bridge.initializeNativeTools();
  assert.equal(reports.some((r) => r.code === "THALAMUS_NATIVE_TOOLS_FAILED"), true);
  assert.equal(bridge.hooks.tool, undefined);
  assert.equal(module.requests.filter((r) => r.path.endsWith("/execute")).length, 0);
});

test("native images reach OpenCode result slots, and structured content is not stored", async (t) => {
  const { bridge } = await fixture(t, () => ({ result: { outcome: "completed", result: {
    content: [{ type: "text", text: "image preview" }, { type: "image", mimeType: "image/png", data: "aW1hZ2U=" }],
    structuredContent: { success: true, image: "fixture" },
  } } }));
  const result = await bridge.hooks.tool.read.execute({ filePath: "fixture.png" }, { sessionID: "ses_host", callID: "call_image" });
  assert.deepEqual(result, {
    output: "image preview", attachments: [{ type: "file", mime: "image/png", url: "data:image/png;base64,aW1hZ2U=" }],
  });
});

test("a text reply's structured content is not stored with the result", async (t) => {
  const { bridge } = await fixture(t, () => ({ result: { outcome: "completed", result: {
    content: [{ type: "text", text: "edited" }],
    structuredContent: { success: true, diff: "--- a/file\n+++ b/file" },
  } } }));
  const result = await bridge.hooks.tool.read.execute({ filePath: "file" }, { sessionID: "ses_host", callID: "call_edit" });
  assert.equal(result, "edited");
});

test("interleaved native media preserves order without duplicating payload bytes", async (t) => {
  const { bridge } = await fixture(t, () => ({ result: { outcome: "completed", result: {
    content: [{ type: "text", text: "before" }, { type: "image", mimeType: "image/png", data: "YWJj" }, { type: "text", text: "after" }],
  } } }));
  const result = await bridge.hooks.tool.read.execute({}, { sessionID: "ses_host", callID: "call_order" });
  assert.equal(result.output, "before\nafter");
  assert.deepEqual(result.metadata.media_order, [{ text: "before" }, { attachment: 0 }, { text: "after" }]);
  assert.equal(JSON.stringify(result.metadata).includes("YWJj"), false);
  assert.equal(result.attachments[0].url, "data:image/png;base64,YWJj");
});

test("native calls carry arguments and results sized to a delivered frame, not the 1 MiB default", async (t) => {
  const big = "p".repeat(2_200_000);
  const { module, bridge } = await fixture(t, () => ({ result: { outcome: "completed", result: { content: [{ type: "text", text: "r".repeat(3_000_000) }] } } }));
  const result = await bridge.hooks.tool.read.execute({ filePath: big }, { sessionID: "ses_host", callID: "call_large" });
  assert.equal(result.length, 3_000_000);
  const calls = module.requests.filter((r) => r.path.endsWith("/execute"));
  assert.equal(calls.length, 1);
  assert.equal(calls[0].body.args.filePath.length, 2_200_000);
});

test("a native call over the frame-sized cap is a readable tool error and never reaches the module", async (t) => {
  const { module, bridge } = await fixture(t, () => ({ result: { outcome: "completed", result: "ran" } }));
  await assert.rejects(
    bridge.hooks.tool.read.execute({ filePath: "p".repeat(4_200_000) }, { sessionID: "ses_host", callID: "call_over" }),
    (error) => error.code === "arguments_too_large" && /a native tool call carries at most 4128768 bytes/.test(error.message),
  );
  assert.equal(module.requests.filter((r) => r.path.endsWith("/execute")).length, 0, "an over-cap call reached the module");
});

test("a module refusing a call's size fails the tool rather than returning a result", async (t) => {
  const module = await fakeModule(async (request, response) => {
    if (request.url.endsWith("/catalog")) return { catalog: { tools, fallback_ms: 120_000, relay_margin_ms: 10 } };
    if (request.url.endsWith("/execute")) {
      json(response, { error: "body_limit" }, 413);
      return null;
    }
    return {};
  });
  t.after(() => module.close());
  const bridge = createBridge({ env: { ...envFor(module.url), THALAMUS_NATIVE_TOOLS: "true" }, report() {} });
  await bridge.initializeNativeTools();
  observeCall(bridge, { sessionID: "ses_host", callID: "call_refused" });
  await assert.rejects(
    bridge.hooks.tool.read.execute({ filePath: "x" }, { sessionID: "ses_host", callID: "call_refused" }),
    (error) => error.code === "http_status",
  );
});

test("the runner's submit_result is answered by the plugin with the caller's schema and never executes through the module", async (t) => {
  const schema = { type: "object", properties: { verdict: { enum: ["pass", "fail"] } }, required: ["verdict"], additionalProperties: false };
  const submit = { module_id: "thalamus-harness", name: "submit_result", description: "Submit the task's result.", input_schema: schema, runner: true };
  const { module, bridge } = await fixture(t, () => { throw new Error("submit_result reached the module"); }, [...tools, submit]);
  const output = {};
  bridge.hooks["tool.definition"]({ toolID: "submit_result" }, output);
  assert.deepEqual(output.jsonSchema, schema);
  assert.equal(await bridge.hooks.tool.submit_result.execute({ verdict: "pass" }, { sessionID: "ses_host", callID: "call_submit" }),
    "Result submitted. The task is complete.");
  assert.equal(module.requests.filter((r) => r.path.endsWith("/execute")).length, 0);
});

test("a catalog naming another runner tool is refused", async (t) => {
  const odd = { module_id: "thalamus-harness", name: "finish", description: "x", input_schema: { type: "object" }, runner: true };
  const module = await fakeModule(async (request) => request.url.endsWith("/catalog")
    ? { catalog: { tools: [odd], fallback_ms: 120_000, relay_margin_ms: 10, held_calls: false } } : {});
  t.after(() => module.close());
  const bridge = createBridge({ env: { ...envFor(module.url), THALAMUS_NATIVE_TOOLS: "true" }, report() {} });
  await bridge.initializeNativeTools();
  assert.equal(bridge.hooks.tool, undefined, "an unknown runner tool was registered");
});
