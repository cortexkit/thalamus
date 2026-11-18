import test from "node:test";
import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { compile as installedCompile } from "@earendil-works/pi-schema";
import { validateToolArguments } from "@earendil-works/pi-ai";
import { loadPiSchema } from "../head/arguments.ts";
import type { PiSchema } from "../head/arguments.ts";
import type { HeadSession } from "../head/bootstrap.ts";
import { registerPlanTools } from "../head/tools.ts";
import type { ExtensionAPI, ToolCallBlock } from "../host.ts";
import { fakePi, FakeSessionManager, responseStream } from "./fake-pi.ts";
import type { Response } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// The Pi these tests run against, Pi 1.5.0 (the extension's exact-pinned development
// dependency), found from its CLI as a head finds the Pi that runs it.
const PI_CLI = join(dirname(fileURLToPath(import.meta.url)), "..", "node_modules", "@earendil-works",
  "pi-coding-agent", "dist", "cli.js");
const piSchema = () => loadPiSchema({ entry: PI_CLI });

// A plan tool shaped like Magic Context's `ctx_note`: a required string, a required
// number array and an optional flag.
const NOTE = {
  name: "ctx_note", description: "Notes", module_id: "magic-context",
  input_schema: {
    type: "object", required: ["action", "content", "ids"],
    properties: {
      action: { type: "string", enum: ["write", "read"] },
      content: { type: "string" },
      ids: { type: "array", items: { type: "number" } },
      pinned: { type: "boolean" },
    },
  },
};

// The plan tools registered for an attached session `s`, with the arguments each call
// forwarded to the module. Waits for the run start, as Pi does, so pi-schema has loaded.
async function attached({ loadSchema = piSchema }: { loadSchema?: () => Promise<PiSchema> } = {}) {
  const pi = fakePi();
  // The tool definitions the extension registered, which the tests call as Pi would.
  const definitions = new Map<string, Observed>();
  pi.registerTool = ((definition: Observed) => { definitions.set(definition.name, definition); }) as ExtensionAPI["registerTool"];
  pi.setActiveTools = () => {};
  pi.getActiveTools = () => [NOTE.name];
  const forwarded: unknown[] = [];
  const connection = fake<HeadSession["connection"]>({
    setToolOrder: () => {},
    tool: async (request: { args: unknown }) => {
      forwarded.push(request.args);
      return { result: { outcome: "completed", result: { content: [{ type: "text", text: "stored" }] } } };
    },
    surface: async () => ({ generation: 0, tools: [NOTE] }),
    cancelTool: async () => ({ accepted: true }),
    outageMs: () => 0,
  });
  const initial = fake<HeadSession["initial"]>({ surface_generation: 0, tools: [NOTE] });
  registerPlanTools(pi, { session: (id) => (id === "s" ? { connection, initial } : undefined), loadSchema }).attached("s");
  const ctx = { sessionManager: new FakeSessionManager([], "s"), ui: { notify() {} }, abort() {} };
  await pi.emit("before_agent_start", { systemPrompt: "pi's own" }, ctx);
  return { definition: definitions.get(NOTE.name), forwarded, ctx };
}

// One model step that calls the tool with `args` (and, when given, Pi's report of
// arguments that weren't a JSON object), run by Pi's own agent loop: Pi prepares the call
// with the tool's `prepareArguments`, validates the result with its coercing validator,
// then runs the tool. Answers the call's result as `{error, text}`. `withoutCheck` runs the
// same tool without its `prepareArguments`, which is what Pi did before the check.
type Head = Awaited<ReturnType<typeof attached>>;
async function callThroughPi(head: Head, args: unknown, { argumentsError, withoutCheck = false }: { argumentsError?: string; withoutCheck?: boolean } = {}) {
  const { Agent } = await import("@earendil-works/pi-agent-core");
  const { prepareArguments, ...unchecked } = head.definition;
  const definition = withoutCheck ? unchecked : { ...unchecked, prepareArguments };
  // As Pi wraps an extension's tool: its `execute` gets the extension's context.
  const tool = { ...definition,
    execute: (id: string, params: unknown, signal: AbortSignal | undefined, onUpdate: unknown) => definition.execute(id, params, signal, onUpdate, head.ctx) };
  const call = fake<ToolCallBlock>({ type: "toolCall", id: "call-1", name: NOTE.name, arguments: args,
    ...(argumentsError ? { argumentsError } : {}) });
  const replies: Response[] = [{ content: [call], stopReason: "toolUse" }, {}];
  const agent = new Agent({ initialState: { tools: [tool] }, streamFn: async () => responseStream(replies.shift() ?? {}) });
  await agent.prompt("go");
  const result: Observed = agent.state.messages.find((message) => message.role === "toolResult");
  assert.ok(result, "Pi never ran the call");
  return { error: result.isError === true, text: result.content.map((part: Observed) => part.text ?? "").join("") };
}

// Pi's own wording of a failed check of `args` against the tool's schema.
const refusal = (failures: string[], args: unknown) =>
  `Validation failed for tool "ctx_note":\n${failures.map((line) => `  - ${line}`).join("\n")}\n\nReceived arguments:\n${JSON.stringify(args, null, 2)}`;

test("a required string sent as null is refused, not run as the string \"null\"", async () => {
  const head = await attached();
  const args = { action: "write", content: null, ids: [1] };
  // What Pi did before the check: the tool ran on its coerced copy.
  await callThroughPi(head, args, { withoutCheck: true });
  assert.deepEqual(head.forwarded, [{ action: "write", content: "null", ids: [1] }]);
  head.forwarded.length = 0;

  const result = await callThroughPi(head, args);
  assert.deepEqual(head.forwarded, [], "the module ran a call the model sent with a null");
  assert.equal(result.error, true);
  assert.equal(result.text, refusal(["content: expected string, got null"], args));
});

test("a required number array sent as null or as \"3\" is refused", async () => {
  const head = await attached();
  const cases: [unknown, number[], string][] = [[null, [0], "ids: expected array, got null"], ["3", [3], "ids: expected array, got string"]];
  for (const [ids, coerced, failure] of cases) {
    const args = { action: "write", content: "c", ids };
    await callThroughPi(head, args, { withoutCheck: true });
    assert.deepEqual(head.forwarded, [{ action: "write", content: "c", ids: coerced }], `Pi's own coercion of ${JSON.stringify(ids)}`);
    head.forwarded.length = 0;

    const result = await callThroughPi(head, args);
    assert.deepEqual(head.forwarded, [], JSON.stringify(ids));
    assert.equal(result.error, true);
    assert.equal(result.text, refusal([failure], args));
  }
});

test("a number where a string is required is refused", async () => {
  const head = await attached();
  const args = { action: "write", content: 42, ids: [1] };
  await callThroughPi(head, args, { withoutCheck: true });
  assert.deepEqual(head.forwarded, [{ action: "write", content: "42", ids: [1] }]);
  head.forwarded.length = 0;

  const result = await callThroughPi(head, args);
  assert.deepEqual(head.forwarded, []);
  assert.equal(result.text, refusal(["content: expected string, got integer"], args));
});

test("valid arguments reach the module exactly as the model wrote them", async () => {
  const head = await attached();
  // Values that look like what coercion makes, and the optional `pinned` left out.
  const args = { action: "write", content: "null", ids: [3, 0] };
  assert.equal(head.definition.prepareArguments(args), args, "the check must hand Pi the very same object");
  const result = await callThroughPi(head, args);
  assert.equal(result.error, false, result.text);
  assert.equal(result.text, "stored");
  assert.deepEqual(head.forwarded, [args]);
  assert.equal(Object.hasOwn(head.forwarded[0], "pinned"), false);
});

test("a refusal is worded exactly as Pi words its own", async () => {
  const head = await attached();
  // A missing property is a failure Pi's coercion can't hide, so Pi refuses it itself.
  const args = { action: "write", ids: [1] };
  let own: string | undefined;
  try {
    validateToolArguments(fake<Parameters<typeof validateToolArguments>[0]>({ name: NOTE.name, parameters: NOTE.input_schema }), { type: "toolCall", id: "c", name: NOTE.name, arguments: args });
  } catch (error) { own = (error as Error).message; }
  assert.equal(own, refusal(["content: missing"], args));
  assert.throws(() => head.definition.prepareArguments(args), (error: Error) => error.message === own);
});

test("arguments that weren't a JSON object get Pi's own report of what the model sent", async () => {
  const head = await attached();
  // Pi gives a tool `{}` for them, with the parse failure beside it.
  const result = await callThroughPi(head, {}, { argumentsError: "Unexpected end of JSON input\n\nReceived arguments:\n{\"content\": " });
  assert.deepEqual(head.forwarded, []);
  assert.equal(result.error, true);
  assert.equal(result.text, "Invalid arguments for tool \"ctx_note\": Unexpected end of JSON input\n\nReceived arguments:\n{\"content\": ");
});

test("each tool's schema is compiled once, not on every call", async () => {
  const real = await piSchema();
  let compiles = 0;
  const head = await attached({ loadSchema: async () => ({ ...real, compile: (...args: Parameters<PiSchema["compile"]>) => { compiles += 1; return real.compile(...args); } }) });
  const args = { action: "read", content: "", ids: [] };
  for (let call = 0; call < 3; call += 1) assert.equal(head.definition.prepareArguments(args), args);
  assert.equal(compiles, 1);
});

test("pi-schema comes from the running Pi's own packages", async () => {
  const loaded = await piSchema();
  // The same module instance pi-ai imports, not a copy of the extension's own.
  assert.equal(loaded.compile, installedCompile);
  assert.equal(typeof loaded.formats, "object");
});

test("without pi-schema every plan tool call fails, and none runs on Pi's coerced copy", async () => {
  const head = await attached({ loadSchema: async () => { throw new Error("gone"); } });
  for (const args of [{ action: "write", content: null, ids: [1] }, { action: "write", content: "c", ids: [1] }]) {
    const result = await callThroughPi(head, args);
    assert.equal(result.error, true);
    assert.match(result.text, /Pi's schema validator \(@earendil-works\/pi-schema\) could not be loaded from the running Pi \(gone\)/);
  }
  assert.deepEqual(head.forwarded, []);
});

test("a Pi package without pi-schema is refused as unavailable", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "thalamus-pi-no-schema-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const pkg = join(root, "node_modules", "@earendil-works", "pi-coding-agent");
  await mkdir(join(pkg, "dist"), { recursive: true });
  await writeFile(join(pkg, "package.json"), JSON.stringify({ name: "@earendil-works/pi-coding-agent", version: "1.5.0" }));
  await writeFile(join(pkg, "dist", "cli.js"), "");
  const ai = join(root, "node_modules", "@earendil-works", "pi-ai");
  await mkdir(ai, { recursive: true });
  await writeFile(join(ai, "package.json"), JSON.stringify({ name: "@earendil-works/pi-ai", version: "1.5.0" }));
  await assert.rejects(loadPiSchema({ entry: join(pkg, "dist", "cli.js") }),
    (error: Error & { code?: string }) => error.code === "pi_schema_unavailable" && /@earendil-works\/pi-schema not found/.test(error.message));
});
