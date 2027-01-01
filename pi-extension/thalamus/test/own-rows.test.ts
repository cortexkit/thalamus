import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { stripVTControlCharacters } from "node:util";
import type { ToolDefinition } from "../host.ts";
import { withoutToolDetails } from "../own/chat.ts";
import { createOwnTools } from "../own/tools.ts";
import type { OwnCall, OwnTool, OwnToolReply } from "../own/wire.ts";
import type { Result, Theme, ToolResult } from "../own/rows/shared.ts";
import { DISPLAY } from "../own/rows/shared.ts";

const theme = { fg: (_tone: string, text: string) => text, bold: (text: string) => text } as Theme;
const plain = (component: { render(width: number): readonly string[] }) => component.render(200).map((line) => stripVTControlCharacters(line).trimEnd()).join("\n").trim();
const context = (args: unknown, isError = false, expanded = true, lastComponent?: Parameters<Result>[3]["lastComponent"]) => ({
  args, isError, lastComponent, expanded, keyHint: () => "to expand",
}) as unknown as Parameters<Result>[3];

const offered: OwnTool[] = [
  { name: "bash", stands_in: "shell" }, ...["read", "write", "edit", "grep"].map((name) => ({ name, stands_in: name })),
  ...["ast_replace", "ast_search", "bash_kill", "bash_status", "bash_watch", "bash_write", "callgraph", "conflicts", "inspect", "outline", "safety", "search", "zoom", "ctx_reduce"].map((name) => ({ name })),
];

async function register(reply: (route: string) => OwnToolReply = () => ({})) {
  const seen = new Map<string, ToolDefinition>();
  const tools = createOwnTools({
    call: (async (path: string) => path === "/own/tools" ? { tools: offered } : reply(path)) as OwnCall,
    kept: { read: async () => offered, write: async () => {} },
    loadSchema: async () => { throw new Error("registration tests don't need Pi's validator"); },
  });
  await tools.start({ registerTool: (definition) => { seen.set(definition.name, definition as ToolDefinition); }, getActiveTools: () => [], setActiveTools: () => {} });
  return seen;
}

const fixtures = new URL("./harness-display-v1/", import.meta.url);
const pi = new URL("pi/", fixtures);
const sources = [...readdirSync(pi).map((tool) => new URL(`${tool}/`, pi)), new URL("additional/", fixtures)];
const definitions = await register();

for (const dir of sources) for (const file of readdirSync(dir).filter((file) => file.endsWith(".json"))) {
  const sample = JSON.parse(readFileSync(new URL(file, dir), "utf8"));
  test(`old AFT row parity: ${sample.tool}/${file}`, () => {
    const def = definitions.get(sample.tool);
    assert.equal(def === undefined, sample.tool === "glob" || sample.tool === "apply_patch");
    const ctx = context(sample.args, sample.reply.success === false);
    const text = sample.reply.output ?? sample.reply.text ?? sample.reply.message ?? "";
    const result = { content: [{ type: "text" as const, text }], details: sample.expected ? { [DISPLAY]: sample.expected.details } : undefined };
    const call = def?.renderCall ? plain(def.renderCall(sample.args, theme, ctx)) : "[Pi call]";
    const render = (expanded: boolean) => def?.renderResult ? plain(def.renderResult(result, { expanded, isPartial: false }, theme, ctx)) : "[Pi result]";
    const actual = `CALL\n${call}\nCOLLAPSED\n${render(false)}\nEXPANDED\n${render(true)}\n`;
    assert.equal(actual, readFileSync(new URL(file.replace(/\.json$/, ".txt"), dir), "utf8"));
  });
}

test("Pi keeps the stock hooks for grep, command companions, read results and Magic Context", () => {
  for (const name of ["grep", "bash_kill", "bash_status", "bash_watch", "bash_write", "ctx_reduce"]) {
    const def = definitions.get(name);
    assert.ok(def, name);
    assert.equal(def.renderCall, undefined, name);
    assert.equal(def.renderResult, undefined, name);
  }
  assert.equal(typeof definitions.get("read")?.renderCall, "function");
  assert.equal(definitions.get("read")?.renderResult, undefined);
});

test("all custom rows handle absent, incomplete and wrong-typed arguments and strip terminal controls", () => {
  const unsafe = "\x1b]8;;https://example.test\x07words\x1b]8;;\x07\x1b[31m!\r\x7f\x9b2J\u202e";
  const malformed = JSON.parse('{"toString":{},"valueOf":{},"diff":[],"files":[null,12,{}],"results":false,"text":12,"summary":{"duplicates":{"top":[{"files":[{"toString":{}},{}]}]}}}');
  const goodShapes = {
    path: unsafe, command: unsafe, description: unsafe, target: unsafe, sections: unsafe, scope: unsafe,
    symbols: unsafe, query: unsafe, pattern: unsafe, lang: unsafe, rewrite: unsafe, op: "checkpoint", name: unsafe,
    symbol: unsafe, toSymbol: unsafe, warnings: [unsafe], diff: `+1 ${unsafe}`,
    matches: [{ file: unsafe, text: unsafe, meta_variables: { [unsafe]: unsafe } }],
    results: [{ file: unsafe, snippet: unsafe }], diagnostics: [{ file: unsafe, message: unsafe }],
    bg_completions: [{ task_id: unsafe, status: unsafe, command: unsafe }],
    details: { [unsafe]: unsafe }, text: unsafe,
  };
  const noControls = (rendered: readonly string[], label: string) => assert.doesNotMatch(rendered.join(""), /[\p{Cc}\u202e]/u, label);
  for (const [name, def] of definitions) {
    for (const args of [undefined, null, 29, [], {}, malformed, goodShapes]) {
      const ctx = context(args);
      if (def.renderCall) {
        const lines = def.renderCall(args, theme, ctx).render(60);
        noControls(lines, name);
        assert.ok(lines.join("").trim(), name);
      }
      for (const details of [undefined, null, 20, [], malformed, goodShapes]) {
        const result = { content: [{ type: "text", text: unsafe }], details: { [DISPLAY]: details } } as ToolResult;
        if (def.renderResult) noControls(def.renderResult(result, { expanded: true, isPartial: false }, theme, ctx).render(60), name);
      }
    }
  }
});

test("custom rows without details preview the result text and expand to the full result", () => {
  const text = Array.from({ length: 14 }, (_, index) => `line ${index + 1}`).join("\n");
  const result = { content: [{ type: "text" as const, text }], details: undefined };
  for (const [name, def] of definitions) {
    if (!def.renderResult) continue;
    for (const isError of [false, true]) {
      const folded = plain(def.renderResult(result, { expanded: false, isPartial: false }, theme, context({}, isError)));
      assert.match(folded, /line 10\n\.\.\. \(4 more lines, to expand\)/, name);
      assert.doesNotMatch(folded, /line 11/, name);
      const expanded = plain(def.renderResult(result, { expanded: true, isPartial: false }, theme, context({}, isError)));
      assert.equal(expanded, text, name);
    }
  }
  const indented = { ...result, content: [{ type: "text" as const, text: "  first\n    second" }] };
  const bash = definitions.get("bash")!.renderResult!;
  const lines = bash(indented, { expanded: true, isPartial: false }, theme, context({})).render(200);
  assert.deepEqual(lines.map((line) => line.trimEnd()), ["  first", "    second"]);
});

test("the edit title tracks hashline paths as a patch streams without counting a path twice", () => {
  const edit = definitions.get("edit")!.renderCall!;
  const render = (patch: string) => plain(edit({ patch }, theme, context({ patch })));
  assert.equal(render("[src/a.ts#1A2B]\nPUT 2:\n+TWO\n[src/b.ts#3C4D]\nCUT 1\n[src/a.ts#1A2B]\nCUT 3"), "edit src/a.ts and 1 more");
  assert.equal(render("[old.ts#1A2B]\nMV 'new name.ts'\n"), "edit old.ts → new name.ts");
  assert.equal(render("[src/a.ts#1A2B]\nPU"), "edit src/a.ts");
  assert.equal(render("[src/a.ts#1A"), "edit ...");
});

test("a reused edit component doesn't leave a previous diff visible after a plain reply", () => {
  const edit = definitions.get("edit")!.renderResult!;
  const options = { expanded: true, isPartial: false };
  const details = { [DISPLAY]: { diff: "-1 old\n+1 new", additions: 1, deletions: 1 } };
  const result = { content: [{ type: "text" as const, text: "plain model text" }] };
  const previous = edit({ ...result, details }, options, theme, context({ path: "note" }));
  assert.match(plain(previous), /\+1 new/);
  const next = edit({ ...result, details: undefined }, options, theme, context({ path: "note" }, false, true, previous));
  assert.equal(plain(next), "plain model text");
});

test("personal Pi adds only details to an execute or wait result, never to its model text", async () => {
  const body = { outcome: "completed", result: { content: [{ type: "text", text: "same\r\nmodel text" }] } } as const;
  const details = { diff: "only for the person" };
  const ctx = { sessionManager: { getSessionId: () => "session" } } as Parameters<ToolDefinition["execute"]>[4];
  const answer = { result: body } as unknown as OwnToolReply;
  const plainTool = (await register(() => answer)).get("edit")!;
  const without = await plainTool.execute("plain", {}, undefined, undefined, ctx);
  assert.equal(without.details, undefined);

  for (const delayed of [false, true]) {
    const defs = await register((route) => delayed && route === "/own/tools/execute" ? { pending: true } : { ...answer, details });
    const withDisplay = await defs.get("edit")!.execute("display", {}, undefined, undefined, ctx);
    assert.deepEqual(withDisplay, { ...without, details: { [DISPLAY]: details } });
    assert.deepEqual(withDisplay.content, [{ type: "text", text: "same\r\nmodel text" }]);
  }
});

test("a script of the model gets a tool's result as data, and a picture with its bytes", async () => {
  const ctx = { sessionManager: { getSessionId: () => "session" } } as Parameters<ToolDefinition["execute"]>[4];
  const image = { type: "image", data: "aGk=", mimeType: "image/png" } as const;
  const answers = [
    { content: [{ type: "text", text: "2 lines" }], structured: { output: "a\nb", exit_code: 0 }, expected: { output: "a\nb", exit_code: 0 } },
    { content: [{ type: "text", text: "words" }], structured: "words", expected: "words" },
    { content: [{ type: "text", text: "a picture" }, image], structured: { type: "image", mimeType: "image/png", note: "a picture" }, expected: { type: "image", mimeType: "image/png", note: "a picture", data: "aGk=" } },
    { content: [{ type: "text", text: "no picture came" }], structured: { type: "image", mimeType: "image/png" }, expected: undefined },
    { content: [{ type: "text", text: "no data" }], structured: undefined, expected: undefined },
  ];
  for (const { content, structured, expected } of answers) {
    const reply = { result: { outcome: "completed", result: { content } }, structured } as unknown as OwnToolReply;
    const result = await (await register(() => reply)).get("read")!.execute("call", {}, undefined, undefined, ctx);
    assert.deepEqual(result.structuredContent, expected);
    assert.equal(Object.hasOwn(result, "structuredContent"), expected !== undefined);
    assert.deepEqual(result.content, content);
  }
});

test("Pi learns the shape of that data only from a tool that names one", async () => {
  const schema = { type: "object", properties: { output: { type: "string" } } };
  const seen = new Map<string, ToolDefinition>();
  const tools = createOwnTools({
    call: (async () => ({ tools: [] })) as unknown as OwnCall,
    kept: { read: async () => [{ name: "bash", output_schema: schema }, { name: "edit" }], write: async () => {} },
    loadSchema: async () => { throw new Error("no validator"); },
  });
  await tools.start({ registerTool: (definition) => { seen.set(definition.name, definition as ToolDefinition); }, getActiveTools: () => [], setActiveTools: () => {} });
  assert.deepEqual(seen.get("bash")!.outputSchema, schema);
  assert.equal(Object.hasOwn(seen.get("edit")!, "outputSchema"), false);
});

test("personal Pi appends the same view row and bytes with or without display details", () => {
  const message = { role: "toolResult", content: [{ type: "text", text: "same text" }] } as const;
  const plain = { id: "result", entry: { type: "message", message } };
  const withDisplay = { ...plain, entry: { ...plain.entry, message: { ...message, details: { [DISPLAY]: { diff: "display only" } } } } };
  const clean = (row: unknown) => withoutToolDetails([row] as Parameters<typeof withoutToolDetails>[0]);
  assert.equal(JSON.stringify(clean(withDisplay)), JSON.stringify(clean(plain)));
  assert.equal(withDisplay.entry.message.details[DISPLAY].diff, "display only");
});
