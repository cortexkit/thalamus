import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { AssistantRow, StoredRow } from "../host.ts";
import { renderWithPlan, trace, withoutParts } from "../render.ts";
import type { Message, Part } from "../render.ts";
import { load } from "../vendor/compaction-view/index.mjs";
import type { HostPlan } from "../wire.ts";
import { fake } from "./fakes.ts";

const sample = new URL("../../../crates/thalamus-harness-module/test-vectors/server-fallback-stored-v1/", import.meta.url);
const stored = JSON.parse(readFileSync(new URL("opencode2-stored-message.json", sample), "utf8")) as AssistantRow;
const vectors = JSON.parse(readFileSync(new URL("./vectors/server-fallback-plans.json", import.meta.url), "utf8")) as {
  cases: { name: string; plan: HostPlan }[];
};
const plan = (name: string) => {
  const found = vectors.cases.find((entry) => entry.name === name);
  assert.ok(found, name);
  return found.plan;
};

// OpenCode 2.2.3 lowers native reasoning to providerMetadata and each host-run
// stored tool to a call plus a separate result message (render.test.ts). This is
// a test stand-in for that host conversion, not an auth-plugin implementation.
function request() {
  const content = stored.content.map((item) => {
    if (item.type === "reasoning") return { type: "reasoning", text: item.text, providerMetadata: { anthropic: item.native } };
    if (item.type === "text") return { type: "text", text: item.text };
    if (item.type === "tool") return { type: "tool-call", id: item.id, name: item.name, input: item.state.input };
    throw new Error("unexpected fixture content");
  });
  const tool = stored.content[3];
  assert.equal(tool.type, "tool");
  if (tool.type !== "tool" || tool.state.status !== "completed") throw new Error("fixture tool did not complete");
  const before = { id: "before", type: "user", time: { created: 1 }, text: "Before the fallback reply." };
  const after = { id: "after", type: "user", time: { created: 2 }, text: "Continue." };
  const answer = { id: "answer", type: "assistant", time: { created: 3 }, content: [{ type: "text", text: "Done." }] };
  return {
    rows: fake<StoredRow[]>([before, structuredClone(stored), after, answer]),
    messages: fake<Message[]>([
      { id: before.id, role: "user", content: [{ type: "text", text: before.text }] },
      { id: stored.id, role: "assistant", content },
      { role: "tool", content: [{ type: "tool-result", id: tool.id, name: tool.name, result: { type: "content", value: tool.state.content } }] },
      { id: after.id, role: "user", content: [{ type: "text", text: after.text }] },
      { id: answer.id, role: "assistant", content: answer.content },
    ]),
  };
}

const bytes = (value: unknown) => Buffer.from(JSON.stringify(value));
const contentOf = (messages: readonly Message[]) => {
  const reply = messages.find((message) => message.id === stored.id);
  assert.ok(reply);
  assert.ok(Array.isArray(reply.content));
  return reply.content as readonly Part[];
};
const noClean = () => { throw new Error("a non-numbered part must not invoke reply cleaning"); };

/** The real-host/constructed-response archive is immutable; checking all five
 * original hashes prevents a sample change from silently changing the contract. */
test("server fallback sample matches its original checksum manifest", () => {
  const manifest = readFileSync(new URL("SHA256SUMS", sample), "utf8").trim().split("\n");
  assert.equal(manifest.length, 5);
  for (const line of manifest) {
    const [expected, name] = line.split("  ");
    assert.equal(createHash("sha256").update(readFileSync(new URL(name!, sample))).digest("hex"), expected, name);
  }
});

/** No view and an untouched checked view preserve all five parts in host request
 * form. Boundary signature/order and genuine thinking/signature must survive;
 * usage remains local replay metadata until the auth plugin strips it. */
test("server fallback no-view and untouched-view requests preserve every part byte", () => {
  const { rows, messages } = request();
  assert.equal(withoutParts(messages, rows, undefined), messages);
  assert.deepEqual(trace(messages, rows)[1]!.ids, ["0", "1", "2", "3", "4"]);
  const original = bytes(messages);
  const rendered = renderWithPlan(messages, rows, plan("untouched"), noClean);
  assert.deepEqual(bytes(rendered), original);
  assert.deepEqual(bytes(renderWithPlan(messages, rows, plan("new_signed_strip_untouched"), noClean)), original);
  assert.deepEqual(contentOf(rendered).map((part) => part.type), ["reasoning", "reasoning", "text", "tool-call", "reasoning"]);
  for (const index of [0, 1, 4]) {
    const item = stored.content[index];
    const part = contentOf(rendered)[index];
    assert.equal(item?.type, "reasoning");
    assert.equal(part?.type, "reasoning");
    if (item?.type !== "reasoning" || part?.type !== "reasoning") throw new Error("missing fixture reasoning");
    assert.deepEqual(bytes(part.text), bytes(item.text));
    assert.deepEqual(bytes(part.providerMetadata?.anthropic), bytes(item.native));
  }
  assert.deepEqual(bytes(messages), original, "rendering must not mutate the input objects");
});

/** The checked boundary-only drop keeps genuine signed thinking and usage, without
 * rewriting either. Boundary gone with thinking kept is not established as safe
 * with the provider, according to the fixture README. */
test("server fallback accepted boundary-only drop leaves thinking and usage intact", () => {
  const { rows, messages } = request();
  const original = contentOf(messages);
  const rendered = renderWithPlan(messages, rows, plan("boundary_only_drop"), noClean);
  assert.deepEqual(bytes(contentOf(rendered)), bytes(original.slice(1)));
  assert.equal(contentOf(rendered)[0], original[1]);
});

/** Removing only usage is safe: the fixture README says the auth plugin strips it
 * on every send. Boundary and genuine thinking must keep their bytes and order. */
test("server fallback accepted usage-only drop preserves boundary and thinking", () => {
  const { rows, messages } = request();
  const rendered = renderWithPlan(messages, rows, plan("usage_only_drop"), noClean);
  assert.deepEqual(bytes(contentOf(rendered)), bytes(contentOf(messages).slice(0, 4)));
});

/** Whole-reply reasoning drop, invalidated newer signed parts, and the signed floor
 * all remove whole parts, never a signature-less marker remnant. Boundary and
 * thinking gone together is safe according to the fixture README. */
test("server fallback whole reasoning drop, new_signed strip and signed floor remove all three", () => {
  for (const name of ["whole_reasoning_drop", "new_signed_strip", "signed_floor"]) {
    const { rows, messages } = request();
    const original = contentOf(messages);
    const rendered = renderWithPlan(messages, rows, plan(name), noClean);
    assert.deepEqual(bytes(contentOf(rendered)), bytes([original[2], original[3]]), name);
  }
  const { rows, messages } = request();
  const floor = withoutParts(messages, rows, plan("signed_floor").drop);
  assert.deepEqual(bytes(contentOf(floor)), bytes(contentOf(messages).slice(2, 4)));
});

/** An accepted input edit with usage explicitly dropped or retired by new_signed
 * strip keeps the preceding boundary and genuine thinking byte-for-byte. Usage
 * gone is safe according to the fixture README. Editing a Gemini call removes that
 * call's thoughtSignature, not signatures on separate Anthropic reasoning parts. */
test("server fallback tool-input edit preserves the earlier signed reasoning", () => {
  for (const name of ["tool_input_edit_usage_drop", "tool_input_edit_strip"]) {
    const { rows, messages } = request();
    const original = contentOf(messages);
    const rendered = renderWithPlan(messages, rows, plan(name), noClean);
    const content = contentOf(rendered);
    assert.deepEqual(bytes(content.slice(0, 3)), bytes(original.slice(0, 3)));
    assert.equal(content.length, 4);
    assert.equal(content[3]?.type, "tool-call");
    if (content[3]?.type !== "tool-call") throw new Error("missing tool call");
    assert.deepEqual(content[3].input, { path: "[compacted path]" });
    assert.deepEqual(bytes(rendered.find((message) => message.role === "tool")), bytes(messages[2]));
  }
});

/** Only text and the tool result receive tag numbers. A cleaner spy backed by the
 * real clean_reply proves none of the three reasoning parts passes through text
 * cleanup, so marker text, signatures and ordering remain unchanged. */
test("server fallback numbering and reply cleaning bypass every reasoning part", async () => {
  const { rows, messages } = request();
  const original = contentOf(messages);
  const library = await load();
  const cleaned: string[] = [];
  const clean = (text: string) => {
    cleaned.push(text);
    const answer = library.call("clean_reply", { text }) as { ok?: { text: string } };
    assert.ok(answer.ok);
    return answer.ok.text;
  };
  const rendered = renderWithPlan(messages, rows, plan("numbered"), clean);
  const content = contentOf(rendered);
  assert.deepEqual(cleaned, ["I will read the project overview first.", "Done."]);
  for (const index of [0, 1, 4]) assert.deepEqual(bytes(content[index]), bytes(original[index]));
  assert.deepEqual(content[2], { type: "text", text: "\u00a72\u00a7 I will read the project overview first." });
  const result = rendered.find((message) => message.role === "tool")!.content as readonly Part[];
  assert.equal(result[0]?.type, "tool-result");
  if (result[0]?.type !== "tool-result" || result[0].result.type !== "content") throw new Error("missing tool result");
  assert.equal(result[0].result.value[0]?.type, "text");
  assert.ok(JSON.stringify(result[0].result.value[0]).includes("\u00a73\u00a7 Read file"));
});
