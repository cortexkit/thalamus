import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { load } from "../vendor/compaction-view/index.mjs";
import { renderWithPlan } from "../head/plan.ts";
import { withRides } from "../head/step.ts";
import type { AgentMessage, SessionEntry } from "../host.ts";
import type { PlanItem } from "../wire.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// The module builds each case's plan and records the texts the view library itself
// renders for it (neutral::plan::tests::the_render_vectors_are_what_the_library_renders).
// Rendering the plan here, with the library's own reply cleaning, then putting the
// sends its tool parts list after their results, must give the model exactly those
// texts.
const vectors = JSON.parse(readFileSync(new URL("./vectors/render-plan-pi.json", import.meta.url), "utf8"));
// The llm-runner contract's own ride vectors, with the bytes its shared `rides` helper
// gives for each, recorded by the same module test.
const rideVectors = JSON.parse(readFileSync(new URL("../../../crates/thalamus-harness-module/src/neutral/vectors/rides.json", import.meta.url), "utf8"));

// Messages and vectors are read field by field, as the model and the library would see them.
const resultText = (message: Observed): string =>
  typeof message.content === "string"
    ? message.content
    : message.content.filter((block: Observed) => block.type === "text").map((block: Observed) => block.text).join("\n");

// The texts the model sees, one list per source entry as the library counts them: a
// tool call's result text sits with the message holding the call, at the call's place.
function textsBySource(messages: Observed[], sources: string[]) {
  const results = new Map(messages.filter((m) => m.role === "toolResult").map((m) => [m.toolCallId, m]));
  return messages.flatMap((message, index) => {
    if (message.role === "toolResult") return [];
    const texts: string[] = [];
    if (typeof message.content === "string") {
      if (message.content !== "") texts.push(message.content);
    } else {
      for (const block of message.content) {
        if (block.type === "text" && block.text !== "") texts.push(block.text);
        if (block.type === "toolCall" && results.has(block.id)) texts.push(resultText(results.get(block.id)));
      }
    }
    return [{ source: sources[index], texts }];
  });
}

test("the_plan_renders_what_the_library_renders", async () => {
  const library = await load();
  const clean = (text: string) => {
    const answer: Observed = library.call("clean_reply", { text });
    assert.ok(answer.ok, JSON.stringify(answer));
    return answer.ok.text;
  };
  const toMessages = (entry: SessionEntry) => (entry.type === "message" ? [entry.message] : []);
  assert.ok(vectors.cases.length > 0);
  for (const vector of vectors.cases) {
    const rows = vector.rows.map((entry: SessionEntry) => ({ id: entry.id, entry }));
    const { messages, sources, owners } = renderWithPlan(rows, vector.plan, { clean, toMessages });
    const sent = withRides(messages, vector.plan.items, owners);
    assert.deepEqual(textsBySource(sent, sources), vector.expected, vector.name);
    if (vector.entries) {
      // The WebAssembly build plans the same parts and rides at the same plan version.
      const planned: Observed = library.call("plan_at", { version: vector.version, entries: vector.entries, edits: vector.edits });
      assert.ok(planned.ok, JSON.stringify(planned));
      assert.deepEqual(planned.ok.items, vector.plan.items, vector.name);
    }
  }
});

test("rides land where the shared helper puts them, on the helper's own vectors", () => {
  // One tool call of entry `a` carrying the case's rides, each landed since rides record
  // their forms.
  const listed = (texts: string[]): PlanItem[] => [{ item: "entry", ordinal: 1, mid: "a", parts: [{ id: "call", prefix: false,
    rides: texts.map((text, index) => ({ index, sender: "notifier", send_id: `send-${index}`, forms: ["tool_result"], text, text_bytes: text.length })) }] }];
  const carried = (content: unknown, texts: string[]) =>
    (withRides([fake<AgentMessage>({ role: "toolResult", toolCallId: "call", content })], listed(texts), ["a"])[0] as Observed).content;
  for (const vector of rideVectors.strings) {
    // A result given as a string is one text block once a ride follows it.
    const expected = vector.rides.length === 0 ? vector.output : [{ type: "text", text: vector.expected }];
    assert.deepEqual(carried(vector.output, vector.rides), expected, vector.name);
  }
  // A vector's other items stand for images, which Pi carries as blocks of their own.
  const block = (item: Observed) => (typeof item.text === "string" ? { type: "text", text: item.text }
    : { type: "image", data: JSON.stringify(item), mimeType: "image/png" });
  assert.ok(rideVectors.content.length > 0 && rideVectors.strings.length > 0);
  for (const vector of rideVectors.content) {
    assert.deepEqual(carried(vector.input.map(block), vector.rides), vector.expected.map(block), vector.name);
  }
});
