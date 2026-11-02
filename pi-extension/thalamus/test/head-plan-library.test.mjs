import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { load } from "../vendor/compaction-view/index.mjs";
import { renderWithPlan } from "../head/plan.mjs";

// The module builds each case's plan and records the texts the view library itself
// renders for it (neutral::plan::tests::the_render_vectors_are_what_the_library_renders).
// Rendering the plan here, with the library's own reply cleaning, must give the model
// exactly those texts.
const vectors = JSON.parse(readFileSync(new URL("./vectors/render-plan-pi.json", import.meta.url), "utf8"));

const resultText = (message) =>
  typeof message.content === "string"
    ? message.content
    : message.content.filter((block) => block.type === "text").map((block) => block.text).join("\n");

// The texts the model sees, one list per source entry as the library counts them: a
// tool call's result text sits with the message holding the call, at the call's place.
function textsBySource(messages, sources) {
  const results = new Map(messages.filter((m) => m.role === "toolResult").map((m) => [m.toolCallId, m]));
  return messages.flatMap((message, index) => {
    if (message.role === "toolResult") return [];
    const texts = [];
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
  const clean = (text) => {
    const answer = library.call("clean_reply", { text });
    assert.ok(answer.ok, JSON.stringify(answer));
    return answer.ok.text;
  };
  const toMessages = (entry) => (entry.type === "message" ? [entry.message] : []);
  assert.ok(vectors.cases.length > 0);
  for (const vector of vectors.cases) {
    const rows = vector.rows.map((entry) => ({ id: entry.id, entry }));
    const { messages, sources } = renderWithPlan(rows, vector.plan, { clean, toMessages });
    assert.deepEqual(textsBySource(messages, sources), vector.expected, vector.name);
  }
});
