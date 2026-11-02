import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { load } from "../vendor/compaction-view/index.mjs";
import { renderWithPlan } from "../shim/plan.mjs";

// The module builds each case's plan and records the texts the view library itself
// renders for it (neutral::plan::tests::the_render_vectors_are_what_the_library_renders).
// Rendering the plan here, with the library's own reply cleaning, must give the model
// exactly those texts.
const vectors = JSON.parse(
  readFileSync(new URL("./vectors/render-plan-opencode1.json", import.meta.url), "utf8"),
);

// The texts the model sees in a rendered OpenCode message: text parts, and each tool
// call's result where OpenCode reads it for its status. Empty separators aren't text.
function texts(message) {
  return message.parts.flatMap((part) => {
    if (part.type === "text") return part.text === "" ? [] : [part.text];
    if (part.type !== "tool") return [];
    const state = part.state;
    if (state.status === "completed") return [state.output];
    if (state.metadata?.interrupted === true && typeof state.metadata.output === "string") return [state.metadata.output];
    return [state.error];
  });
}

test("the_plan_renders_what_the_library_renders", async () => {
  const library = await load();
  const clean = (text) => {
    const answer = library.call("clean_reply", { text });
    assert.ok(answer.ok, JSON.stringify(answer));
    return answer.ok.text;
  };
  assert.ok(vectors.cases.length > 0);
  for (const vector of vectors.cases) {
    const rendered = renderWithPlan(vector.messages, vector.plan, { clean });
    const actual = rendered.map((message) => ({ source: message.info.id, texts: texts(message) }));
    assert.deepEqual(actual, vector.expected, vector.name);
  }
});
