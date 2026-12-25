import assert from "node:assert/strict";
import test from "node:test";
import { MARK, unmarked } from "../head/mark.ts";
import type { AgentMessage } from "../host.ts";

const user = (content: unknown) => ({ role: "user", content, timestamp: 1 }) as unknown as AgentMessage;

test("a user message's first text loses one mark, and nothing else changes", () => {
  const messages = [
    user([{ type: "text", text: `${MARK}/compact now` }, { type: "text", text: `${MARK}second` }]),
    user(`${MARK}${MARK}starts with the mark`),
    { role: "assistant", content: [{ type: "text", text: `${MARK}/x` }] } as unknown as AgentMessage,
    user([{ type: "image", data: "x", mimeType: "image/png" }, { type: "text", text: "plain" }]),
  ];
  const out = unmarked(messages) as unknown as { content: unknown }[];
  assert.deepEqual(out[0].content, [{ type: "text", text: "/compact now" }, { type: "text", text: `${MARK}second` }]);
  assert.equal(out[1].content, `${MARK}starts with the mark`);
  assert.equal(out[2], messages[2]);
  assert.equal(out[3], messages[3]);
  // The messages Pi holds are never changed in place.
  assert.equal((messages[0] as unknown as { content: { text: string }[] }).content[0].text, `${MARK}/compact now`);
});

test("messages with no mark come back as the same array", () => {
  const messages = [user("hello"), user([{ type: "text", text: "/not marked" }])];
  assert.equal(unmarked(messages), messages);
});
