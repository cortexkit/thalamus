import assert from "node:assert/strict";
import test from "node:test";
import { makePayload, percentile, SIZES } from "./payload.mjs";

for (const { label, bytes } of SIZES) {
  test(`nested JSON has exactly ${label} bytes and bounded text parts`, () => {
    const payload = makePayload(bytes);
    assert.equal(Buffer.byteLength(JSON.stringify(payload)), bytes);
    assert.ok(payload.messages.length > 10);
    assert.ok(payload.messages.some((message) => message.role === "assistant"));
    assert.ok(payload.messages.some((message) => message.parts.some((part) => part.type === "tool")));
    for (const message of payload.messages) {
      for (const part of message.parts) {
        const text = part.type === "tool" ? part.state.output : part.text;
        assert.ok(text.length < 10 * 1024, `oversized text part: ${text.length}`);
      }
    }
  });
}

test("nearest-rank quantiles preserve signed paired differences", () => {
  assert.equal(percentile([3, -2, 1, 4], 0.5), 1);
  assert.equal(percentile([3, -2, 1, 4], 0.99), 4);
});
