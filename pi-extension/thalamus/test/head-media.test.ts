import assert from "node:assert/strict";
import test from "node:test";
import { imageEdge, inventory, measure, overLimits, placedByPath, placedByRender, withNotes } from "../head/media.ts";
import { createStep } from "../head/step.ts";
import type { EntryReader, StepOptions } from "../head/step.ts";
import type { ToMessages } from "../head/plan.ts";
import type { AgentMessage } from "../host.ts";
import type { TestEntry } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// A PNG header of a known size, as base64: only what the side check reads.
function png(width: number, height: number) {
  const bytes = Buffer.alloc(33);
  Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]).copy(bytes, 0);
  bytes.writeUInt32BE(13, 8);
  bytes.write("IHDR", 12, "latin1");
  bytes.writeUInt32BE(width, 16);
  bytes.writeUInt32BE(height, 20);
  return bytes.toString("base64");
}
const image = (data: string) => ({ type: "image", data, mimeType: "image/png" });

// A person's message with two images, a reply calling a tool, and the tool's result
// holding text and a screenshot. The person's second image is the screenshot's bytes,
// so tying images to entries by their bytes has to tell the two apart.
const shot = png(300, 300);
const entries: TestEntry[] = [
  { type: "message", id: "u1", parentId: null, message: { role: "user", content: [{ type: "text", text: "look" }, image(png(100, 100)), image(shot)] } },
  { type: "message", id: "a1", parentId: "u1", message: { role: "assistant", content: [{ type: "toolCall", id: "call_1", name: "shot", arguments: {} }] } },
  { type: "message", id: "t1", parentId: "a1", message: { role: "toolResult", toolCallId: "call_1", toolName: "shot", content: [{ type: "text", text: "here" }, image(shot)], isError: false } },
];
function manager() {
  const byId = new Map(entries.map((entry) => [entry.id, entry]));
  return fake<EntryReader>({ getLeafId: () => "t1", getEntry: (id: string) => byId.get(id) });
}
// What a context handler gets: copies of Pi's messages.
const handed = () => structuredClone(entries.map((entry) => (entry as unknown as { message: AgentMessage }).message));

test("a request's images are measured, and tied to their entries by their bytes", () => {
  const limits = { count: { max: 2 }, long_edge_above: [{ above: 2, px: 200 }] };
  const summary = measure(handed(), limits);
  assert.equal(summary.images, 3);
  assert.equal(summary.edge, 300);
  assert.deepEqual(overLimits(limits, summary), [
    { limit: "count", value: 2, actual: 3 },
    { limit: "long_edge_above", value: 200, actual: 300 },
  ]);
  assert.deepEqual(inventory(handed(), placedByPath(handed(), manager())).map(({ mid, part }) => [mid, part]), [
    ["u1", "media:0"], ["u1", "media:1"], ["a1", "call:call_1/1"],
  ]);
});

test("the module's rows go out as notes, in a person's message and in a tool result", () => {
  const messages = handed();
  const noted = withNotes(messages, placedByPath(messages, manager()), [
    { mid: "u1", part: "media:1", note: "[an image]" },
    { mid: "a1", part: "call:call_1/1", note: "[a screenshot]" },
  ]);
  assert.deepEqual((noted[0] as Observed).content[2], { type: "text", text: "[an image]" });
  assert.deepEqual((noted[0] as Observed).content[1], (messages[0] as Observed).content[1]);
  assert.deepEqual((noted[2] as Observed).content[1], { type: "text", text: "[a screenshot]" });
  assert.equal(noted[1], messages[1]);
  assert.throws(() => withNotes(messages, placedByPath(messages, manager()), [{ mid: "u1", part: "media:5", note: "x" }]), { code: "media_note_unplaced" });
});

const toMessages: ToMessages = (entry) => (entry.type === "message" ? [entry.message] : []);
const clean = async () => (text: string) => text;
type TestStep = { render(event: unknown, manager: EntryReader, timing?: unknown, model?: string): Promise<Observed> };
function stepWith(answer: (payload: Observed) => unknown) {
  const calls: Observed[] = [];
  const refusals: Observed[] = [];
  let limits: unknown;
  const connection = {
    step: async (payload: Observed) => { calls.push(payload); return answer(payload); },
    stepRefused: async (payload: unknown) => { refusals.push(payload); return {}; },
    available: async () => {},
    inOutage: () => false,
    outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
  };
  const step = createStep(fake<StepOptions>({
    connection, helpers: { toMessages }, clean,
    media: { get: () => limits, set: (value: unknown) => { limits = value; } },
  })) as unknown as TestStep;
  return { step, calls, refusals };
}
const asks = (calls: Observed[]) => calls.filter((call) => call.ask !== undefined).map((call) => ({ phase: call.phase, over: call.media_over }));

test("a request under every limit asks the module nothing about its images", async () => {
  const { step, calls } = stepWith(() => ({ per_request: true, media_limits: { count: { max: 600 } } }));
  assert.equal(await step.render({ messages: handed() }, manager()), undefined);
  assert.deepEqual(asks(calls), []);
});

test("over a stated limit with no view to bring, the request takes the module's notes", async () => {
  const { step, calls } = stepWith((payload) => {
    if (payload.ask === undefined) return { per_request: true, media_limits: { count: { max: 2 } } };
    if (payload.phase === undefined) return { media_outcome: "nothing" };
    return { media_outcome: "replace", media_replacements: [{ mid: "u1", part: "media:0", reason: "request_cap", note: "[an earlier image]" }] };
  });
  const messages = await step.render({ messages: handed() }, manager());
  const over = [{ limit: "count", value: 2, actual: 3 }];
  assert.deepEqual(asks(calls), [{ phase: undefined, over }, { phase: "fallback", over }]);
  assert.deepEqual(messages[0].content[1], { type: "text", text: "[an earlier image]" });
});

test("a request the module's last resort can't bring under its limits is refused with the limit it breaks", async () => {
  const { step, refusals } = stepWith((payload) => {
    if (payload.ask === undefined) return { per_request: true, media_limits: { count: { max: 2 } } };
    return payload.phase === undefined ? { media_outcome: "nothing" } : { media_outcome: "refused", refused: "media_too_large" };
  });
  await assert.rejects(step.render({ messages: handed() }, manager()), { code: "media_too_large", message: "count" });
  assert.deepEqual(refusals, [{ reason: "media_too_large", detail: "count" }]);
});

// A rendered request's images are placed from the render's own provenance: only the
// entries the request shows are read, never Pi's path, and an entry holding the same
// image twice is matched occurrence for occurrence.
test("a rendered request's images are placed from its provenance, reading only its own entries", () => {
  const twice: TestEntry = { type: "message", id: "u2", parentId: "t1", message: { role: "user", content: [image(shot), { type: "text", text: "again" }, image(shot)] } };
  const all = [...entries, twice];
  const read: string[] = [];
  const reader = fake<EntryReader>({
    getLeafId: () => { throw new Error("placing a rendered request must not walk Pi's path"); },
    getEntry: (id: string) => { read.push(id); return all.find((entry) => entry.id === id); },
  });
  // A short window: the tool call, its result and the newest message.
  const window = structuredClone([entries[1]!, entries[2]!, twice].map((entry) => (entry as unknown as { message: AgentMessage }).message));
  const placed = placedByRender(window, { sources: ["a1", "t1", "u2"], owners: [undefined, "a1", undefined] }, reader);
  assert.deepEqual(inventory(window, placed).map(({ mid, part }) => [mid, part]), [
    ["a1", "call:call_1/1"], ["u2", "media:0"], ["u2", "media:1"],
  ]);
  assert.deepEqual([...new Set(read)].sort(), ["t1", "u2"]);
});

test("an image that breaks only a limit of its own is refused with no detail, never count", async () => {
  const { step, refusals } = stepWith((payload) => {
    if (payload.ask === undefined) return { per_request: true, media_limits: { image_formats: ["jpeg"] } };
    return { media_outcome: "refused", refused: "media_too_large" };
  });
  await assert.rejects(step.render({ messages: handed() }, manager()), { code: "media_too_large" });
  // The error contract has no detail for an image's own limit, so none is sent.
  assert.deepEqual(refusals, [{ reason: "media_too_large" }]);
});

test("notes that leave the request over a limit are refused, not sent", async () => {
  // The module names one image, but the request still holds more than the count allows.
  const { step, refusals } = stepWith((payload) => {
    if (payload.ask === undefined) return { per_request: true, media_limits: { count: { max: 1 } } };
    if (payload.phase === undefined) return { media_outcome: "nothing" };
    return { media_outcome: "replace", media_replacements: [{ mid: "u1", part: "media:0", reason: "request_cap", note: "[an earlier image]" }] };
  });
  await assert.rejects(step.render({ messages: handed() }, manager()), { code: "media_too_large", message: "count" });
  assert.deepEqual(refusals, [{ reason: "media_too_large", detail: "count" }]);
});

test("a note longer than its image that crosses the request size is refused", async () => {
  const handedBytes = measure(handed(), {}).media_bytes + measure(handed(), {}).other_bytes;
  const { step, refusals } = stepWith((payload) => {
    if (payload.ask === undefined) return { per_request: true, media_limits: { image_formats: ["jpeg"], request_bytes: handedBytes } };
    return { media_outcome: "replace", media_replacements: [
      { mid: "u1", part: "media:0", reason: "format", note: "x".repeat(handedBytes) },
      { mid: "u1", part: "media:1", reason: "format", note: "y" },
      { mid: "a1", part: "call:call_1/1", reason: "format", note: "z" },
    ] };
  });
  await assert.rejects(step.render({ messages: handed() }, manager()), { code: "media_too_large", message: "request_bytes" });
  assert.deepEqual(refusals, [{ reason: "media_too_large", detail: "request_bytes" }]);
});

// A JPEG whose complete frame header follows an application block; `truncated` cuts the
// frame header short of the length it declares. The module's reader doesn't read a header
// cut short, and neither does the extension's.
test("a JPEG's side is read only from a complete frame header", () => {
  const jpeg = (truncated: boolean) => {
    const frame = Buffer.from([0xff, 0xc0, 0x00, 0x11, 0x08, 3000 >> 8, 3000 & 0xff, 4000 >> 8, 4000 & 0xff,
      0x03, 0x01, 0x22, 0x00, 0x02, 0x11, 0x01, 0x03, 0x11, 0x01]);
    return Buffer.concat([Buffer.from([0xff, 0xd8, 0xff, 0xe1, 0x00, 202]), Buffer.alloc(200),
      truncated ? frame.subarray(0, 9) : frame]).toString("base64");
  };
  assert.equal(imageEdge(jpeg(false)), 4000);
  assert.equal(imageEdge(jpeg(true)), undefined);
});

// Notes an earlier last resort chose come back on every full answer, and Pi's own
// messages go out with them; a note for an image the request no longer shows is skipped.
test("a full answer's kept notes go out in place of their images", async () => {
  const { step, calls } = stepWith(() => ({ per_request: true, media_notes: [
    { mid: "u1", part: "media:0", note: "[an earlier image]" },
    { mid: "gone", part: "media:0", note: "[not in this request]" },
  ] }));
  const messages = await step.render({ messages: handed() }, manager());
  assert.deepEqual(messages[0].content[1], { type: "text", text: "[an earlier image]" });
  assert.equal(messages[0].content[2].type, "image");
  assert.deepEqual(asks(calls), []);
});
