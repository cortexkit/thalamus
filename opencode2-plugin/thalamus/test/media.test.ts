import assert from "node:assert/strict";
import { test } from "node:test";
import type { SessionContext } from "../host.ts";
import { createThalamus } from "../index.ts";
import { added, imageEdge, inventory, measure, overLimits, rawBytes, withNotes } from "../media.ts";
import type { MediaLimits } from "../media.ts";
import type { Message } from "../render.ts";
import type { ModuleCall } from "../wire.ts";
import { fake, offeredEvent } from "./fakes.ts";
import type { Recorded } from "./fakes.ts";

// Image headers of a known size, as base64: only what `imageEdge` reads.
function png(width: number, height: number) {
  const bytes = Buffer.alloc(33);
  Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]).copy(bytes, 0);
  bytes.writeUInt32BE(13, 8);
  bytes.write("IHDR", 12, "latin1");
  bytes.writeUInt32BE(width, 16);
  bytes.writeUInt32BE(height, 20);
  return bytes.toString("base64");
}
function gif(width: number, height: number) {
  const bytes = Buffer.alloc(13);
  bytes.write("GIF89a", 0, "latin1");
  bytes.writeUInt16LE(width, 6);
  bytes.writeUInt16LE(height, 8);
  return bytes.toString("base64");
}
function webp(width: number, height: number) {
  const bytes = Buffer.alloc(30);
  bytes.write("RIFF", 0, "latin1");
  bytes.write("WEBP", 8, "latin1");
  bytes.write("VP8X", 12, "latin1");
  bytes.writeUIntLE(width - 1, 24, 3);
  bytes.writeUIntLE(height - 1, 27, 3);
  return bytes.toString("base64");
}
// A JPEG whose frame header follows an application block, as a camera's does. The frame
// header is complete: precision, sides, and three components. `truncated` cuts it short
// of the length it declares, as a damaged file would.
function jpeg(width: number, height: number, truncated = false) {
  const app = Buffer.alloc(200);
  const frame = Buffer.from([0xff, 0xc0, 0x00, 0x11, 0x08, height >> 8, height & 0xff, width >> 8, width & 0xff,
    0x03, 0x01, 0x22, 0x00, 0x02, 0x11, 0x01, 0x03, 0x11, 0x01]);
  const bytes = Buffer.concat([
    Buffer.from([0xff, 0xd8, 0xff, 0xe1]),
    Buffer.from([0x00, app.length + 2]),
    app,
    truncated ? frame.subarray(0, 9) : frame,
  ]);
  return bytes.toString("base64");
}

const image = (data: string, mediaType = "image/png") => ({ type: "media", media: { source: { type: "base64", data, mediaType } } });

test("an image's longest side is read from its PNG, GIF, WebP or JPEG header", () => {
  assert.equal(imageEdge(png(1200, 3400)), 3400);
  assert.equal(imageEdge(gif(640, 480)), 640);
  assert.equal(imageEdge(webp(1000, 2001)), 2001);
  assert.equal(imageEdge(jpeg(4000, 3000)), 4000);
  // A frame header cut short of its declared length is not read, as the module's reader
  // doesn't read it either.
  assert.equal(imageEdge(jpeg(4000, 3000, true)), undefined);
  assert.equal(imageEdge(Buffer.from("not an image").toString("base64")), undefined);
});

test("a base64 text's decoded size accounts for its padding", () => {
  assert.equal(rawBytes(Buffer.from("abcd").toString("base64")), 4);
  assert.equal(rawBytes(Buffer.from("abcde").toString("base64")), 5);
  assert.equal(rawBytes(Buffer.from("abcdef").toString("base64")), 6);
});

// A request with a person's two images, a reply that calls a tool, and the tool's result
// holding text and a screenshot.
const conversation = (): Message[] => fake<Message[]>([
  { id: "user_1", role: "user", content: [{ type: "text", text: "look" }, image(png(100, 100)), image(png(5000, 200))] },
  { id: "reply_1", role: "assistant", content: [{ type: "text", text: "taking one" }, { type: "tool-call", id: "call_1", name: "shot", input: { at: 1 } }] },
  { role: "tool", content: [{ type: "tool-result", id: "call_1", name: "shot", result: { type: "content", value: [{ type: "text", text: "here" }, image(gif(300, 300), "image/gif")] } }] },
]);

test("a request's media are measured, and named as the module resolves them", () => {
  const limits: MediaLimits = { count: { max: 600 }, long_edge_above: [{ above: 2, px: 2000 }], request_bytes: 1_000_000 };
  const summary = measure(conversation(), limits);
  assert.equal(summary.images, 3);
  assert.equal(summary.documents, 0);
  assert.equal(summary.edge, 5000);
  assert.equal(summary.item_over, false);
  // Three items is more than two, so the 2,000-pixel side applies and the 5,000 breaks it.
  assert.deepEqual(overLimits(limits, summary, 0), [{ limit: "long_edge_above", value: 2000, actual: 5000 }]);
  assert.deepEqual(inventory(conversation()).map(({ mid, part }) => [mid, part]), [
    ["user_1", "media:0"], ["user_1", "media:1"], ["reply_1", "call:call_1/1"],
  ]);
});

test("each limit is checked only where it is known, and the count counts only its kinds", () => {
  const messages = fake<Message[]>([
    { id: "u", role: "user", content: [image(png(10, 10)), { type: "media", media: { source: { type: "base64", data: "JVBERi0=", mediaType: "application/pdf" } } }] },
  ]);
  assert.deepEqual(overLimits({}, measure(messages, {}), 0), []);
  const images = { count: { max: 1, kinds: ["image" as const] } };
  assert.deepEqual(overLimits(images, measure(messages, images), 0), []);
  const both = { count: { max: 1 } };
  assert.deepEqual(overLimits(both, measure(messages, both), 0), [{ limit: "count", value: 1, actual: 2 }]);
  const bytes = { request_bytes: 10 };
  const summary = measure(messages, bytes);
  assert.deepEqual(overLimits(bytes, summary, 100), [{ limit: "request_bytes", value: 10, actual: 100 + summary.media_bytes + summary.other_bytes }]);
});

test("an image over a limit of its own is marked, whatever the request's count", () => {
  const messages = fake<Message[]>([{ id: "u", role: "user", content: [image(png(10, 10), "image/bmp")] }]);
  assert.equal(measure(messages, { image_formats: ["png", "jpeg"] }).item_over, true);
  assert.equal(measure(messages, { image_formats: ["bmp"] }).item_over, false);
  assert.equal(measure(conversation(), { image_long_edge_px: 4000 }).item_over, true);
  assert.equal(measure(conversation(), { image_bytes: 1 }).item_over, true);
});

test("a joined request's measure is the kept one's plus its appended messages'", () => {
  const limits: MediaLimits = { count: { max: 600 }, image_long_edge_px: 8000 };
  const messages = conversation();
  const whole = measure(messages, limits);
  const joined = added(measure(messages.slice(0, 2), limits), measure(messages.slice(2), limits));
  assert.deepEqual(joined, whole);
});

test("the module's rows go out as notes, in a person's message and in a tool result", () => {
  const messages = conversation();
  const noted = withNotes(messages, [
    { mid: "user_1", part: "media:1", note: "[image removed]" },
    { mid: "reply_1", part: "call:call_1/1", note: "[screenshot removed]" },
  ]);
  assert.deepEqual((noted[0]!.content as unknown[])[2], { type: "text", text: "[image removed]" });
  assert.deepEqual((noted[0]!.content as unknown[])[1], (messages[0]!.content as unknown[])[1]);
  const result = (noted[2]!.content as unknown as { result: { value: unknown[] } }[])[0]!.result;
  assert.deepEqual(result.value[1], { type: "text", text: "[screenshot removed]" });
  // What the request held before is untouched, and the reply between them is shared.
  assert.equal(((messages[0]!.content as unknown[])[2] as { type: string }).type, "media");
  assert.equal(noted[1], messages[1]);
  assert.throws(() => withNotes(messages, [{ mid: "user_1", part: "media:7", note: "x" }]), { code: "media_note_unplaced" });
});

// A stand-in module endpoint: answers each route by a function of the call's body,
// recording every call.
function module(answer: (path: string, body: Record<string, unknown>) => unknown) {
  const calls: Recorded[] = [];
  return {
    calls,
    call: fake<ModuleCall>(async (path: string, body: Record<string, unknown>) => {
      calls.push({ path, body });
      return answer(path, body);
    }),
  };
}

const plan = { managed: true, generation: 1, system_text: "You are the plan's agent.", tools: [] };
const ctx = () => fake({ session: { async context() { return []; } }, tool: {}, permission: {} });
const request = (messages: unknown[]) => fake<SessionContext>(offeredEvent({ sessionID: "ses_1", tools: {}, messages }));
const asks = (calls: Recorded[]) => calls.filter((c) => c.body.ask !== undefined).map((c) => ({ phase: c.body.phase, over: c.body.media_over }));

test("a request under every limit asks the module nothing about its media", async () => {
  const endpoint = module(() => ({ ...plan, media_limits: { count: { max: 600 }, image_long_edge_px: 8000 } }));
  const event = request(conversation());
  await createThalamus({ call: endpoint.call }).context(fake(ctx()), event);
  assert.deepEqual(asks(endpoint.calls), []);
  assert.equal(event.messages.length, 3);
});

test("over a stated limit, the request rides once, is rendered again under the view, then takes the module's notes", async () => {
  const endpoint = module((_path, body) => {
    if (body.ask === undefined) return { ...plan, media_limits: { count: { max: 2 } } };
    if (body.phase === undefined) return { media_outcome: "view", view_version: 4 };
    return { media_outcome: "replace", media_replacements: [{ mid: "user_1", part: "media:0", reason: "request_cap", note: "[an earlier image]" }] };
  });
  const event = request(conversation());
  await createThalamus({ call: endpoint.call }).context(fake(ctx()), event);
  const over = [{ limit: "count", value: 2, actual: 3 }];
  assert.deepEqual(asks(endpoint.calls), [{ phase: undefined, over }, { phase: "fallback", over }]);
  // The request was asked for in full again after the view applied.
  assert.equal(endpoint.calls.filter((c) => c.path === "/oc2/surface" && c.body.ask === undefined).length, 2);
  const first = endpoint.calls.find((c) => c.body.ask !== undefined)!.body;
  assert.deepEqual(first.inventory, inventory(conversation()));
  assert.deepEqual((event.messages[0]!.content as unknown[])[1], { type: "text", text: "[an earlier image]" });
});

test("an item only over its own limit asks for the module's notes without a ride", async () => {
  const endpoint = module((_path, body) => (body.ask === undefined
    ? { ...plan, media_limits: { image_long_edge_px: 4000 } }
    : { media_outcome: "replace", media_replacements: [{ mid: "user_1", part: "media:1", reason: "too_large", note: "[too large]" }] }));
  const event = request(conversation());
  await createThalamus({ call: endpoint.call }).context(fake(ctx()), event);
  assert.deepEqual(asks(endpoint.calls), [{ phase: undefined, over: [] }]);
  assert.deepEqual((event.messages[0]!.content as unknown[])[2], { type: "text", text: "[too large]" });
});

test("a request the module's last resort can't bring under its limits is refused with the limit it breaks", async () => {
  const endpoint = module((path, body) => {
    if (path === "/oc2/step/refused") return {};
    if (body.ask === undefined) return { ...plan, media_limits: { count: { max: 2 } } };
    return body.phase === undefined ? { media_outcome: "nothing" } : { media_outcome: "refused", refused: "media_too_large" };
  });
  await assert.rejects(createThalamus({ call: endpoint.call }).context(fake(ctx()), request(conversation())), { code: "media_too_large" });
  assert.deepEqual(endpoint.calls.filter((c) => c.path === "/oc2/step/refused").map((c) => c.body),
    [{ session_id: "ses_1", reason: "media_too_large", detail: "count" }]);
});

test("an item that breaks only its own limit is refused with no detail, never count", async () => {
  const endpoint = module((path, body) => {
    if (path === "/oc2/step/refused") return {};
    if (body.ask === undefined) return { ...plan, media_limits: { image_formats: ["jpeg"] } };
    return { media_outcome: "refused", refused: "media_too_large" };
  });
  await assert.rejects(createThalamus({ call: endpoint.call }).context(fake(ctx()), request(conversation())), { code: "media_too_large" });
  assert.deepEqual(endpoint.calls.filter((c) => c.path === "/oc2/step/refused").map((c) => c.body),
    [{ session_id: "ses_1", reason: "media_too_large" }]);
});

test("notes that leave the request over a limit are refused, not sent", async () => {
  // The module names one image, but the request still holds more than the count allows.
  const endpoint = module((path, body) => {
    if (path === "/oc2/step/refused") return {};
    if (body.ask === undefined) return { ...plan, media_limits: { count: { max: 1 } } };
    if (body.phase === undefined) return { media_outcome: "nothing" };
    return { media_outcome: "replace", media_replacements: [{ mid: "user_1", part: "media:0", reason: "request_cap", note: "[an earlier image]" }] };
  });
  await assert.rejects(createThalamus({ call: endpoint.call }).context(fake(ctx()), request(conversation())), { code: "media_too_large" });
  assert.deepEqual(endpoint.calls.filter((c) => c.path === "/oc2/step/refused").map((c) => c.body),
    [{ session_id: "ses_1", reason: "media_too_large", detail: "count" }]);
});

// Notes an earlier last resort chose come back on every full answer and go out in place of
// their items; a note for an item the request no longer shows is skipped.
test("a full answer's kept notes go out in place of their items", async () => {
  const endpoint = module(() => ({ ...plan, media_notes: [
    { mid: "user_1", part: "media:0", note: "[an earlier image]" },
    { mid: "gone", part: "media:0", note: "[not in this request]" },
  ] }));
  const event = request(conversation());
  await createThalamus({ call: endpoint.call }).context(fake(ctx()), event);
  assert.deepEqual((event.messages[0]!.content as unknown[])[1], { type: "text", text: "[an earlier image]" });
  assert.equal(((event.messages[0]!.content as unknown[])[2] as { type: string }).type, "media");
  assert.deepEqual(asks(endpoint.calls), []);
});
