import assert from "node:assert/strict";
import test from "node:test";
import { registerPreUser, registerWordlessMedia } from "../head/input.ts";
import type { HeadConnection } from "../head/connect.ts";
import type { PreUserBody } from "../wire.ts";
import { fakePi } from "./fake-pi.ts";
import { fake } from "./fakes.ts";

// A Pi `input` handler with one attached session, whose connection answers each
// pre-user request with `answer` (a function of the request) and records it.
function rig(answer: (payload: PreUserBody) => unknown) {
  const pi = fakePi();
  const requests: { payload: PreUserBody; deadline: number }[] = [];
  const notices: { text: string; level: unknown }[] = [];
  const errors: string[] = [];
  const connection = fake<HeadConnection>({
    async preUser(payload: PreUserBody, deadline: number) {
      requests.push({ payload, deadline });
      return answer(payload);
    },
  });
  registerPreUser(pi, {
    session: (id) => (id === "attached" ? { connection } : undefined),
    onError: (error) => errors.push((error as Error).message),
  });
  const input = async (event: object, id = "attached") => (await pi.emit("input", { type: "input", ...event }, {
    sessionManager: { getSessionId: () => id },
    ui: { notify: (text: string, level: unknown) => notices.push({ text, level }) },
  }))[0];
  return { input, requests, notices, errors };
}

test("a_typed_message_takes_the_hooks_text_before_pi_stores_it", async () => {
  const r = rig(({ blocks }: PreUserBody) => ({ blocks: [`HOOKED: ${blocks[0]}`] }));
  const result = await r.input({ text: "hello", source: "interactive", images: [{ type: "image" }] });
  assert.deepEqual(result, { action: "transform", text: "HOOKED: hello" });
  assert.deepEqual(r.requests[0].payload.blocks, ["hello"]);
  assert.ok(r.requests[0].deadline > r.requests[0].payload.deadline_ms, "the exchange outlasts the hooks");
});

test("the_modules_messages_an_extensions_and_an_unattached_session_skip_the_hooks", async () => {
  const r = rig(() => assert.fail("the hooks ran"));
  // The module, the only client of a head's RPC pipe, gives Pi the runner's deliveries:
  // they passed the hooks when the runner wrote them.
  assert.equal(await r.input({ text: "delivered", source: "rpc" }), undefined);
  assert.equal(await r.input({ text: "another extension's", source: "extension" }), undefined);
  assert.equal(await r.input({ text: "elsewhere", source: "interactive" }, "other"), undefined);
  assert.equal(r.requests.length, 0);
});

test("an_unchanged_or_failed_answer_leaves_the_message_as_typed", async () => {
  assert.equal(await rig(({ blocks }: PreUserBody) => ({ blocks })).input({ text: "same", source: "interactive" }), undefined);
  assert.equal(await rig(() => ({ blocks: null })).input({ text: "late", source: "interactive" }), undefined);
  assert.equal(await rig(() => ({ blocks: ["a", "b"] })).input({ text: "odd", source: "interactive" }), undefined);
  const failing = rig(() => { throw new Error("unreachable"); });
  assert.equal(await failing.input({ text: "down", source: "interactive" }), undefined);
  assert.deepEqual(failing.errors, ["unreachable"]);
});

test("a_hook_planned_refuse_refuses_the_message_and_says_so", async () => {
  const r = rig(() => ({ refused: "pre_user_unavailable" }));
  assert.deepEqual(await r.input({ text: "held", source: "interactive" }), { action: "handled" });
  assert.equal(r.notices.length, 1);
  assert.match(r.notices[0].text, /pre_user_unavailable/);
  assert.doesNotMatch(r.notices[0].text, /held/, "the notice repeats no message text");
});

test("a_photo_sent_without_words_is_stored_without_an_empty_text", async () => {
  const pi = fakePi();
  registerWordlessMedia(pi, { session: (id) => (id === "attached" ? {} : undefined) });
  const photo = { type: "image", data: "YWJj", mimeType: "image/png" };
  const ended = async (role: string, content: unknown, id = "attached") => (await pi.emit("message_end",
    { type: "message_end", message: { role, content, timestamp: 1 } },
    { sessionManager: { getSessionId: () => id } }))[0];
  assert.deepEqual(await ended("user", [{ type: "text", text: "" }, photo, photo]),
    { message: { role: "user", content: [photo, photo], timestamp: 1 } });
  // Words, and Pi's own note about a resized image, stay as they are.
  assert.equal(await ended("user", [{ type: "text", text: "look" }, photo]), undefined);
  assert.equal(await ended("user", [{ type: "text", text: "\n\n[Image: original 9x9, displayed at 3x3.]" }, photo]), undefined);
  // Nothing else loses a block: a message without a photo, one that isn't the person's, and
  // one of a session this extension doesn't serve.
  assert.equal(await ended("user", [{ type: "text", text: "" }]), undefined);
  assert.equal(await ended("user", ""), undefined);
  assert.equal(await ended("toolResult", [{ type: "text", text: "" }, photo]), undefined);
  assert.equal(await ended("user", [{ type: "text", text: "" }, photo], "other"), undefined);
});
