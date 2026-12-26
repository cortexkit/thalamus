import test from "node:test";
import assert from "node:assert/strict";
import { setImmediate } from "node:timers/promises";
import { createEvents, registerEvents } from "../head/events.ts";
import type { LiveEvents } from "../head/events.ts";
import type { HeadSession } from "../head/bootstrap.ts";
import type { AgentMessage } from "../host.ts";
import { fakePi, FakeSessionManager } from "./fake-pi.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// The stream's handlers as these tests call them: with Pi's events made by hand, and
// mostly without the context Pi passes, which the handlers only hand on to `identify`.
// The tests' `identify` doesn't read it.
type WithoutContext<F> = F extends (event: infer E, ctx: never) => infer R ? (event?: E, ctx?: unknown) => R : F;
type TestEvents = { [Name in keyof LiveEvents]: WithoutContext<LiveEvents[Name]> };

function rig(options: Partial<Parameters<typeof createEvents>[0]> = {}) {
  const posts: Observed[] = [], scheduled: (() => void)[] = [], ids = new Map<unknown, string>();
  const events = createEvents({
    post: async (batch) => { posts.push(structuredClone(batch)); return { accepted: true }; },
    identify: (message) => ids.get(message),
    schedule: (fn) => scheduled.push(fn), retry: (fn) => scheduled.push(fn),
    // Most tests here are of the announced stream; the undeclared one opts out.
    blockOrder: () => true,
    ...options,
  }) as TestEvents;
  return { events, posts, ids,
    // Reader controls and display; use `all` to inspect the private drain and starts.
    frames: () => posts.flatMap((post) => post.batch).filter((item) =>
      item.kind !== "block_started" && item.event.type !== "display_drained"),
    blocks: () => posts.flatMap((post) => post.batch).filter((item) => item.kind === "block_started"),
    all: () => posts.flatMap((post) => post.batch),
    async drain() {
      while (scheduled.length) { scheduled.shift()!(); await setImmediate(); }
      await events.queue.flush();
    },
  };
}

// Pi's messages, with only the fields the stream reads.
const assistant = () => fake<AgentMessage>({ role: "assistant", content: [], stopReason: "stop" });
function update(events: TestEvents, message: AgentMessage, part: number, delta: string, thinking = false) {
  events.messageUpdate({ message, assistantMessageEvent: {
    type: thinking ? "thinking_delta" : "text_delta", contentIndex: part, delta,
  } });
}
const types = (frames: Observed[]) => frames.map((frame) => frame.kind === "block_started" ? "block_started" : frame.event.type);

test("attach_replay_orders_controls_before_display_reset_and_absolute_parts", async () => {
  const r = rig(), message = assistant();
  r.events.agentStart();
  r.ids.set(message, "assistant-entry");
  r.events.messageStart({ message });
  update(r.events, message, 0, "Hel");
  update(r.events, message, 0, "lo");
  update(r.events, message, 2, "Thinking", true);
  await r.drain();
  r.posts.length = 0;
  r.events.attach();
  await r.drain();
  assert.deepEqual(types(r.frames()), [
    "message_started", "display_reset", "text_delta", "reasoning_delta",
  ]);
  assert.deepEqual(r.frames().slice(2).map(({ event }) => event), [
    { type: "text_delta", mid: "assistant-entry", part: "0", delta: "Hello" },
    { type: "reasoning_delta", mid: "assistant-entry", part: "2", delta: "Thinking" },
  ]);
  const replayed = r.frames().filter((item) => item.kind === "control").length;
  r.posts.length = 0;
  r.events.attach();
  await r.drain();
  assert.equal(r.frames().filter((item) => item.kind === "control").length, replayed,
    "replaying must not add controls to the next replay");
  r.events.close();
});

test("a_tool_calls_arguments_stream_named_by_call_and_tool_and_replay_on_attach", async () => {
  const r = rig(), message = assistant();
  r.events.agentStart();
  r.ids.set(message, "assistant-entry");
  r.events.messageStart({ message });
  const partial = fake<AgentMessage>({ role: "assistant", stopReason: "stop",
    content: [{ type: "text", text: "" }, { type: "toolCall", id: "toolu_1", name: "say", arguments: {} }] });
  const input = (delta: string) => r.events.messageUpdate({ message, assistantMessageEvent: {
    type: "toolcall_delta", contentIndex: 1, delta, partial } });
  input("{\"text\":\"Hel");
  input("lo\"}");
  // A delta at an index that holds no tool call (Pi's message so far disagrees) streams nothing.
  r.events.messageUpdate({ message, assistantMessageEvent: { type: "toolcall_delta", contentIndex: 0, delta: "x", partial } });
  await r.drain();
  assert.deepEqual(r.frames().filter((item) => item.kind === "display").map(({ event }) => event), [
    { type: "tool_input_delta", mid: "assistant-entry", part: "1", tool_call_id: "toolu_1", tool_name: "say", delta: "{\"text\":\"Hel" },
    { type: "tool_input_delta", mid: "assistant-entry", part: "1", tool_call_id: "toolu_1", tool_name: "say", delta: "lo\"}" },
  ]);
  r.posts.length = 0;
  r.events.attach();
  await r.drain();
  assert.deepEqual(r.frames().filter((item) => item.kind === "display").map(({ event }) => event), [
    { type: "display_reset" },
    { type: "tool_input_delta", mid: "assistant-entry", part: "1", tool_call_id: "toolu_1", tool_name: "say", delta: "{\"text\":\"Hello\"}" },
  ]);
  r.events.close();
});

test("one_seq_spans_control_and_display_lanes_and_attach", async () => {
  const r = rig(), message = assistant();
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  update(r.events, message, 0, "text");
  r.events.toolStart({ toolCallId: "call", toolName: "read", args: { path: "x" } });
  update(r.events, message, 1, "thought", true);
  await r.drain();
  r.events.attach();
  await r.drain();
  const frames = r.all();
  assert.deepEqual(frames.map((item) => item.seq), frames.map((_, index) => index + 1));
  assert.deepEqual(new Set(frames.map((item) => item.kind)), new Set(["control", "display", "block_started"]));
  assert.equal(new Set(frames.map((item) => item._source.id)).size, 1);
  assert.deepEqual(frames.map((item) => item._source.seq), frames.map((item) => item.seq));
  r.events.close();
});

test("control_events_survive_queue_overflow", async () => {
  const r = rig({ capacity: 2, bytes: 16_384 }), message = assistant();
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  for (let i = 0; i < 20; i++) update(r.events, message, 0, "x");
  r.events.toolStart({ toolCallId: "call", toolName: "read", args: {} });
  r.events.toolEnd({ toolCallId: "call", toolName: "read", args: {}, result: { content: [] }, isError: false });
  r.events.messageEnd({ message });
  r.events.agentSettled({ aborted: false });
  assert.equal(r.events.queue.stats().overflow, true);
  assert.equal(r.posts.length, 0, "hooks never post or serialize a batch");
  await r.drain();
  assert.equal(r.posts[0].gap, true);
  assert.deepEqual(types(r.frames().filter((item) => item.kind === "control")), [
    "message_started", "tool_started", "tool_finished", "message_finished",
  ]);
  assert.equal(new Set(r.frames().map((item) => item.seq)).size, r.frames().length);
  r.events.close();
});

test("overflow_recovers_absolute_display_after_controls", async () => {
  const r = rig({ capacity: 2 }), message = assistant();
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  for (const text of ["a", "b", "c"]) update(r.events, message, 0, text);
  await r.drain();
  assert.deepEqual(types(r.frames()), ["message_started", "display_reset", "text_delta"]);
  assert.equal(r.frames().at(-1).event.delta, "abc");
  r.events.close();
});

test("controls_exceeding_one_drain_byte_budget_are_reoffered", async () => {
  const r = rig({ capacity: 1, bytes: 700 }), message = assistant();
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  for (let i = 0; i < 12; i++) {
    r.events.toolStart({ toolCallId: `call-${i}`, toolName: "read", args: {} });
  }
  await r.drain();
  const controls = r.frames().filter((item) => item.kind === "control");
  assert.equal(controls.length, 13);
  assert.equal(new Set(controls.map((item) => item.seq)).size, 13);
  assert.ok(r.frames().every((item, index, all) => !index || item.seq > all[index - 1].seq));
  assert.ok(r.posts.length > 1);
  assert.equal(r.events.queue.stats().queued, 0);
  r.events.close();
});

test("a reply of many pieces keeps one message object", async () => {
  const r = rig(), started = assistant();
  r.events.agentStart();
  r.events.messageStart({ message: started });
  // Pi hands over a copy of the reply with each piece.
  for (let i = 0; i < 100; i++) update(r.events, assistant(), 0, "a");
  update(r.events, started, 0, "b");
  assert.equal(r.events.kept(), 1);
  const ended = fake<AgentMessage>({ role: "assistant", stopReason: "stop", content: [{ type: "text", text: "a".repeat(100) + "b" }] });
  r.events.messageEnd({ message: ended });
  r.events.turnEnd({ message: ended, messageEntryId: "entry" });
  await r.drain();
  const words = r.frames().filter((item) => item.kind === "display");
  assert.equal(words.map((item) => item.event.delta).join(""), "a".repeat(100) + "b");
  assert.deepEqual(types(r.frames().filter((item) => item.kind === "control")), ["message_started", "message_finished"]);
  assert.equal(r.frames().at(-1)!.event.mid, "entry");
  r.events.close();
});

test("a call with very large arguments starts once, without them", async () => {
  const r = rig(), message = assistant();
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  const args = { path: "a.txt", content: 'ü"'.repeat(300_000) };
  r.events.toolStart({ toolCallId: "call-1", toolName: "write", args });
  await r.drain();
  const starts = r.frames().filter((item) => item.event.type === "tool_started");
  assert.equal(starts.length, 1);
  const { arguments: text, arguments_truncated: truncated } = starts[0]!.event;
  assert.equal(truncated, true);
  assert.equal(text, "");
  assert.ok(r.posts.every((post) => !post.gap));
  assert.equal(r.events.queue.stats().queued, 0);
  r.events.close();
});

test("a call whose start was missed says that its arguments are missing", async () => {
  const r = rig(), message = assistant();
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  r.events.toolEnd({ toolCallId: "call-1", toolName: "read", result: { content: "ok" } });
  await r.drain();
  const start = r.frames().find((item) => item.event.type === "tool_started")!;
  assert.equal(start.event.arguments_truncated, true);
  assert.equal(start.event.arguments, "");
  r.events.close();
});

test("overflow_recovery_does_not_overtake_a_sequence_waiting_for_a_native_id", async () => {
  const r = rig({ capacity: 1 }), first = assistant(), second = assistant();
  r.events.agentStart();
  r.ids.set(first, "first");
  r.events.messageStart({ message: first });
  update(r.events, first, 0, "first text");
  r.events.messageStart({ message: second });
  update(r.events, second, 0, "second text");
  await r.drain();
  r.events.bind(second, "second");
  await r.drain();
  const frames = r.frames();
  assert.ok(frames.every((item, index) => !index || item.seq > frames[index - 1].seq));
  assert.deepEqual(frames.filter((item) => item.event.type === "message_started").map((item) => item.event.mid),
    ["first", "second"]);
  r.events.close();
});

test("messages_wait_for_persisted_ids_without_matching_equal_text", async () => {
  const r = rig(), first = fake<AgentMessage>({ role: "user", content: "same" }), second = fake<AgentMessage>({ role: "user", content: "same" });
  const reply = assistant();
  r.events.agentStart();
  for (const message of [first, second]) {
    r.events.messageStart({ message });
    r.events.messageEnd({ message });
  }
  r.events.messageStart({ message: reply });
  update(r.events, reply, 0, "reply");
  await r.drain();
  // Live text never waits for an id; the controls do.
  assert.deepEqual(types(r.frames()), ["text_delta"]);
  const live = r.frames()[0].event.live_id;
  assert.match(live, /^live-/);
  assert.equal(r.frames()[0].event.mid, undefined);
  r.events.bind(second, "second");
  r.events.turnEnd({ message: reply, messageEntryId: "reply" });
  await r.drain();
  assert.deepEqual(types(r.frames()), ["text_delta"], "later ids cannot reorder earlier messages");
  r.ids.set(first, "first");
  r.events.turnEnd({ message: reply, messageEntryId: "reply" });
  await r.drain();
  assert.deepEqual(r.frames().filter((item) => item.event.mid).map((item) => item.event.mid),
    ["first", "first", "second", "second", "reply"]);
  assert.deepEqual(r.frames().at(-1).event, { type: "message_started", mid: "reply", live_id: live });
  assert.throws(() => r.events.bind(first, "different"), /pi_message_identity_changed/);
  r.events.close();
});

test("a_reply_streams_under_a_live_id_until_stored_across_pis_start_and_end_objects", async () => {
  const r = rig();
  const start = assistant(), partial = assistant(), final = assistant();
  r.events.agentStart();
  r.events.messageStart({ message: start });
  update(r.events, partial, 0, "Hel");
  update(r.events, partial, 0, "lo");
  r.events.messageEnd({ message: final });
  await r.drain();
  const deltas = r.frames().filter((item) => item.kind === "display");
  assert.deepEqual(deltas.map(({ event }) => event.delta), ["Hel", "lo"]);
  const live = deltas[0].event.live_id;
  assert.match(live, /^live-/);
  assert.ok(deltas.every(({ event }) => event.live_id === live && event.mid === undefined));
  assert.equal(r.frames().some((item) => item.kind === "control"), false, "no control before the id");
  // Pi stores the final object; its id turns up at the next event.
  r.ids.set(final, "reply-entry");
  r.events.toolStart({ toolCallId: "call", toolName: "read", args: {} }, {});
  await r.drain();
  const controls = r.frames().filter((item) => item.kind === "control").map(({ event }) => event);
  assert.deepEqual(controls.slice(0, 2), [
    { type: "message_started", mid: "reply-entry", live_id: live },
    { type: "message_finished", mid: "reply-entry", display_ended: true },
  ]);
  assert.equal(controls[2].type, "tool_started");
  assert.equal(controls[2].mid, "reply-entry");
  r.events.close();
});

test("a_reply_pi_never_stores_ends_with_a_reset_and_reports_nothing", async () => {
  const r = rig(), message = assistant();
  r.events.agentStart();
  r.events.messageStart({ message });
  update(r.events, message, 0, "partial");
  r.events.messageEnd({ message });
  r.events.agentSettled({ aborted: true }, {});
  await r.drain();
  assert.deepEqual(types(r.frames()), ["text_delta", "display_reset"]);
  assert.equal(r.frames().some((item) => item.kind === "control"), false);
  // The next run starts cleanly.
  r.events.agentStart();
  r.events.close();
});

// A message whose stored entry is never found (such as an extension's message Pi stores
// in a form the stream can't name) costs its own lifecycle only: the controls queued
// behind it go out once the run settles, and the next run streams as usual.
test("a_message_never_named_holds_back_only_its_own_controls", async () => {
  const r = rig(), lost = fake<AgentMessage>({ role: "custom", content: "never named" }), reply = assistant();
  const controls = () => r.frames().filter((item) => item.kind === "control").map(({ event }) => `${event.type} ${event.mid}`);
  r.events.agentStart();
  r.events.messageStart({ message: lost });
  r.events.messageEnd({ message: lost });
  r.ids.set(reply, "reply");
  r.events.messageStart({ message: reply });
  r.events.messageEnd({ message: reply });
  r.events.agentSettled({ aborted: false });
  await r.drain();
  assert.deepEqual(controls(), ["message_started reply", "message_finished reply"]);
  const next = assistant();
  r.events.agentStart();
  r.ids.set(next, "next");
  r.events.messageStart({ message: next });
  r.events.messageEnd({ message: next });
  r.events.agentSettled({ aborted: false });
  await r.drain();
  assert.deepEqual(controls().slice(2), ["message_started next", "message_finished next"]);
  r.events.close();
});

// A replay after such a run (a new connection attaches the stream) holds nothing back
// either, and the next run starts.
test("a_replay_after_a_message_never_named_leaves_the_next_run_streaming", async () => {
  const r = rig(), lost = fake<AgentMessage>({ role: "custom", content: "never named" }), reply = assistant();
  r.events.agentStart();
  r.events.messageStart({ message: lost });
  r.events.messageEnd({ message: lost });
  r.ids.set(reply, "reply");
  r.events.messageStart({ message: reply });
  r.events.messageEnd({ message: reply });
  r.events.agentSettled({ aborted: false });
  r.events.attach();
  await r.drain();
  const next = assistant();
  r.events.agentStart();
  r.ids.set(next, "next");
  r.events.messageStart({ message: next });
  r.events.messageEnd({ message: next });
  await r.drain();
  const controls = r.frames().filter((item) => item.kind === "control").map(({ event }) => `${event.type} ${event.mid}`);
  assert.deepEqual(controls.slice(-2), ["message_started next", "message_finished next"]);
  assert.equal(controls.some((control) => control.endsWith("undefined")), false, "a control without a stored id went out");
  r.events.close();
});

test("runs_are_not_reported_because_the_runner_owns_them", async () => {
  for (const aborted of [false, true]) {
    const r = rig(), message = assistant();
    r.events.agentStart();
    r.ids.set(message, "a");
    r.events.messageStart({ message });
    r.events.messageEnd({ message });
    r.events.turnEnd({ message, messageEntryId: "a" });
    r.events.agentSettled({ aborted });
    await r.drain();
    assert.deepEqual(types(r.frames()), ["message_started", "message_finished"]);
    r.events.close();
  }
});

test("tool_hooks_use_native_call_ids_and_do_not_finish_on_partial_results", async () => {
  const r = rig(), message = assistant(), args = { path: "é" };
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  const start = { toolCallId: "pi-call", toolName: "read", args };
  r.events.toolStart(start);
  r.events.toolUpdate({ ...start, partialResult: { content: [{ type: "text", text: "partial" }] } });
  await r.drain();
  assert.equal(types(r.frames()).includes("tool_finished"), false);
  const result = { content: [{ type: "text", text: "résultat" }], details: { failed: true } };
  r.events.toolEnd({ ...start, result, isError: true });
  r.events.toolEnd({ ...start, result, isError: true });
  await r.drain();
  assert.deepEqual(r.frames().find((item) => item.event.type === "tool_started").event, {
    type: "tool_started", mid: "a", tool_call_id: "pi-call", name: "read",
    arguments: '{"path":"é"}', arguments_truncated: false,
  });
  assert.deepEqual(r.frames().at(-1).event, {
    type: "tool_finished", mid: "a", tool_call_id: "pi-call", outcome: "error",
    output_bytes: 9,
  });
  assert.equal(types(r.frames()).filter((type) => type === "tool_finished").length, 1);
  assert.equal(JSON.stringify(r.posts).includes("partial"), false);
  r.events.close();
});

for (const { name, content, bytes } of [
  { name: "a single text block", content: [{ type: "text", text: "sent" }], bytes: 4 },
  { name: "multiple text blocks without separators", content: [
    { type: "text", text: "sent" },
    { type: "image", data: "aGk=", mimeType: "image/png" },
    { type: "text", text: "é🙂" },
  ], bytes: 10 },
]) {
  test(`tool_finished counts ${name} in UTF-8`, async () => {
    const r = rig(), message = assistant();
    r.events.agentStart();
    r.ids.set(message, "a");
    r.events.messageStart({ message });
    r.events.toolEnd({ toolCallId: "pi-call", toolName: "say", args: {},
      result: { content, details: { ignored: true } } });
    await r.drain();
    assert.equal(r.frames().find((item) => item.event.type === "tool_finished")?.event.output_bytes, bytes);
    r.events.close();
  });
}

test("user_and_tool_result_text_never_enters_assistant_display", async () => {
  const r = rig(), reply = assistant();
  const user = fake<AgentMessage>({ role: "user", content: "person" });
  const tool = fake<AgentMessage>({ role: "toolResult", content: [{ type: "text", text: "result" }] });
  r.events.agentStart();
  r.ids.set(user, "u");
  for (const message of [user, reply, tool]) {
    r.events.messageStart({ message });
    r.events.messageEnd({ message });
  }
  r.events.turnEnd({ message: reply, messageEntryId: "a", toolResults: [tool], toolResultEntryIds: ["t"] });
  await r.drain();
  assert.deepEqual(r.frames().filter((item) => item.event.type === "message_finished").map((item) => item.event.mid),
    ["u", "a", "t"]);
  assert.equal(r.frames().some((item) => item.kind === "display"), false);
  r.events.close();
});

test("failed_posts_retry_controls_and_rebuild_display_through_shared_batching", async () => {
  const accepted: Observed[] = [];
  let attempts = 0;
  const r = rig({ post: async (batch) => {
    if (++attempts === 1) throw new Error("offline");
    accepted.push(structuredClone(batch));
    return { accepted: true };
  } });
  const message = assistant();
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  update(r.events, message, 0, "live");
  await r.drain();
  assert.equal(attempts, 3);
  assert.equal(accepted.length, 2);
  assert.deepEqual(types(accepted[0].batch), ["message_started"]);
  assert.deepEqual(types(accepted[1].batch), ["display_reset", "block_started", "text_delta"]);
  assert.deepEqual(types(accepted.flatMap((batch) => batch.batch)),
    ["message_started", "display_reset", "block_started", "text_delta"]);
  r.events.close();
});

test("registrar_leaves_unattached_sessions_alone_and_replaces_and_closes_streams", async () => {
  const pi = fakePi(), ctx = { sessionManager: new FakeSessionManager() };
  const created: (ReturnType<typeof rig> & { attached: HeadSession & { sessionID: string } })[] = [];
  let session: HeadSession | undefined;
  const registration = registerEvents(pi, {
    head: { session: () => session },
    create: (attached) => {
      const r = rig();
      created.push({ ...r, attached });
      return r.events;
    },
  });
  await pi.emit("agent_start", {}, ctx);
  assert.equal(created.length, 0);
  session = fake<HeadSession>({ connection: {}, initial: { lineage: "l" } });
  await pi.emit("agent_start", {}, ctx);
  const message = assistant();
  created[0].ids.set(message, "a");
  await pi.emit("message_start", { message }, ctx);
  await pi.emit("message_update", { message, assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "x" } }, ctx);
  await pi.emit("tool_execution_start", { toolCallId: "call", toolName: "read", args: {} }, ctx);
  await pi.emit("tool_execution_update", { toolCallId: "call", toolName: "read", args: {}, partialResult: {} }, ctx);
  await pi.emit("tool_execution_end", { toolCallId: "call", result: {}, isError: false }, ctx);
  await pi.emit("message_end", { message }, ctx);
  await pi.emit("turn_end", { message, messageEntryId: "a" }, ctx);
  await pi.emit("agent_end", {}, ctx);
  await created[0].drain();
  await pi.emit("agent_settled", { aborted: false }, ctx);
  await created[0].drain();
  assert.equal(created[0].frames().at(-1).event.type, "message_finished");
  assert.equal(created[0].attached.sessionID, "pi-session");
  assert.equal(created[0].attached.connection, session.connection);
  session = fake<HeadSession>({ connection: {}, initial: { lineage: "next" } });
  await pi.emit("agent_start", {}, ctx);
  assert.equal(created.length, 2);
  assert.equal(created[0].events.queue.stats().queued, 0);
  const count = created[0].posts.length;
  created[0].events.agentStart();
  await created[0].drain();
  assert.equal(created[0].posts.length, count, "a replaced stream cannot post");
  await pi.emit("session_shutdown", {}, ctx);
  assert.equal(registration.events("pi-session"), undefined);
  await created[1].drain();
  assert.equal(created[1].posts.length, 0, "shutdown closes the scheduled queue");
});

// Pi's start update for one slot: `partial` is the reply so far.
function start(events: TestEvents, message: AgentMessage, type: string, contentIndex: number, partial?: AgentMessage) {
  events.messageUpdate({ message, assistantMessageEvent: { type, contentIndex, partial } });
}
// A block start as the runner reads it: flat, without the stream's sequence fields.
const starts = (frames: Observed[]) => frames.map(({ seq: _seq, _source: _s, _snapshot: _n, ...item }) => item);

test("the_ordered_display_end_follows_every_block_and_replays_with_the_finish", async () => {
  for (const enabled of [false, true]) {
    const r = rig({ blockOrder: () => enabled }), message = assistant();
    r.events.agentStart();
    r.events.messageStart({ message });
    start(r.events, message, "text_start", 0);
    start(r.events, message, "thinking_start", 1);
    r.events.messageEnd({ message });
    r.events.turnEnd({ message, messageEntryId: "reply" });
    r.events.agentSettled({ aborted: false });
    await r.drain();
    assert.deepEqual(types(r.all()), enabled
      ? ["block_started", "block_started", "message_started", "message_finished", "display_drained"]
      : ["message_started", "message_finished"]);
    const finish = { type: "message_finished", mid: "reply", ...(enabled ? { display_ended: true } : {}) };
    assert.deepEqual(r.frames().at(-1)?.event, finish);
    if (enabled) assert.deepEqual(r.all().at(-1)?.event, { type: "display_drained", mids: ["reply"] });
    r.posts.length = 0;
    r.events.attach();
    await r.drain();
    assert.deepEqual(r.frames().find(({ event }) => event.type === "message_finished")?.event, finish);
    r.events.close();
  }
});

test("block_starts_announce_each_slot_once_in_pis_order_before_its_text", async () => {
  const r = rig(), message = assistant();
  r.events.agentStart();
  r.events.messageStart({ message });
  const partial = fake<AgentMessage>({ role: "assistant", stopReason: "stop", content: [
    { type: "thinking", thinking: "" }, { type: "toolCall", id: "toolu_1", name: "read", arguments: {} },
    { type: "text", text: "" }] });
  start(r.events, message, "thinking_start", 0, partial);
  update(r.events, message, 0, "hmm", true);
  start(r.events, message, "toolcall_start", 1, partial);
  start(r.events, message, "text_start", 2, partial);
  start(r.events, message, "text_start", 2, partial);
  update(r.events, message, 2, "done");
  await r.drain();
  // The message_started control waits for Pi's stored id; live frames go under the live id.
  const live = r.frames()[0].event.live_id;
  assert.deepEqual(types(r.all()), ["block_started", "reasoning_delta", "block_started", "block_started", "text_delta"]);
  assert.deepEqual(starts(r.blocks()), [
    { kind: "block_started", part: "0", block: "reasoning", live_id: live },
    { kind: "block_started", part: "1", block: "tool_call", tool_call_id: "toolu_1", name: "read", live_id: live },
    { kind: "block_started", part: "2", block: "text", live_id: live },
  ]);
  assert.ok(r.blocks().every((item) => item.event === undefined), "block starts leave in the runner's flat form");
  r.events.close();
});

test("a_delta_whose_start_was_missed_announces_its_block_from_the_delta", async () => {
  const r = rig(), message = assistant();
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  update(r.events, message, 0, "Hel");
  update(r.events, message, 0, "lo");
  const partial = fake<AgentMessage>({ role: "assistant", stopReason: "stop",
    content: [{ type: "text", text: "Hello" }, { type: "toolCall", id: "toolu_1", name: "say", arguments: {} }] });
  r.events.messageUpdate({ message, assistantMessageEvent: { type: "toolcall_delta", contentIndex: 1, delta: "{}", partial } });
  await r.drain();
  assert.deepEqual(starts(r.blocks()), [
    { kind: "block_started", part: "0", block: "text", mid: "a" },
    { kind: "block_started", part: "1", block: "tool_call", tool_call_id: "toolu_1", name: "say", mid: "a" },
  ]);
  const order = r.all().map((item) => item.kind === "block_started" ? `start ${item.part}` : `${item.event.type} ${item.event.part ?? ""}`.trim());
  assert.deepEqual(order, ["message_started", "start 0", "text_delta 0", "text_delta 0", "start 1", "tool_input_delta 1"]);
  r.events.close();
});

test("attach_reannounces_every_block_in_order_after_the_reset_and_before_text", async () => {
  const r = rig(), message = assistant();
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  const partial = fake<AgentMessage>({ role: "assistant", stopReason: "stop", content: [
    { type: "text", text: "" }, { type: "toolCall", id: "toolu_1", name: "read", arguments: {} }, { type: "text", text: "" }] });
  start(r.events, message, "text_start", 0, partial);
  start(r.events, message, "toolcall_start", 1, partial);
  start(r.events, message, "text_start", 2, partial);
  update(r.events, message, 2, "after");
  await r.drain();
  r.posts.length = 0;
  r.events.attach();
  await r.drain();
  const display = r.all().filter((item) => item.kind !== "control")
    .map((item) => item.kind === "block_started" ? `start ${item.part}` : `${item.event.type} ${item.event.part ?? ""}`.trim());
  // The empty first text and the tool call have no words, and are announced all the same.
  assert.deepEqual(display, ["display_reset", "start 0", "start 1", "start 2", "text_delta 2"]);
  r.events.close();
});

test("words_found_only_in_the_whole_reply_follow_its_earlier_blocks", async () => {
  const r = rig();
  const message = fake<AgentMessage>({ role: "assistant", stopReason: "stop", content: [
    { type: "toolCall", id: "toolu_1", name: "read", arguments: {} }, { type: "text", text: "whole" }] });
  r.events.agentStart();
  r.ids.set(message, "a");
  r.events.messageStart({ message });
  await r.drain();
  const order = r.all().map((item) => item.kind === "block_started" ? `start ${item.part} ${item.block}` : `${item.event.type}`);
  assert.deepEqual(order, ["message_started", "start 0 tool_call", "start 1 text", "text_delta"]);
  assert.equal(r.blocks()[0].tool_call_id, "toolu_1");
  r.events.close();
});

// A whole turn with a block that never streams (hidden reasoning), a call whose arguments
// arrive whole, and many short text parts, with nothing posted until the end.
function zeroDeltaTurn(r: ReturnType<typeof rig>, message: AgentMessage, parts: number) {
  const partial = fake<AgentMessage>({ role: "assistant", stopReason: "toolUse", content: [
    { type: "thinking", thinking: "" }, { type: "toolCall", id: "toolu_1", name: "read", arguments: { path: "a" } },
    ...Array.from({ length: parts }, () => ({ type: "text", text: "" }))] });
  r.events.agentStart();
  r.events.messageStart({ message });
  start(r.events, message, "thinking_start", 0, partial);
  start(r.events, message, "toolcall_start", 1, partial);
  for (let part = 2; part < parts + 2; part++) {
    start(r.events, message, "text_start", part, partial);
    update(r.events, message, part, `w${part}`);
  }
}

test("with_block_order_undeclared_the_stream_sends_no_starts_and_keeps_its_budget", async () => {
  const r = rig({ blockOrder: () => false }), message = assistant();
  zeroDeltaTurn(r, message, 127);
  r.ids.set(message, "a");
  r.events.messageEnd({ message });
  await r.drain();
  assert.deepEqual(r.blocks(), []);
  // 127 words and the reply's two controls fit the batcher's 256 events, as they did
  // before block starts existed: no gap and no recovery.
  assert.ok(r.posts.every((post) => post.gap === false), JSON.stringify(r.posts.map((post) => post.gap)));
  r.events.close();
});

test("with_block_order_undeclared_a_reply_without_words_names_no_live_id", async () => {
  const r = rig({ blockOrder: () => false }), message = assistant();
  zeroDeltaTurn(r, message, 0);
  r.ids.set(message, "a");
  r.events.messageEnd({ message });
  await r.drain();
  const started = r.frames().find((item) => item.event.type === "message_started");
  assert.equal(started?.event.live_id, undefined, JSON.stringify(started));
  assert.deepEqual(r.blocks(), []);
  r.events.close();
});

test("a_recovered_snapshot_is_paged_within_the_routes_event_limit", async () => {
  const r = rig(), message = assistant();
  // 129 short parts with their starts overflow the queue before anything is posted.
  zeroDeltaTurn(r, message, 129);
  await r.drain();
  for (const post of r.posts) assert.ok(post.batch.length <= 256, `a post of ${post.batch.length} events`);
  const recovered = r.all().filter((item) => item._snapshot);
  const kinds = recovered.map((item) => item.kind === "block_started" ? "block_started" : item.event.type);
  assert.equal(kinds[0], "display_reset");
  assert.equal(kinds.filter((kind) => kind === "block_started").length, 131);
  assert.equal(kinds.filter((kind) => kind === "text_delta").length, 129);
  assert.ok(kinds.lastIndexOf("block_started") < kinds.indexOf("text_delta"), kinds.join(","));
  assert.ok(r.posts.length >= 2, "the snapshot continues on the next post");
  assert.equal(recovered.at(-1)?.event.delta, "w130");
  r.events.close();
});
