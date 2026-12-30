// A request joined from the session's last one (stitch.ts).
import assert from "node:assert/strict";
import { test } from "node:test";
import type { Message } from "../render.ts";
import { withoutUnsignedReasoning } from "../render.ts";
import { createStitcher } from "../stitch.ts";
import type { RenderedUnder } from "../stitch.ts";
import { fake } from "./fakes.ts";

const message = (value: object) => fake<Message>(value);
const user = (id: string, text: string) => message({ id, role: "user", content: [{ type: "text", text }] });
const reply = (id: string, text: string, call?: string) => message({
  id, role: "assistant",
  content: [{ type: "text", text }, ...(call ? [{ type: "tool-call", id: call, name: "read", input: {} }] : [])],
});
const result = (call: string, text: string) => message({ role: "tool", content: [{ type: "tool-result", id: call, name: "read", result: { type: "text", value: text } }] });

const under: RenderedUnder = { numbered: true, view: 4, generation: 2, marker: null, epoch: 3, route: "anthropic/claude-opus-5-5" };
const clean = (text: string) => text.replace(/^§\d+§ /, "");
const asIs = { finish: (messages: readonly Message[]) => messages };
// Join `handed` from what `stitcher` keeps for the session, as the hook does: prepare,
// then render.
function join(stitcher: ReturnType<typeof createStitcher>, session: string, renders: RenderedUnder | undefined, handed: readonly Message[],
  appended: { finish(messages: readonly Message[], calls: ReadonlyMap<string, number>): readonly Message[] } = asIs) {
  const prepared = stitcher.prepare(session, renders, handed, (renders ?? under).route);
  return "not" in prepared ? prepared : { messages: prepared.render(clean, appended), tail: prepared.tail, prepared };
}
const texts = (messages: readonly Message[]) => JSON.stringify(messages);

test("a request is the messages sent before, as they were, and its new ones numbered on", () => {
  const stitcher = createStitcher();
  const first = [user("msg_1", "hi")];
  const sent = [message({ id: "msg_1", role: "user", content: [{ type: "text", text: "§7§ hi" }] })];
  stitcher.keep("ses", under, first, sent, 8);
  // The model wrote a number of its own in front of its reply; it is cleaned off.
  const handed = [...first, reply("msg_2", "§9§ reading", "call_1"), result("call_1", "contents"), user("msg_3", "thanks")];
  const joined = join(stitcher, "ses", under, handed);
  assert.ok("messages" in joined);
  assert.equal(joined.tail, 3);
  assert.equal(joined.messages[0], sent[0], "what was sent goes out as the same object");
  assert.equal(texts(joined.messages.slice(1)), texts([
    message({ id: "msg_2", role: "assistant", content: [{ type: "text", text: "§8§ reading" }, { type: "tool-call", id: "call_1", name: "read", input: {} }] }),
    message({ role: "tool", content: [{ type: "tool-result", id: "call_1", name: "read", result: { type: "text", value: "§9§ contents" } }] }),
    message({ id: "msg_3", role: "user", content: [{ type: "text", text: "§10§ thanks" }] }),
  ]));
});

test("what the module delivered with the new messages is added to them once numbered", () => {
  const stitcher = createStitcher();
  const first = [user("msg_1", "hi")];
  stitcher.keep("ses", under, first, first, 8);
  const seen: string[] = [];
  const joined = join(stitcher, "ses", under, [...first, user("msg_2", "more")], {
    finish(messages) {
      seen.push(texts(messages));
      return [...messages, message({ role: "system", content: [{ type: "text", text: "a note" }] })];
    },
  });
  assert.ok("messages" in joined);
  assert.deepEqual(seen, [texts([message({ id: "msg_2", role: "user", content: [{ type: "text", text: "§8§ more" }] })])]);
  assert.equal(joined.messages.length, 3);
  assert.equal(joined.tail, 1);
});

test("an appended reply keeps its section signs as the kept request's plan says", () => {
  const signs = (text: string, keeps: boolean) => (keeps ? text : text.replaceAll("§", ""));
  for (const [signsAbove, shown] of [[undefined, "§8§  433 BGB"], [7, "§8§ § 433 BGB"]] as const) {
    const stitcher = createStitcher();
    const renders = signsAbove === undefined ? under : { ...under, signsAbove };
    const first = [user("msg_1", "hi")];
    stitcher.keep("ses", renders, first, first, 8, { system: "text", tools: {} });
    const prepared = stitcher.prepare("ses", renders, [...first, reply("msg_2", "§ 433 BGB")], under.route);
    assert.ok(!("not" in prepared));
    assert.equal(prepared.held?.signs, signsAbove === undefined ? undefined : true);
    const [, appended] = prepared.render(signs, asIs);
    assert.equal(texts([appended!]), texts([reply("msg_2", shown)]));
  }
  const stitcher = createStitcher();
  stitcher.keep("ses", under, [user("msg_1", "hi")], [user("msg_1", "hi")], 8);
  assert.deepEqual(stitcher.prepare("ses", { ...under, signsAbove: 7 }, [user("msg_1", "hi"), user("msg_2", "on")], under.route), { not: "epoch_changed" });
});

test("a session without a compaction plan appends its new messages unnumbered", () => {
  const stitcher = createStitcher();
  const plain = { ...under, numbered: false, view: null };
  const first = [user("msg_1", "hi")];
  stitcher.keep("ses", plain, first, first, undefined);
  const joined = join(stitcher, "ses", plain, [...first, reply("msg_2", "hello")]);
  assert.ok("messages" in joined);
  assert.equal(texts(joined.messages.slice(1)), texts([reply("msg_2", "hello")]));
});

test("a request can't be joined when nothing is kept or what it was rendered under changed", () => {
  const stitcher = createStitcher();
  const first = [user("msg_1", "hi")];
  const not = (other: RenderedUnder, handed: Message[] = first) => {
    const joined = join(stitcher, "ses", other, handed);
    return "not" in joined ? joined.not : undefined;
  };
  assert.equal(not(under), "nothing_kept");
  stitcher.keep("ses", under, first, first, 8);
  assert.equal(not(under), undefined, "the same request again joins, appending nothing");
  assert.equal(not({ ...under, view: 5 }), "view_changed");
  assert.equal(not({ ...under, generation: 3 }), "plan_changed");
  assert.equal(not({ ...under, marker: "msg_mk" }), "marker_changed");
  assert.equal(not({ ...under, epoch: 2 }), "epoch_changed");
  assert.equal(not({ ...under, numbered: false }), "numbering_changed");
  stitcher.forget("ses");
  assert.equal(not(under), "nothing_kept");
});

test("a request that no longer starts with the kept messages can't be joined", () => {
  const stitcher = createStitcher();
  const kept = [user("msg_1", "hi"), reply("msg_2", "reading", "call_1"), result("call_1", "contents")];
  stitcher.keep("ses", under, kept, kept, 10);
  const not = (handed: Message[]) => {
    const joined = join(stitcher, "ses", under, handed);
    return "not" in joined ? joined.not : undefined;
  };
  // An undo took the last messages away, with or without new ones after it.
  assert.equal(not(kept.slice(0, 1)), "earlier_messages_changed");
  assert.equal(not([kept[0]!, reply("msg_9", "another"), result("call_9", "x")]), "earlier_messages_changed");
  // Another result where the kept request's last one was.
  assert.equal(not([kept[0]!, kept[1]!, result("call_2", "contents")]), "earlier_messages_changed");
  // Another first message.
  assert.equal(not([user("msg_0", "hi"), kept[1]!, kept[2]!]), "earlier_messages_changed");
  assert.equal(not([...kept, user("msg_3", "next")]), undefined);
});

test("new messages aren't numbered when the last number given isn't known", () => {
  const stitcher = createStitcher();
  const first = [user("msg_1", "hi")];
  const not = (handed: Message[]) => {
    const joined = join(stitcher, "ses", under, handed);
    return "not" in joined ? joined.not : undefined;
  };
  // The plan the kept request was rendered from didn't cover its newest message.
  stitcher.keep("ses", under, first, first, undefined);
  assert.equal(not([...first, user("msg_2", "more")]), "numbers_unknown");
  assert.equal(not(first), undefined, "a request that appends nothing needs no number");
  // The kept request ends in a call whose result it doesn't hold: the call's number isn't known.
  const open = [...first, reply("msg_2", "reading", "call_1")];
  stitcher.keep("ses", under, open, open, 10);
  assert.equal(not([...open, result("call_1", "contents")]), "numbers_unknown");
  // A result whose call is in neither the kept messages nor the new ones.
  stitcher.keep("ses", under, first, first, 8);
  assert.equal(not([...first, result("call_7", "contents")]), "result_without_call");
});

test("only the sessions used last are kept", () => {
  const stitcher = createStitcher(2);
  const one = [user("msg_1", "hi")];
  for (const session of ["a", "b"]) stitcher.keep(session, under, one, one, 8);
  // Using `a` again makes `b` the one used longest ago.
  stitcher.keep("a", under, one, one, 8);
  stitcher.keep("c", under, one, one, 8);
  const kept = (session: string) => !("not" in join(stitcher, session, under, one));
  assert.deepEqual([kept("a"), kept("b"), kept("c")], [true, false, true]);
});

test("a kept request says what it holds and the numbers it counts for the new messages", () => {
  const stitcher = createStitcher();
  const head = { system: [], tools: {} };
  const first = [user("msg_1", "hi")];
  stitcher.keep("ses", under, first, first, 8, head);
  const handed = [...first, reply("msg_2", "reading", "call_1"), result("call_1", "contents"), user("msg_3", "thanks")];
  // Prepared without knowing what the request renders under: under what the kept one was.
  const prepared = stitcher.prepare("ses", undefined, handed, under.route);
  assert.ok(!("not" in prepared));
  assert.deepEqual(prepared.held, {
    generation: 2, view: 4, epoch: 3, through: "msg_1",
    tail: [{ mid: "msg_2", tags: [8, 9] }, { mid: "msg_3", tags: [10] }], next: 11,
  });
  assert.equal(prepared.next, 11);
  assert.equal(prepared.head, head);
  assert.ok(prepared.holds("msg_1") && !prepared.holds("msg_2"));
  // The calls' numbers reach whoever finishes the appended messages.
  const seen: [string, number][] = [];
  prepared.render(clean, { finish(messages, calls) { seen.push(...calls); return messages; } });
  assert.deepEqual(seen, [["call_1", 9]]);
  // Nothing is told for a kept request whose system text and tools aren't held, or whose
  // next number isn't known.
  stitcher.keep("ses", under, first, first, 8);
  assert.equal((stitcher.prepare("ses", undefined, handed, under.route) as { held?: unknown }).held, undefined);
  stitcher.keep("ses", under, first, first, undefined, head);
  assert.equal((stitcher.prepare("ses", undefined, first, under.route) as { held?: unknown }).held, undefined);
  // A session that shows no numbers needs none: it tells the appended messages that have
  // an id, with no numbers and no next number.
  stitcher.keep("ses", { ...under, numbered: false }, first, first, undefined, head);
  assert.deepEqual((stitcher.prepare("ses", undefined, handed, under.route) as { held?: unknown }).held, {
    generation: 2, view: 4, epoch: 3, through: "msg_1",
    tail: [{ mid: "msg_2", tags: [] }, { mid: "msg_3", tags: [] }],
  });
  // Not under an unknown plan generation.
  stitcher.keep("ses", { ...under, numbered: false, generation: null }, first, first, undefined, head);
  assert.equal((stitcher.prepare("ses", undefined, handed, under.route) as { held?: unknown }).held, undefined);
  // The module's digest of the kept request's tools goes back with it, so a run whose
  // tools changed is answered in full.
  stitcher.keep("ses", { ...under, numbered: false }, first, first, undefined, { ...head, digest: "0123456789abcdef" });
  assert.equal((stitcher.prepare("ses", undefined, handed, under.route) as { held?: { tools?: string } }).held?.tools, "0123456789abcdef");
});

test("a kept request holds the messages it rendered from rows below OpenCode's compaction marker", () => {
  // Past a compaction marker OpenCode hands over only the messages after it; the request
  // rendered the ones before it (from the module's rows) with a plan note after one.
  const stitcher = createStitcher();
  const marked = { ...under, marker: "msg_mk" };
  const below = user("msg_old", "before the marker");
  const note = message({ role: "system", content: [{ type: "text", text: "a plan note" }] });
  const handed = [user("msg_mk", "summary"), user("msg_new", "after the marker")];
  stitcher.keep("ses", marked, handed, [below, note, ...handed], 8);
  const prepared = stitcher.prepare("ses", marked, [...handed, user("msg_next", "more")], under.route);
  assert.ok(!("not" in prepared));
  assert.ok(prepared.holds("msg_old"), "the note's message is in what went out");
  assert.ok(prepared.holds("msg_new") && !prepared.holds("msg_next"));
});

test("a request to another provider or model is never joined from the kept one", () => {
  // Unsigned reasoning goes out to OpenAI but never to Anthropic (render.ts). A request
  // kept for OpenAI keeps it, so an Anthropic request joined from it would send it.
  const stitcher = createStitcher();
  const thought = message({
    id: "msg_2", role: "assistant",
    content: [{ type: "reasoning", text: "unsigned" }, { type: "text", text: "answer" }],
  });
  const handed = [user("msg_1", "hi"), thought, user("msg_3", "more")];
  const openai = { ...under, route: "openai/gpt-6.2-sol" };
  stitcher.keep("ses", openai, handed, withoutUnsignedReasoning(handed, "openai"), 8);
  const next = [...handed, user("msg_4", "again")];
  assert.deepEqual(stitcher.prepare("ses", undefined, next, under.route), { not: "route_changed" });
  // The other way round as well: what went out to Anthropic left the reasoning out,
  // which a request to OpenAI would keep.
  stitcher.keep("ses", under, handed, withoutUnsignedReasoning(handed, "anthropic"), 8);
  assert.deepEqual(stitcher.prepare("ses", undefined, next, openai.route), { not: "route_changed" });
  // The same provider and model still join.
  assert.ok(!("not" in stitcher.prepare("ses", undefined, next, under.route)));
});
