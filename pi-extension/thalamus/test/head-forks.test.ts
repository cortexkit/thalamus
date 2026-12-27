// Forks of a head (head/forks.ts): the head's requests kept as they went out, and a
// fork's question answered from the one as of its preparation.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, readFile, readdir, rm, stat, symlink, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { answerAfter, createKeptRequests, declarations, lowered, registerForks } from "../head/forks.ts";
import type { HeadConnection } from "../head/connect.ts";
import type { AgentMessage } from "../host.ts";
import type { ForkAnswerBody, ForkTake } from "../wire.ts";
import { fake } from "./fakes.ts";
import { FakeSessionManager, fakePi, message } from "./fake-pi.ts";

const MODEL = { provider: "anthropic", id: "claude-x", api: "anthropic-messages", baseUrl: "https://example.test" };
const at = (ms: number) => new Date(ms).toISOString();
const msg = (role: string, text: string) => ({ role, content: [{ type: "text", text }] }) as unknown as AgentMessage;

test("the base is the newest kept request sent by the fork's preparation", () => {
  const kept = createKeptRequests(3);
  for (const time of [10, 20, 30, 40]) {
    kept.keep("ses", { at: time, systemText: undefined, messages: [], leaf: `e${time}`, model: MODEL as never, thinking: undefined, turnNotes: [] });
  }
  assert.equal(kept.sentBy("ses", 35)?.leaf, "e30");
  assert.equal(kept.sentBy("ses", 40)?.leaf, "e40");
  // The oldest fell out: nothing is kept that old, so the base can't be named.
  assert.equal(kept.sentBy("ses", 15), undefined);
  assert.equal(kept.sentBy("other", 99), undefined);
});

test("the head's finished answer joins the base only when it is stored by preparation and made no call", () => {
  const manager = new FakeSessionManager([
    message("u1"),
    { ...message("a1", "u1", "assistant", [{ type: "text", text: "done" }]), timestamp: at(100) },
    message("u2", "a1"),
  ]);
  (manager.byId.get("a1") as { message: { stopReason?: string } }).message.stopReason = "stop";
  assert.deepEqual(Object.keys(answerAfter(manager, "u1", 150)), ["ok", "answer"]);
  assert.deepEqual(answerAfter(manager, "u1", 50), { ok: true }, "stored after the preparation: not part of the base");
  assert.deepEqual(answerAfter(manager, "gone", 150), { ok: false }, "a base entry off the head's path");
  const calling = new FakeSessionManager([
    message("u1"),
    { ...message("a1", "u1", "assistant", [{ type: "toolCall", id: "c1", name: "bash", arguments: {} }]), timestamp: at(100) },
  ]);
  assert.deepEqual(answerAfter(calling, "u1", 150), { ok: true });
});

// A head with one kept request, a module that hands out one question, and a model that
// answers it; what each was given.
async function forked({ take, keptAt = 100, systemText, reply, firstReply, relay, sessionFile, model = MODEL,
  beforeBasePublish, interleave, request }: {
  take?: Partial<ForkTake>;
  keptAt?: number;
  systemText?: string;
  reply?: Record<string, unknown>;
  firstReply?: Record<string, unknown>;
  relay?: Partial<HeadConnection>;
  sessionFile?: string;
  model?: typeof MODEL & { headers?: Record<string, string> };
  beforeBasePublish?: () => Promise<void>;
  interleave?: (stop: () => Promise<void>) => Promise<void>;
  request?: (model: typeof MODEL, messages: AgentMessage[]) => Promise<void>;
} = {}) {
  const pi = fakePi();
  const commands = pi.commands;
  Object.assign(pi, { getThinkingLevel: () => "high", getSettings: () => ({}) });
  const answers: ForkAnswerBody[] = [];
  const fullTake: ForkTake = {
    fork_id: "fork_1", attempt: 1, session: "pi-fork-1", head: "ses", based_at_ms: 150, at: "u1",
    model: { provider: MODEL.provider, id: MODEL.id }, question: "what now?", branch: [], ...take,
  };
  const connection = fake<HeadConnection>({
    forkTake: async () => fullTake,
    forkAnswer: async (body: ForkAnswerBody) => { answers.push(body); return {}; },
    ...relay,
  });
  let now = keptAt;
  const forks = registerForks(pi, {
    connection: (id) => (id === "ses" ? connection : undefined),
    systemText: () => systemText,
    turnNotes: () => [{ after_tool_use_id: "c0", text: "note" }],
    kept: createKeptRequests(),
    beforeBasePublish,
    convertToLlm: async () => (messages) => messages,
    now: () => now,
  });
  const manager = new FakeSessionManager([message("u1")], "ses");
  const scratch = sessionFile ? undefined : await mkdtemp(join(tmpdir(), "pi-fork-test-"));
  manager.getSessionFile = () => sessionFile ?? join(scratch!, "session.jsonl");
  const calls: { model: unknown; context: { messages: AgentMessage[] }; options: Record<string, unknown> }[] = [];
  let route: unknown;
  const ctx = {
    sessionManager: manager, model,
    modelRegistry: {
      find: () => model,
      streamSimple(model: typeof MODEL, context: { messages: AgentMessage[] }, options: Record<string, unknown>) {
        const specific = calls.length === 0 && firstReply ? firstReply : reply;
        calls.push({ model, context, options });
        route = forks.route("pi-fork-1");
        return { result: async () => {
          await request?.(model, context.messages);
          return { role: "assistant", content: [{ type: "text", text: "answer" }], stopReason: "stop", ...specific };
        } };
      },
    },
  };
  const sent = [{ ...msg("system", "prompt"), toolsAdded: [{ name: "t" }], timestamp: 5 } as unknown as AgentMessage, msg("user", "u1")];
  await pi.emit("context_with_system", { type: "context_with_system", messages: sent }, ctx);
  now = 1_000;
  const command = `fork_1 1${take?.run_id ? ` ${take.run_id}` : ""}`;
  try {
    await commands.get("thalamus-fork")!.handler(command, ctx);
    await interleave?.(() => commands.get("thalamus-fork-stop")!.handler(command, ctx));
    await forks.settled();
  } finally {
    if (scratch) await rm(scratch, { recursive: true, force: true });
  }
  return { answers, calls, sent, route, connection, forks };
}

test("a fork asks the model once with the kept request and the question, naming the fork", async () => {
  const { answers, calls, sent, route, connection } = await forked();
  assert.equal(calls.length, 1);
  const [call] = calls;
  assert.equal(call!.model, MODEL);
  assert.equal(call!.context.messages[0], sent[0], "the kept messages go out as the same objects");
  assert.equal(call!.context.messages[1], sent[1]);
  assert.deepEqual(call!.context.messages.slice(2).map((m) => (m as { content: { text: string }[] }).content[0]!.text), ["what now?"]);
  assert.equal(call!.options.sessionId, "pi-fork-1");
  assert.deepEqual(call!.options.cortexkitFork, { headSessionId: "ses" });
  assert.equal(call!.options.reasoning, "high");
  assert.deepEqual(route, { head: "ses", connection, turnNotes: [{ after_tool_use_id: "c0", text: "note" }] },
    "while the question is asked, the routing accessor relays the fork on the head's connection with the base's notes");
  assert.equal(answers.length, 1);
  assert.deepEqual((answers[0] as { message: { content: unknown } }).message.content, [{ type: "text", text: "answer" }]);
  assert.ok(!("effort_applied" in answers[0]!), "no effort asked, none reported");
});

test("a later Pi uses a private saved base and won't replace a lost base after a failed question", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "pi-fork-base-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const sessionFile = join(dir, "session.jsonl");
  const baseFile = join(dir, ".thalamus-fork_1.json");
  const first = await forked({ sessionFile, systemText: "original system", reply: { content: [], stopReason: "error" } });
  assert.equal(first.calls.length, 1);
  assert.equal((await stat(baseFile)).mode & 0o777, 0o600);
  const take = { question: "second question", asked_before: true };
  const restored = await forked({ sessionFile, systemText: "unrelated system", take });
  assert.equal(restored.calls.length, 1);
  assert.deepEqual(restored.calls[0]!.context.messages.slice(0, -1), first.calls[0]!.context.messages.slice(0, -1));
  await rm(baseFile);
  const refusal = async () => {
    const { answers, calls } = await forked({ sessionFile, systemText: "unrelated system", take });
    assert.equal(calls.length, 0);
    return (answers[0] as { refused: { code: string; message: string } }).refused;
  };
  const lost = await refusal();
  assert.equal(lost.code, "fork_base_unavailable");
  assert.match(lost.message, /isn't kept/);
  // One that is there and can't be opened isn't a lost one.
  await symlink(baseFile, baseFile);
  const unread = await refusal();
  assert.equal(unread.code, "fork_base_unavailable");
  assert.match(unread.message, /can't be read or written now/);
});

test("a restored Pi fork refuses a retired endpoint even when the ids are unchanged", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "pi-fork-route-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const hits: [number, string | undefined][] = [];
  const urls = await Promise.all([0, 1].map(async (endpoint) => {
    const server = createServer((req, res) => {
      hits.push([endpoint, req.headers.authorization]);
      req.resume();
      res.end();
    });
    await new Promise<void>((ready) => server.listen(0, "127.0.0.1", ready));
    t.after(() => { server.close(); });
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    return `http://127.0.0.1:${address.port}`;
  }));
  let key = "original-dummy-key";
  const request = async ({ baseUrl }: typeof MODEL, messages: AgentMessage[]) => {
    const response = await fetch(baseUrl, { method: "POST", headers: { authorization: key }, body: JSON.stringify(messages) });
    await response.text();
  };
  const sessionFile = join(dir, "session.jsonl");
  const model = { ...MODEL, baseUrl: urls[0]!, headers: { "x-native-auth-marker": "not-for-the-base" } };
  assert.equal((await forked({ sessionFile, model, request })).calls.length, 1);
  const saved = await readFile(join(dir, ".thalamus-fork_1.json"), "utf8");
  key = "rotated-dummy-key";
  const take = { asked_before: true };
  const changed = await forked({ sessionFile, model: { ...model, baseUrl: urls[1]! }, request, take });
  assert.equal(changed.calls.length, 0, "neither the old nor the replacement endpoint may receive the fork");
  assert.equal((changed.answers[0] as { refused: { code: string } }).refused.code, "fork_base_unavailable");
  assert.doesNotMatch(saved, /x-native-auth-marker|not-for-the-base|dummy-key/);
  assert.equal((await forked({ sessionFile, model, request, take })).calls.length, 1);
  assert.deepEqual(hits, [[0, "original-dummy-key"], [0, "rotated-dummy-key"]]);
});

test("stopping a Pi fork while its save is paused prevents publication and send", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "pi-fork-stop-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let paused!: () => void;
  let release!: () => void;
  const saved = new Promise<void>((resolve) => { paused = resolve; });
  const released = new Promise<void>((resolve) => { release = resolve; });
  const fork = await forked({ sessionFile: join(dir, "session.jsonl"), take: { run_id: "run_stopped" },
    beforeBasePublish: async () => { paused(); await released; },
    interleave: async (stop) => {
      try {
        await saved;
        await stop();
      } finally { release(); }
    },
  });
  assert.equal(fork.calls.length, 0, "the stopped run must not reach the model");
  assert.deepEqual(await readdir(dir), [], "neither a published nor a temporary base survives the stop");
});

test("Pi recovers from process loss before base publication and reuses the saved bytes", { skip: process.platform === "win32" }, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "pi-fork-interrupted-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const fixture = fileURLToPath(new URL("./fixtures/interrupt-fork-base.ts", import.meta.url));
  await assert.rejects(promisify(execFile)(process.execPath, [fixture, dir]), { code: 71 });
  const baseFile = join(dir, ".thalamus-fork_1.json");
  assert.deepEqual(await readdir(dir), [".thalamus-fork_1.json.tmp"], "the stopped process never published the base");
  const sessionFile = join(dir, "session.jsonl");
  const first = await forked({ sessionFile, systemText: "when the complete base was saved",
    take: { asked_before: true }, relay: { forkBase: async ({ interrupted_base_run_id }) => {
      assert.equal(interrupted_base_run_id, "fork_run_abcdabcdabcdabcdabcdabcdabcdabcd");
      return { managed: true };
    } },
  });
  const exact = await readFile(baseFile);
  const next = await forked({ sessionFile, systemText: "later and different", take: { asked_before: true } });
  assert.equal(first.calls.length, 1);
  assert.equal(next.calls.length, 1);
  assert.deepEqual(next.calls[0]!.context.messages, first.calls[0]!.context.messages);
  assert.deepEqual(await readFile(baseFile), exact);
  assert.deepEqual(await readdir(dir), [".thalamus-fork_1.json"]);
});

test("a foreign stage does not restore an answered Pi fork's missing base", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "pi-fork-foreign-stage-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const sessionFile = join(dir, "session.jsonl");
  await writeFile(join(dir, ".thalamus-fork_1.json.tmp"), JSON.stringify({
    version: 2, fork_id: "fork_other", run_id: "fork_run_abcdabcdabcdabcdabcdabcdabcdabcd", base: {},
  }), { mode: 0o600 });
  let checks = 0;
  const result = await forked({ sessionFile, take: { asked_before: true }, relay: {
    forkBase: async () => { checks += 1; return { managed: true }; },
  } });
  assert.equal(checks, 0, "the stage does not belong to this fork");
  assert.equal(result.calls.length, 0);
  assert.equal((result.answers[0] as { refused: { code: string } }).refused.code, "fork_base_unavailable");
});

test("Windows does not use a surviving stage to restore an answered Pi fork", { skip: process.platform !== "win32" }, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "pi-fork-windows-stage-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  await writeFile(join(dir, ".thalamus-fork_1.json.tmp"), JSON.stringify({
    version: 2, fork_id: "fork_1", run_id: "fork_run_abcdabcdabcdabcdabcdabcdabcdabcd", base: {},
  }), { mode: 0o600 });
  let checks = 0;
  const result = await forked({ sessionFile: join(dir, "session.jsonl"), take: { asked_before: true }, relay: {
    forkBase: async () => { checks += 1; return { managed: true }; },
  } });
  assert.equal(checks, 0);
  assert.equal(result.calls.length, 0);
  assert.equal((result.answers[0] as { refused: { code: string } }).refused.code, "fork_base_unavailable");
});

test("Pi refuses linked, non-regular or broadly readable saved bases", { skip: process.platform === "win32" }, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "pi-fork-private-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const sessionFile = join(dir, "session.jsonl");
  const file = join(dir, ".thalamus-fork_1.json");
  assert.equal((await forked({ sessionFile })).calls.length, 1);
  const saved = await readFile(file);
  await rm(file);
  const target = join(dir, "other.json");
  await writeFile(target, saved, { mode: 0o600 });
  await symlink(target, file);
  const take = { asked_before: true };
  assert.equal((await forked({ sessionFile, take })).calls.length, 0);
  await rm(file);
  await symlink(dir, file);
  assert.equal((await forked({ sessionFile, take })).calls.length, 0);
  await rm(file);
  await writeFile(file, saved, { mode: 0o644 });
  assert.equal((await forked({ sessionFile, take })).calls.length, 0);
});

test("a Pi fork pairs a failed tool relay with an unknown result and asks the model again", async () => {
  const reports: number[] = [];
  const relayed: unknown[] = [];
  let steps = 0;
  const toolCall = { type: "toolCall", id: "c1", name: "board", arguments: { path: "a" } };
  const { calls, answers } = await forked({
    take: { run_id: "run_1", fork_tools: true, tool_calls: true },
    firstReply: { content: [toolCall], stopReason: "toolUse" },
    relay: {
      forkStep: async () => ({ step: ++steps }),
      forkReport: async ({ step }) => { reports.push(step); return { accepted: true }; },
      forkTool: async (body) => { relayed.push(body); throw new TypeError("connection reset"); },
    },
  });
  assert.deepEqual(relayed, [{ fork_id: "fork_1", run_id: "run_1", step: 1,
    name: "board", tool_call_id: "c1", arguments: { path: "a" } }]);
  assert.equal(calls.length, 2);
  assert.deepEqual(calls[1]!.context.messages.at(-1), {
    role: "toolResult", toolCallId: "c1", toolName: "board", isError: true, timestamp: 1000,
    content: [{ type: "text", text: "this call may have run; check its effects before repeating it" }],
  });
  assert.deepEqual(reports, [1, 2]);
  assert.deepEqual(answers, [{ fork_id: "fork_1", attempt: 1, run_id: "run_1", message: {
    role: "assistant", stopReason: "stop", content: [{ type: "text", text: "answer" }],
  } }]);
});

test("a stopped Pi fork reports its aborted step and the input added since its previous request", async () => {
  let markSecondRequest!: () => void;
  let finishSecondRequest!: () => void;
  const secondRequest = new Promise<void>((resolve) => { markSecondRequest = resolve; });
  const finish = new Promise<void>((resolve) => { finishSecondRequest = resolve; });
  const reports: Parameters<HeadConnection["forkReport"]>[0][] = [];
  const previous = { input: 20, cacheRead: 90, cacheWrite: 10, output: 7 };
  let steps = 0;
  const { calls, answers } = await forked({
    take: { run_id: "run_1", fork_tools: true, tool_calls: true },
    firstReply: { usage: previous, stopReason: "toolUse", content: [{ type: "toolCall", id: "c1", name: "board", arguments: {} }] },
    reply: { stopReason: "aborted", content: [{ type: "text", text: "partial" }] },
    request: async (_model, messages) => {
      if (messages.at(-1)?.role !== "toolResult") return;
      markSecondRequest();
      await finish;
    },
    interleave: async (stop) => {
      await secondRequest;
      await stop();
      finishSecondRequest();
    },
    relay: {
      forkStep: async () => ({ step: ++steps }),
      forkReport: async (report) => { reports.push(report); return { accepted: true }; },
      forkTool: async () => ({ outcome: "cancelled" }),
    },
  });
  assert.equal(steps, 2);
  assert.equal(calls.length, 2);
  assert.deepEqual(reports.map((report) => report.step), [1, 2]);
  assert.deepEqual(reports[1]!.stopped_request, { previous, appended: calls[1]!.context.messages.slice(-2) });
  assert.deepEqual(answers[0], { fork_id: "fork_1", attempt: 1, run_id: "run_1", message: reports[1]!.message });
});

test("a lowered fork effort is asked of the auth plugin, and reported only as the auth plugin says", async () => {
  // The head's request ran at high (`getThinkingLevel`), so low lowers it.
  const applied = await forked({ take: { effort: "low" }, reply: { cortexkitFork: { effortApplied: "low" } } });
  assert.deepEqual(applied.calls[0]!.options.cortexkitFork, { headSessionId: "ses", effort: "low" });
  assert.equal(applied.calls[0]!.options.reasoning, "high", "the request's own effort stays the head's");
  assert.equal((applied.answers[0] as { effort_applied?: string }).effort_applied, "low");
  const ignored = await forked({ take: { effort: "low" } });
  assert.ok(!("effort_applied" in ignored.answers[0]!), "an auth plugin that didn't lower it: nothing reported");
  const same = await forked({ take: { effort: "high" }, reply: { cortexkitFork: { effortApplied: "high" } } });
  assert.deepEqual(same.calls[0]!.options.cortexkitFork, { headSessionId: "ses" }, "not below the head's: not asked");
  assert.ok(!("effort_applied" in same.answers[0]!));
});

test("a fork's effort lowers only from an effort the head's request had", () => {
  assert.equal(lowered("low", "high"), "low");
  assert.equal(lowered("high", "xhigh"), "high");
  assert.equal(lowered("medium", "medium"), undefined);
  assert.equal(lowered("low", "minimal"), undefined);
  assert.equal(lowered("low", "off"), undefined);
  assert.equal(lowered("low", undefined), undefined);
  assert.equal(lowered(undefined, "high"), undefined);
});

test("a fork whose base was sent after its preparation is refused, and no model request is made", async () => {
  const { answers, calls } = await forked({ keptAt: 200 });
  assert.equal(calls.length, 0);
  assert.equal((answers[0] as { refused: { code: string } }).refused.code, "fork_base_unavailable");
});

test("a fork on another model than its base's is refused", async () => {
  const { answers, calls } = await forked({ take: { model: { provider: "anthropic", id: "claude-y" } } });
  assert.equal(calls.length, 0);
  assert.equal((answers[0] as { refused: { code: string } }).refused.code, "fork_base_unavailable");
});

test("a run's own system text leads the fork's request, as Pi puts it in front of the head's", async () => {
  const { calls, sent } = await forked({ systemText: "Frozen plan text" });
  const [head, ...rest] = calls[0]!.context.messages;
  assert.deepEqual(head, { role: "system", content: "Frozen plan text", toolsAdded: [{ name: "t" }], timestamp: 5 });
  assert.equal(rest[0], sent[1], "the conversation follows as the same objects");
  assert.ok(!rest.some((message) => message.role === "system"), "no other system message goes out");
});

test("a plan without system text: the fork leads with the empty text the head ran with, not the transcript's prompt", async () => {
  const { calls } = await forked({ systemText: "" });
  const [head, ...rest] = calls[0]!.context.messages;
  assert.deepEqual(head, { role: "system", content: "", toolsAdded: [{ name: "t" }], timestamp: 5 });
  assert.ok(!rest.some((message) => message.role === "system"), "the transcript's own system prompt does not go out");
});

test("the declarations in force replay each system message's removals, then its additions", () => {
  const system = (fields: Record<string, unknown>) => ({ role: "system", content: "", ...fields }) as unknown as AgentMessage;
  assert.equal(declarations([msg("user", "hi")]), undefined);
  assert.deepEqual(declarations([
    system({ toolsAdded: [{ name: "a" }, { name: "b" }], timestamp: 7 }),
    msg("user", "hi"),
    system({ toolsRemoved: [{ name: "a" }], toolsAdded: [{ name: "c" }, { name: "b", v: 2 }], timestamp: 9 }),
  ]), { toolsAdded: [{ name: "b", v: 2 }, { name: "c" }], timestamp: 7 });
});

// The loader switches versions at a run's start, and a fork the earlier version started
// may still wait on the model then. The newer version's stop command and routing accessor
// find that fork, and the earlier version keeps its connection until the fork's answer
// went to the module.
test("a fork asked across a version switch keeps its connection, route and stop", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "pi-fork-version-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const take: ForkTake = {
    fork_id: "fork_swap", attempt: 1, session: "pi-fork-swap", head: "ses", based_at_ms: 150, at: "u1",
    model: { provider: MODEL.provider, id: MODEL.id }, question: "what now?", branch: [],
  };
  // One version: its stand-in Pi, its connection, and the model calls its forks make,
  // each left waiting until the test answers it.
  function version(name: string) {
    const pi = fakePi();
    Object.assign(pi, { getThinkingLevel: () => "high", getSettings: () => ({}) });
    const answers: ForkAnswerBody[] = [];
    let closed = false;
    const connection = fake<HeadConnection>({
      forkTake: async () => take,
      forkAnswer: async (body: ForkAnswerBody) => {
        if (closed) throw Object.assign(new Error("closed"), { code: "closed" });
        answers.push(body);
        return {};
      },
    });
    const forks = registerForks(pi, {
      connection: (id) => (id === "ses" ? connection : undefined),
      systemText: () => undefined,
      turnNotes: () => [],
      kept: createKeptRequests(),
      convertToLlm: async () => (messages) => messages,
      now: () => 100,
    });
    const calls: { signal: AbortSignal; answer: (text: string) => void }[] = [];
    const ctx = {
      sessionManager: new FakeSessionManager([message("u1")], "ses"), model: MODEL,
      modelRegistry: {
        find: () => MODEL,
        streamSimple(_model: unknown, _context: unknown, options: { signal: AbortSignal }) {
          let answer!: (text: string) => void;
          const result = new Promise((resolve, reject) => {
            answer = (text) => resolve({ role: "assistant", content: [{ type: "text", text }], stopReason: "stop" });
            options.signal.addEventListener("abort", () => reject(new Error("aborted")));
          });
          calls.push({ signal: options.signal, answer });
          return { result: () => result };
        },
      },
    };
    ctx.sessionManager.getSessionFile = () => join(dir, "session.jsonl");
    // A retired version closes its connection once its forks settled, as compose's
    // `retire` does.
    const retire = async () => { await forks.settled(); closed = true; };
    return { name, pi, connection, forks, answers, calls, ctx, retire };
  }
  const old = version("old");
  await old.pi.emit("context_with_system", { type: "context_with_system", messages: [msg("user", "u1")] }, old.ctx);
  await old.pi.commands.get("thalamus-fork")!.handler("fork_swap 1", old.ctx);
  for (let tries = 0; old.calls.length === 0 && tries < 100; tries += 1) await new Promise((resolve) => setTimeout(resolve, 5));
  assert.equal(old.calls.length, 1, "the fork asked the model");

  // The switch: the newer version's commands and routing accessor replace the earlier's.
  const next = version("next");
  assert.equal(next.forks.route("pi-fork-swap")?.connection, old.connection,
    "the newer version's routing accessor relays the fork on the connection it was asked on");
  const retired = old.retire();
  old.calls[0]!.answer("the fork's answer");
  await retired;
  assert.equal(old.answers.length, 1, "the fork's answer reached the module before the connection closed");
  assert.deepEqual((old.answers[0] as { message: { content: unknown } }).message.content, [{ type: "text", text: "the fork's answer" }]);

  // A second attempt of the same fork, asked by the newer version, is stopped by the
  // newer version's stop command; so is one the earlier version still asks.
  const again = version("again");
  await again.pi.emit("context_with_system", { type: "context_with_system", messages: [msg("user", "u1")] }, again.ctx);
  await again.pi.commands.get("thalamus-fork")!.handler("fork_swap 1", again.ctx);
  for (let tries = 0; again.calls.length === 0 && tries < 100; tries += 1) await new Promise((resolve) => setTimeout(resolve, 5));
  const newest = version("newest");
  await newest.pi.commands.get("thalamus-fork-stop")!.handler("fork_swap 1", newest.ctx);
  assert.equal(again.calls[0]!.signal.aborted, true, "the newer version's stop reached the earlier version's fork");
  await again.retire();
});

// A long-lived head answers many tool-free forks. Each fork's question and answer are
// kept as the objects that went out only for the forks asked last (KEPT_BRANCHES): a fork
// asked again after many others is rebuilt from the module's text.
test("only the last few forks' native branches are kept", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "pi-fork-branches-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const pi = fakePi();
  Object.assign(pi, { getThinkingLevel: () => "high", getSettings: () => ({}) });
  const take = (forkId: string, branch: ForkTake["branch"]): ForkTake => ({
    fork_id: forkId, attempt: 1, session: `pi-${forkId}`, head: "ses", based_at_ms: 150, at: "u1",
    model: { provider: MODEL.provider, id: MODEL.id }, question: "what now?", branch,
  });
  let next = take("fork_0", []);
  let answered!: () => void;
  const connection = fake<HeadConnection>({
    forkTake: async () => next,
    forkAnswer: async () => { answered(); return {}; },
  });
  const forks = registerForks(pi, {
    connection: (id) => (id === "ses" ? connection : undefined),
    systemText: () => undefined,
    turnNotes: () => [],
    kept: createKeptRequests(),
    convertToLlm: async () => (messages) => messages,
    now: () => 100,
  });
  const sent: AgentMessage[][] = [];
  const replies: unknown[] = [];
  const ctx = {
    sessionManager: new FakeSessionManager([message("u1")], "ses"), model: MODEL,
    modelRegistry: {
      find: () => MODEL,
      streamSimple(_model: unknown, context: { messages: AgentMessage[] }) {
        sent.push(context.messages);
        const reply = { role: "assistant", content: [{ type: "text", text: "answer" }], stopReason: "stop" };
        replies.push(reply);
        return { result: async () => reply };
      },
    },
  };
  ctx.sessionManager.getSessionFile = () => join(dir, "session.jsonl");
  await pi.emit("context_with_system", { type: "context_with_system", messages: [msg("user", "u1")] }, ctx);
  const ask = async (forkTake: ForkTake) => {
    next = forkTake;
    const done = new Promise<void>((resolve) => { answered = resolve; });
    await pi.commands.get("thalamus-fork")!.handler(`${forkTake.fork_id} 1`, ctx);
    await done;
    await forks.settled();
  };
  await ask(take("fork_0", []));
  const first = replies[0];
  // Asked again at once, the fork's earlier answer goes out as the very object.
  await ask(take("fork_0", [{ question: "what now?", answer: "answer" }]));
  assert.equal(sent.at(-1)![2], replies[0], "a fork asked again at once repeats its native answer");
  for (let n = 1; n <= 40; n += 1) await ask(take(`fork_${n}`, []));
  await ask(take("fork_0", [{ question: "what now?", answer: "answer" }, { question: "what now?", answer: "answer" }]));
  const again = sent.at(-1)!;
  assert.notEqual(again[2], first, "a fork asked after 40 others still held its native branch");
  assert.notEqual(again[4], replies[1], "a fork asked after 40 others still held its native branch");
  assert.deepEqual((again[4] as { content: unknown }).content, [{ type: "text", text: "answer" }], "rebuilt from the module's text");
});
