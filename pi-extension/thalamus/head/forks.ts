// Forks of a head: a side question answered from the head's request as of the moment the
// fork was prepared (llm-runner `fork_answer`).
//
// The module prepares a fork and, for each question, writes `/thalamus-fork <fork> <attempt> <run>`
// to this Pi as a prompt. Pi runs an extension command at once, even while the head
// streams, and writes nothing of it to the session (Pi 1.5.0 `AgentSession.prompt`). The
// command takes the question from the module and asks the model outside Pi's agent loop.
// A tool-aware fork reports each reply to the module before forwarding its calls. Nothing
// is written to the head.
//
// The request reuses the head's prompt cache: it is the head's request as of the fork's
// preparation, as it went out (its system message, tool declarations and messages, kept
// here as the objects Pi sent), then the head's finished answer to it, the fork's earlier
// questions and answers, and the question. It goes to the head's model at the head's
// thinking level, and names the fork's own session with the head beside it
// (`cortexkitFork`), so the auth plugin asks for the head's account through the routing
// accessor (head/routing.ts) and shapes the request like the head's. A base this
// fork already used is never replaced by a newer request.
import { createHash } from "node:crypto";
import { close, closeSync, constants, fsync, fsyncSync, linkSync, openSync, unlinkSync, writeFile } from "node:fs";
import { lstat, open } from "node:fs/promises";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import type { ForkRoute } from "./routing.ts";
import { reportsTaken } from "./routing.ts";
import type { HeadConnection } from "./connect.ts";
import { piResult, TOOL_OUTCOME_UNKNOWN } from "./tools.ts";
import type { AgentMessage, AssistantMessage, ExtensionAPI, ExtensionContext, PiModel, ToolCallBlock, ToolResultMessage } from "../host.ts";
import type { ForkBaseAnswer, ForkRun, ForkTake, ToolOutcome, TurnNote } from "../wire.ts";
import type { HeldPlanNote } from "./plan-notes.ts";

type ForkEffort = NonNullable<ForkTake["effort"]>;
const EFFORTS = ["low", "medium", "high", "xhigh"] as const;

// The effort a fork's question asks the auth plugin for: the module's hint when it is
// below the effort of the head's request the fork answers from, otherwise none. Pi's
// `minimal` and `off` have no effort to lower from, so they keep the head's.
export function lowered(hint: ForkEffort | undefined, head: string | undefined): ForkEffort | undefined {
  const from = EFFORTS.indexOf(head as (typeof EFFORTS)[number]);
  return hint !== undefined && from > EFFORTS.indexOf(hint) ? hint : undefined;
}

// The effort the auth plugin says the reply's request carried (`cortexkitFork.effortApplied`).
export function appliedEffort(message: unknown): ForkEffort | undefined {
  const applied = (message as { cortexkitFork?: { effortApplied?: unknown } } | null)?.cortexkitFork?.effortApplied;
  return applied === "low" || applied === "medium" || applied === "high" ? applied : undefined;
}

// How many of each session's requests are kept. A fork asks soon after it is prepared,
// so a base older than this many requests is refused.
export const KEPT_REQUESTS = 8;

// How many forks' earlier questions and answers are kept as the objects that went out,
// and how many bytes of them (as JSON) at most. The module doesn't tell this extension
// when it is done with a fork, so the forks asked longest ago are let go first; a fork
// let go of is rebuilt from the module's text when it asks again.
export const KEPT_BRANCHES = 16;
export const KEPT_BRANCH_BYTES = 8 << 20;

// One request as it went out: when, the messages Pi sent (the leading system message
// with the prompt and the tool declarations included), the newest stored entry then, the
// model and thinking level it went to, and the turn notes and plan notes the auth plugin
// placed in it.
type ThinkingLevel = ReturnType<ExtensionAPI["getThinkingLevel"]>;

export type KeptRequest = {
  at: number;
  // The run's system text, which Pi puts in the request's leading system message after
  // every extension handler (below), or nothing when the run kept Pi's own prompt.
  systemText: string | undefined;
  messages: readonly AgentMessage[];
  leaf: string | undefined;
  model: PiModel;
  thinking: ThinkingLevel | undefined;
  generation?: number;
  turnNotes: TurnNote[];
  planNotes?: HeldPlanNote[];
};

type RenderBase = Pick<KeptRequest, "messages" | "thinking" | "generation" | "turnNotes" | "planNotes">;
type RouteIdentity = Pick<PiModel, "provider" | "id" | "api"> & { endpoint: string };
type ForkBase = RenderBase & { route: RouteIdentity };

export function modelRoute({ provider, id, api, baseUrl }: PiModel): RouteIdentity {
  // Compare the entire URL without storing userinfo or a query that may carry a secret.
  return { provider, id, api, endpoint: createHash("sha256").update(baseUrl).digest("hex") };
}

function sameRoute(model: PiModel, route: RouteIdentity): boolean {
  const live = modelRoute(model);
  return live.provider === route.provider && live.id === route.id && live.api === route.api && live.endpoint === route.endpoint;
}

function baseFile(ctx: ExtensionContext, forkId: string): string | undefined {
  const file = ctx.sessionManager.getSessionFile?.();
  // The runner uses the same name when it releases this fork's session.
  return file && /^[a-zA-Z0-9_-]+$/.test(forkId) ? join(dirname(file), `.thalamus-${forkId}.json`) : undefined;
}

async function openPrivateBase(file: string) {
  let handle;
  let before;
  try {
    // On Windows the module checks the enclosing directory's owner-only ACL before
    // handing out the question. Node has no Windows equivalent of O_NOFOLLOW.
    if (process.platform === "win32") {
      before = await lstat(file, { bigint: true });
      if (!before.isFile()) throw new Error("not a regular Pi fork base");
    }
    handle = await open(file, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
    throw error;
  }
  try {
    const stat = await handle.stat({ bigint: true });
    if (!stat.isFile() || (process.geteuid && (stat.uid !== BigInt(process.geteuid()) || (stat.mode & 0o077n) !== 0n))
        || (before && (stat.dev !== before.dev || stat.ino !== before.ino))) {
      throw new Error("not a private Pi fork base");
    }
    return handle;
  } catch (error) {
    await handle.close();
    throw error;
  }
}

async function loadBase(file: string, forkId: string): Promise<{ base: ForkBase; bytes: number } | undefined> {
  const handle = await openPrivateBase(file);
  if (!handle) return undefined;
  try {
    const text = await handle.readFile("utf8");
    let saved;
    try { saved = JSON.parse(text); } catch { throw new Error("unreadable Pi fork base"); }
    if (saved?.version !== 2 || saved.fork_id !== forkId || !Array.isArray(saved.base?.messages) || !Array.isArray(saved.base?.turnNotes)) {
      throw new Error("unreadable Pi fork base");
    }
    return { base: saved.base, bytes: Buffer.byteLength(text) };
  } finally {
    await handle.close();
  }
}

async function interruptedRun(file: string, forkId: string): Promise<string | undefined> {
  // Node cannot sync a Windows directory. There, a surviving stage is not proof
  // that an older attempt never sent a model request.
  if (process.platform === "win32") return undefined;
  const handle = await openPrivateBase(`${file}.tmp`);
  if (!handle) return undefined;
  try {
    // Only the leading stamp needs to be intact; an interrupted write may have
    // lost some of the render description after it.
    const prefix = Buffer.alloc(256);
    const { bytesRead } = await handle.read(prefix, 0, prefix.length, 0);
    const match = /^\{"version":2,"fork_id":"([\w-]+)","run_id":"(fork_run_[0-9a-f]{32})","base":/.exec(prefix.toString("utf8", 0, bytesRead));
    return match?.[1] === forkId ? match[2] : undefined;
  } finally {
    await handle.close();
  }
}

async function checkFolder(file: string) {
  const dir = await lstat(dirname(file));
  if (!dir.isDirectory() || (process.geteuid && (dir.uid !== process.geteuid() || (dir.mode & 0o077) !== 0))) {
    throw new Error("not a private Pi session folder");
  }
}

const write = promisify(writeFile);
const sync = promisify(fsync);
const closeFile = promisify(close);

function unlinkIfPresent(file: string) {
  try { unlinkSync(file); return true; } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    return false;
  }
}

function syncBaseFolder(file: string) {
  if (process.platform === "win32") return;
  const dir = openSync(dirname(file), constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try { fsyncSync(dir); } finally { closeSync(dir); }
}

async function saveBase(file: string, text: string, state: Attempt, beforePublish?: () => Promise<void>) {
  const temp = `${file}.tmp`;
  const signal = state.stop.signal;
  signal.throwIfAborted();
  // The attempt owns the name until stop or publication; a previous process's
  // incomplete write can be unlinked without ever opening the published base.
  unlinkIfPresent(temp);
  const fd = openSync(temp, "wx", 0o600);
  state.cleanup = () => unlinkIfPresent(temp);
  try {
    try {
      await write(fd, text);
      await sync(fd);
    } finally {
      await closeFile(fd);
    }
    await beforePublish?.();
    signal.throwIfAborted();
    // No stop handler can run between the check and the exclusive publication.
    linkSync(temp, file);
    state.cleanup = () => {
      unlinkIfPresent(file);
      unlinkIfPresent(temp);
    };
    unlinkIfPresent(temp);
    syncBaseFolder(file);
  } catch (error) {
    cleanAttempt(state);
    throw error;
  }
}

export function createKeptRequests(limit = KEPT_REQUESTS) {
  const sessions = new Map<string, KeptRequest[]>();
  return {
    keep(session: string, request: KeptRequest) {
      const kept = sessions.get(session) ?? [];
      kept.push(request);
      if (kept.length > limit) kept.splice(0, kept.length - limit);
      sessions.set(session, kept);
    },
    // The newest request that went out at or before `at`, or nothing when none is kept.
    // A request that went out later is never taken: the fork's base doesn't move.
    sentBy(session: string, at: number): KeptRequest | undefined {
      const kept = sessions.get(session) ?? [];
      for (let index = kept.length - 1; index >= 0; index -= 1) {
        if (kept[index]!.at <= at) return kept[index];
      }
      return undefined;
    },
    keeps(session: string) { return (sessions.get(session)?.length ?? 0) > 0; },
    forget(session: string) { sessions.delete(session); },
  };
}
export type KeptRequests = ReturnType<typeof createKeptRequests>;

// The parts of a session manager the base is checked against.
type Entries = {
  getLeafEntry(): { id: string; parentId?: string | null; type: string; timestamp?: string; message?: AgentMessage } | undefined;
  getEntry(id: string): { id: string; parentId?: string | null; type: string; timestamp?: string; message?: AgentMessage } | undefined;
};

// How far up the head's path a base's newest entry is looked for. A kept request is
// among the head's last few, so its entry is near the leaf.
const PATH_DEPTH = 10_000;

// The head's finished answer to the base request, when it belongs in the fork's request:
// the entry right after the base's newest entry on the head's path, an assistant message
// stored by `preparedAt` that made no tool call and didn't fail. `undefined` with
// `ok: true` when there is none; `ok: false` when the base's entry is no longer on the
// head's path.
export function answerAfter(entries: Entries, leaf: string | undefined, preparedAt: number):
  { ok: false } | { ok: true; answer?: AgentMessage } {
  let below: ReturnType<Entries["getLeafEntry"]>;
  let entry = entries.getLeafEntry();
  if (leaf === undefined) return { ok: entry === undefined };
  for (let depth = 0; entry && depth < PATH_DEPTH; depth += 1) {
    if (entry.id === leaf) {
      const message = below?.type === "message" ? below.message as (AgentMessage & { stopReason?: string; content?: unknown }) | undefined : undefined;
      const stored = Date.parse(below?.timestamp ?? "");
      const finished = message?.role === "assistant" && Number.isFinite(stored) && stored <= preparedAt
        && message.stopReason !== "error" && message.stopReason !== "aborted" && message.stopReason !== "toolUse"
        && !(Array.isArray(message.content) && message.content.some((block: { type?: string }) => block?.type === "toolCall"));
      return { ok: true, ...(finished ? { answer: message } : {}) };
    }
    below = entry;
    entry = entry.parentId ? entries.getEntry(entry.parentId) : undefined;
  }
  return { ok: false };
}

// What answering a fork needs from the rest of the extension.
export type ForkDeps = {
  // The connection of an attached head, or nothing.
  connection: (session: string) => HeadConnection | undefined;
  ready?: (session: string) => Promise<void>;
  // The model of the session's step under way (head/model-change.ts).
  requestModel?: (session: string | undefined) => ExtensionContext["model"];
  // The system text of the session's current run (head/tools.ts).
  systemText: (session: string) => string | undefined;
  // The turn notes the module listed for the session's newest request.
  turnNotes: (session: string) => TurnNote[];
  // The plan notes the session's requests carry now (head/plan-notes.ts).
  planNotes?: (session: string) => HeldPlanNote[];
  kept: KeptRequests;
  rebuild?: (ctx: ExtensionContext, take: ForkTake, answer: ForkBaseAnswer) => Promise<ForkBase | undefined>;
  beforeBasePublish?: () => Promise<void>;
  // Pi's own conversion of a session's messages to what a provider receives.
  convertToLlm: () => Promise<(messages: AgentMessage[]) => unknown[] | Promise<unknown[]>>;
  onError?: (error: unknown) => void;
  now?: () => number;
};

const refused = (code: string, message: string) => ({ refused: { code, message } });

// A fork being asked: its attempt, its stop, and what the routing accessor relays.
type Flight = { attempt: number; stop: AbortController; session: string; route: ForkRoute };
type Attempt = { attempt: number; runId?: string; stop: AbortController; cleanup?: () => void };

function cleanAttempt(state: Attempt) {
  const cleanup = state.cleanup;
  // Never retry an unlink by name in a stale attempt; the name could now belong to
  // another attempt. The runner's retention pass retries failed file cleanup.
  state.cleanup = undefined;
  cleanup?.();
}

const ATTEMPTS = Symbol.for("thalamus.pi.fork-attempts.v1");
function sharedAttempts(): Map<string, Attempt> {
  const shared = globalThis as { [ATTEMPTS]?: Map<string, Attempt> };
  return (shared[ATTEMPTS] ??= new Map());
}

// The forks being asked in this Pi, by fork, shared by every version of this extension
// the loader runs in the process (loader/index.ts). The loader can switch versions while a
// fork an earlier version started still waits on the model: the stop command and the
// routing accessor are then the new version's, and find that fork here, while the fork
// keeps the connection it was asked on. The version that starts a fork removes its entry
// once the fork settles. A later version reads the entries an earlier one made, so their
// shape keeps every member it has: a newer build may add members, never drop one.
const FLIGHTS = Symbol.for("thalamus.pi.fork-flights.v1");
function sharedFlights(): Map<string, Flight> {
  const shared = globalThis as { [FLIGHTS]?: Map<string, Flight> };
  return (shared[FLIGHTS] ??= new Map());
}

export function registerForks(pi: ExtensionAPI, deps: ForkDeps) {
  const { connection, ready, systemText, requestModel = () => undefined, turnNotes, planNotes = () => [], kept, rebuild, convertToLlm, onError = () => {}, now = Date.now } = deps;
  const bases = new Map<string, { base: ForkBase; bytes: number }>();
  let baseBytes = 0;
  function keepBase(forkId: string, held: { base: ForkBase; bytes: number }) {
    baseBytes -= bases.get(forkId)?.bytes ?? 0;
    bases.delete(forkId);
    bases.set(forkId, held);
    baseBytes += held.bytes;
    for (const [oldest, entry] of bases) {
      if (bases.size <= KEPT_BRANCHES && baseBytes <= KEPT_BRANCH_BYTES) break;
      bases.delete(oldest);
      baseBytes -= entry.bytes;
    }
  }
  // The fork's questions and answers as they went out, by fork, so the next question
  // repeats them byte for byte, with their size as JSON, the fork asked longest ago
  // first. Rebuilt from the module's text after a restart, or once let go of
  // (KEPT_BRANCHES).
  const branches = new Map<string, { messages: AgentMessage[]; bytes: number }>();
  let branchBytes = 0;
  function forgetBranch(forkId: string) {
    const held = branches.get(forkId);
    if (!held) return false;
    branchBytes -= held.bytes;
    return branches.delete(forkId);
  }
  function keepBranch(forkId: string, messages: AgentMessage[]) {
    forgetBranch(forkId);
    let bytes = 0;
    try { bytes = JSON.stringify(messages).length; } catch { return; }
    if (bytes > KEPT_BRANCH_BYTES) return;
    branches.set(forkId, { messages, bytes });
    branchBytes += bytes;
    for (const oldest of branches.keys()) {
      if (branches.size <= KEPT_BRANCHES && branchBytes <= KEPT_BRANCH_BYTES) break;
      forgetBranch(oldest);
    }
  }
  const flights = sharedFlights();
  const attempts = sharedAttempts();
  function stopAttempt(state: Attempt) {
    state.stop.abort();
    try { cleanAttempt(state); } catch (error) { onError(error); }
  }
  // The questions this version is asking, each until its answer went to the module: a
  // retired version keeps its connections open until these settle.
  const running = new Set<Promise<unknown>>();

  // A fork's session while its question is asked, for the routing accessor.
  function route(session: string): ForkRoute | undefined {
    for (const flight of flights.values()) if (flight.session === session) return flight.route;
    return undefined;
  }

  async function ask(head: string, ctx: ExtensionContext, forkId: string, state: Attempt) {
    const { attempt, stop } = state;
    let runId = state.runId;
    await ready?.(head);
    stop.signal.throwIfAborted();
    const link = connection(head);
    if (!link) return;
    const take = await link.forkTake({ fork_id: forkId, attempt, ...(runId ? { run_id: runId } : {}) });
    stop.signal.throwIfAborted();
    if ("refused" in take) return;
    if (take.run_id && runId && take.run_id !== runId) return;
    state.runId = runId = take.run_id ?? runId;
    const run: ForkRun | undefined = runId && take.fork_tools ? { fork_id: forkId, run_id: runId } : undefined;
    if (take.fork_tools && !run) return;
    const key = { fork_id: forkId, attempt, ...(runId ? { run_id: runId } : {}) };
    const answer = (body: { message: unknown; effort_applied?: ForkEffort } | ReturnType<typeof refused>) =>
      link.forkAnswer({ ...key, ...body });
    const entries = ctx.sessionManager as unknown as Entries;
    if (!answerAfter(entries, take.at, take.based_at_ms).ok) {
      return answer(refused("fork_base_unavailable", "the head's history changed since the fork's preparation"));
    }
    const file = baseFile(ctx, forkId);
    if (!file) return answer(refused("fork_base_unavailable", "the head's session folder is unavailable"));
    const matchesModel = (model: { provider: string; id: string } | undefined) =>
      model?.provider === take.model.provider && model?.id === take.model.id;
    let held = bases.get(forkId);
    let unread = false;
    try {
      await checkFolder(file);
      stop.signal.throwIfAborted();
      const cached = held !== undefined;
      held ??= await loadBase(file, forkId);
      stop.signal.throwIfAborted();
      if (held) {
        const unlinked = unlinkIfPresent(`${file}.tmp`);
        // A restart may have interrupted the first publication after the link but
        // before the directory sync. Make the final name durable before reusing it.
        if (!cached || unlinked) syncBaseFolder(file);
      }
      let restoredSurface: ForkBaseAnswer | undefined;
      if (!held && take.asked_before && take.branch.length === 0) {
        const interrupted = await interruptedRun(file, forkId);
        stop.signal.throwIfAborted();
        if (interrupted) {
          const surface = await link.forkBase({ ...key, interrupted_base_run_id: interrupted });
          if (surface.managed === true && !surface.refused) restoredSurface = surface;
        }
      }
      if (!held && (!take.asked_before || restoredSurface) && take.branch.length === 0) {
        const request = kept.sentBy(head, take.based_at_ms);
        let taken: ForkBase | undefined;
        if (request && matchesModel(request.model)) {
          const after = answerAfter(entries, request.leaf, take.based_at_ms);
          if (after.ok) taken = {
            messages: [...asSent(request), ...(after.answer ? [after.answer] : [])], route: modelRoute(request.model),
            thinking: request.thinking, generation: request.generation, turnNotes: request.turnNotes, planNotes: request.planNotes,
          };
        } else if (!kept.keeps(head) && rebuild) {
          const surface = restoredSurface ?? await link.forkBase(key);
          if (surface.managed === true && !surface.refused) taken = await rebuild(ctx, take, surface);
        }
        if (taken && matchesModel(taken.route)) {
          const text = JSON.stringify({ version: 2, fork_id: forkId, run_id: runId ?? null, base: taken });
          await saveBase(file, text, state, deps.beforeBasePublish);
          held = { base: taken, bytes: Buffer.byteLength(text) };
        }
      }
    } catch (error) {
      held = undefined;
      // The system's errors have a code; a base that is damaged has none.
      unread = typeof (error as NodeJS.ErrnoException).code === "string";
      if (!stop.signal.aborted) onError(error);
    }
    stop.signal.throwIfAborted();
    if (unread) {
      return answer(refused("fork_base_unavailable", "the starting point of this side question can't be read or written now; ask it again"));
    }
    if (!held || !matchesModel(held.base.route)) {
      return answer(refused("fork_base_unavailable", "the head's request as of the fork's preparation isn't kept"));
    }
    if (!answerAfter(entries, take.at, take.based_at_ms).ok) {
      return answer(refused("fork_base_unavailable", "the head's history changed since the fork's preparation"));
    }
    const base = held.base;
    flights.set(forkId, { attempt, stop, session: take.session, route: { head, connection: link, turnNotes: base.turnNotes, ...(base.planNotes?.length ? { planNotes: base.planNotes } : {}), ...(runId ? { runId } : {}) } });
    try {
      const final = await send(held, link, take).catch((error: unknown) => {
        // This failure is not a model reply, so it has no step report of its own.
        const text = error instanceof Error ? error.message : String(error);
        return { message: { role: "assistant", content: [], stopReason: "error", errorMessage: text.slice(0, 300) } };
      });
      await answer(final);
    } finally {
      if (flights.get(forkId)?.stop === stop) flights.delete(forkId);
    }

    async function send(held: { base: ForkBase; bytes: number }, link: HeadConnection, take: ForkTake) {
      const { base } = held;
      const question = userMessage(take.framing === undefined ? take.question : `${take.framing}\n\n${take.question}`, now());
      const branch = branchOf(forkId, take, base.route);
      const prefix = [...base.messages, ...branch, question];
      const convert = await convertToLlm();
      const settings = pi.getSettings();
      const effort = lowered(take.effort, base.thinking);
      // The auth plugin applies an inline effort hint without changing the head's
      // top-level effort or cached prefix, and tells us on the reply if it did.
      const options: Record<string, unknown> = {
        sessionId: take.session,
        cortexkitFork: { headSessionId: head, ...(effort ? { effort } : {}) },
        ...(base.thinking && base.thinking !== "off" ? { reasoning: base.thinking } : {}),
        ...(settings?.thinkingBudgets ? { thinkingBudgets: settings.thinkingBudgets } : {}),
        ...(settings?.transport ? { transport: settings.transport } : {}),
        ...(Number.isSafeInteger(take.max_tokens) ? { maxTokens: take.max_tokens } : {}),
        signal: stop.signal,
      };
      const suffix: AgentMessage[] = [];
      let previousRequest = base.messages.findLastIndex((message) => message.role === "assistant");
      for (;;) {
        stop.signal.throwIfAborted();
        const grant = run && await link.forkStep({ ...run, generation: base.generation });
        if (grant && grant.step === undefined) return refused(grant.refused ?? "fork_step_refused", "the fork cannot send another model request");
        const messages = [...prefix, ...suffix, ...(grant?.append ? [userMessage(grant.append, now())] : [])];
        const llm = await convert(messages);
        stop.signal.throwIfAborted();
        const model = ctx.modelRegistry.find(base.route.provider, base.route.id);
        if (!model || !sameRoute(model, base.route)) {
          return refused("fork_base_unavailable", "the head's prepared model route has changed");
        }
        const sendOptions = grant?.append && model.api === "anthropic-messages"
          ? { ...options, onPayload: appendAfterToolResults(grant.append) }
          : options;
        // From the first send on, later asks must see these exact saved base bytes.
        state.cleanup = undefined;
        keepBase(forkId, held);
        const message: AssistantMessage = await ctx.modelRegistry.streamSimple(model, { messages: llm } as never, sendOptions as never).result();
        // The module joins the reply's payer row to the sign-in plugin's billing report.
        await reportsTaken(take.session);
        const applied = effort ? appliedEffort(message) : undefined;
        const final = { message, ...(applied ? { effort_applied: applied } : {}) };
        if (!run || grant?.step === undefined) {
          keepBranch(forkId, [...branch, question, message]);
          return final;
        }
        const step = grant.step;
        // The provider adapter owns the wire request. If it didn't send input usage,
        // pass the last known request's counters and only the messages added after it.
        const previous = messages[previousRequest];
        const stopped_request = stop.signal.aborted && !message.usage?.input && previous?.role === "assistant"
          ? { previous: previous.usage, appended: messages.slice(previousRequest) }
          : undefined;
        const report = await link.forkReport({ ...run, step, message, ...(stopped_request ? { stopped_request } : {}) });
        if (report.accepted !== true) throw new Error("the fork reply was not recorded");
        // The module owns the committed branch. Drop any native cache from a previous
        // tool-free ask so it cannot hide a newly committed question/answer pair.
        forgetBranch(forkId);
        if (stop.signal.aborted) return final;
        if (message.stopReason !== "stop" && message.stopReason !== "length" && message.stopReason !== "toolUse") return final;
        const calls = message.content.filter((block) => block.type === "toolCall");
        if (!take.tool_calls || calls.length === 0) return final;

        // Keep the native assistant blocks intact; each tool call is paired with one
        // normal tool-result message even when the module refused to dispatch it.
        previousRequest = prefix.length + suffix.length;
        suffix.push(message);
        for (const call of calls) {
          stop.signal.throwIfAborted();
          const outcome = await link.forkTool({ ...run, step, name: call.name, tool_call_id: call.id, arguments: call.arguments },
            (take.tool_wait_ms ?? 0) + 5_000).catch(() => {
              stop.signal.throwIfAborted();
              return undefined;
            });
          stop.signal.throwIfAborted();
          suffix.push(toolResult(call, outcome, now()));
        }
        // The module marks its last grant with the answer-now text. It, not the local
        // loop, maps a tool call in that reply to step_limit and keeps its pre-call text.
        if (grant.append) return final;
      }
    }
  }

  // The request's messages as Pi sent them. The extensions' handlers see the transcript
  // before Pi applies a run's own system text (`before_agent_start`); Pi then sends one
  // leading system message holding that text and the current tool declarations, followed
  // by every message that isn't a system message (Pi 1.5.0
  // `_installAgentForcedPromptProjection`). The same is done here.
  function asSent(base: KeptRequest): readonly AgentMessage[] {
    if (base.systemText === undefined) return base.messages;
    const current = declarations(base.messages);
    const head = {
      role: "system", content: base.systemText,
      ...(current?.toolsAdded ? { toolsAdded: current.toolsAdded } : {}),
      timestamp: current?.timestamp ?? base.at,
    } as unknown as AgentMessage;
    return [head, ...base.messages.filter((message) => message.role !== "system")];
  }

  // The fork's earlier questions and answers: the objects that went out, while this Pi
  // still holds them and they are the ones the module lists; otherwise rebuilt from the
  // module's text.
  function branchOf(forkId: string, take: ForkTake, model: { provider?: string; id?: string; api?: string }): AgentMessage[] {
    const held = branches.get(forkId)?.messages;
    if (held && held.length === take.branch.length * 2) return held;
    return take.branch.flatMap(({ question, answer }) => [userMessage(question, 0), assistantMessage(answer, model)]);
  }

  // Every request of an attached head is kept as it goes out. Pi runs these handlers after
  // every `context` handler and puts their output in the request as returned; this one is
  // registered after the plan tools' check (head/tools.ts), so it keeps only a request
  // that check let through, and changes nothing.
  pi.on("context_with_system", (event, ctx) => {
    try {
      const id = ctx?.sessionManager?.getSessionId?.();
      const model = requestModel(id) ?? ctx.model;
      if (!id || !connection(id) || !Array.isArray(event?.messages) || !model) return undefined;
      const thinking = pi.getThinkingLevel();
      kept.keep(id, {
        at: now(), messages: event.messages, systemText: systemText(id), leaf: ctx.sessionManager.getLeafEntry?.()?.id,
        model, thinking, generation: connection(id)?.toolGeneration?.(), turnNotes: turnNotes(id).map((note) => ({ ...note })),
        planNotes: planNotes(id),
      });
    } catch (error) {
      onError(error);
    }
    return undefined;
  });

  pi.registerCommand("thalamus-fork", {
    description: "Answers a fork's question for Thalamus; sent by the module, not typed.",
    handler: async (args: string, ctx: ExtensionContext) => {
      const [forkId, attemptText, runId] = args.trim().split(/\s+/);
      const attempt = Number(attemptText);
      const head = ctx.sessionManager.getSessionId();
      if (!forkId || !Number.isSafeInteger(attempt)) return;
      const prior = attempts.get(forkId);
      if (runId && prior?.attempt === attempt && prior.runId === runId) return;
      if (prior) stopAttempt(prior);
      flights.get(forkId)?.stop.abort();
      const state: Attempt = { attempt, runId, stop: new AbortController() };
      attempts.set(forkId, state);
      // The work runs on its own: Pi's prompt for this command answers at once, and the
      // head's own turn is never held by a fork.
      const task = ask(head, ctx, forkId, state).catch((error: unknown) => {
        if (!state.stop.signal.aborted) onError(error);
      }).finally(() => {
        if (attempts.get(forkId) === state) attempts.delete(forkId);
      });
      running.add(task);
      void task.finally(() => running.delete(task));
    },
  });
  pi.registerCommand("thalamus-fork-stop", {
    description: "Stops a fork's question for Thalamus; sent by the module, not typed.",
    handler: async (args: string) => {
      const [forkId, attemptText, runId] = args.trim().split(/\s+/);
      const state = forkId ? attempts.get(forkId) : undefined;
      if (state && state.attempt === Number(attemptText) && state.runId === runId) stopAttempt(state);
      const flight = forkId ? flights.get(forkId) : undefined;
      if (flight && flight.attempt === Number(attemptText) && flight.route.runId === runId) flight.stop.abort();
    },
  });

  return {
    route,
    forget: (forkId: string) => forgetBranch(forkId),
    // Settles once every question this version started has been answered to the module
    // (or has failed), those started while it waits included.
    async settled() {
      while (running.size > 0) await Promise.all([...running]);
    },
  };
}

// The tool declarations a transcript's system messages leave in force, and the first
// system message's time: the parts of pi-ai's `getCurrentSystemMessage` (Pi 1.5.0) that
// Pi's leading system message takes. Each later message's removals go before its
// additions, and a tool declared again keeps its first place unless it was removed in
// between, as in pi-ai. Nothing when the transcript has no system message.
export function declarations(messages: readonly AgentMessage[]): { toolsAdded?: unknown[]; timestamp: number } | undefined {
  const tools = new Map<string, unknown>();
  let timestamp: number | undefined;
  let found = false;
  for (const message of messages as readonly (AgentMessage & { toolsAdded?: { name: string }[]; toolsRemoved?: { name: string }[]; timestamp?: number })[]) {
    if (message.role !== "system") continue;
    found = true;
    timestamp ??= message.timestamp;
    for (const tool of message.toolsRemoved ?? []) tools.delete(tool.name);
    for (const tool of message.toolsAdded ?? []) tools.set(tool.name, tool);
  }
  if (!found || (timestamp === undefined && tools.size === 0)) return undefined;
  return { ...(tools.size > 0 ? { toolsAdded: [...tools.values()] } : {}), timestamp: timestamp ?? 0 };
}

function userMessage(text: string, timestamp: number): AgentMessage {
  return { role: "user", content: [{ type: "text", text }], timestamp } as unknown as AgentMessage;
}

function toolResult(call: ToolCallBlock, outcome: ToolOutcome | undefined, timestamp: number): ToolResultMessage {
  const isError = outcome?.outcome !== "completed";
  const result = piResult(outcome?.outcome === "completed" ? outcome.result : outcome ?? TOOL_OUTCOME_UNKNOWN);
  return { role: "toolResult", toolCallId: call.id, toolName: call.name, content: result.content, isError, timestamp };
}

// Pi serializes adjacent tool results together, but puts a following user message
// in a separate entry. Move only the final instruction into the results' user entry.
function appendAfterToolResults(text: string) {
  return (payload: unknown) => {
    type Block = { type?: string; text?: string };
    type Message = { role?: string; content?: Block[] };
    const body = payload as { messages?: Message[] } | null;
    const messages = body?.messages;
    const results = messages?.at(-2);
    const instruction = messages?.at(-1);
    if (results?.role === "user" && Array.isArray(results.content) && results.content[0]?.type === "tool_result"
        && instruction?.role === "user" && instruction.content?.length === 1
        && instruction.content[0]?.type === "text" && instruction.content[0].text === text) {
      return { ...body, messages: [...messages!.slice(0, -2), { ...results, content: [...results.content, ...instruction.content] }] };
    }
    return payload;
  };
}

function assistantMessage(text: string, model: { provider?: string; id?: string; api?: string }): AgentMessage {
  return {
    role: "assistant", content: [{ type: "text", text }], api: model.api, provider: model.provider, model: model.id,
    usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    stopReason: "stop", timestamp: 0,
  } as unknown as AgentMessage;
}
