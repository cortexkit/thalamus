// The bridge supplies the window transport for every runner-managed session.
// The legacy protocol remains available for its compatibility tests; both paths
// pair a system prompt with its model request using the same tracker.
import { failure } from "../transport.mjs";
import { digest, wireMessage } from "./digest.mjs";
import { shimEnvelope, shimExchange } from "./transport.mjs";
import { apply, compile } from "./view.mjs";
import { stockTitleSystem } from "../opencode-title.mjs";
import { createWindow } from "./window.mjs";
import { createPersistence } from "./persist.mjs";
import { createRides } from "./rides.mjs";

export const HANDSHAKE = "/bridge/v3/shim/handshake";
export const STEP = "/bridge/v3/shim/step";
export const SYSTEM = "/bridge/v3/shim/system";
// A full resync of a long session is many requests; one model step may spend this
// long on them before it is refused.
export const STEP_BUDGET_MS = 30_000;
// The module may hold a step at the context ceiling while its compaction provider
// builds a smaller view; its handshake names the budget that covers that hold. Never
// more than this: the ceiling wait is at most 300 s, plus a ride and the step itself.
export const MAX_STEP_BUDGET_MS = 340_000;
// Room left in each request for the envelope around its messages.
export const PAGE_RESERVE_BYTES = 4096;
// Every shim refusal carries this one reason; the cause stays in `detail`.
export const REFUSAL_REASON = "runner_view_unavailable";
const MARKER = "THALAMUS_MODEL_SEND_REFUSED";
// The error text of a tool call blocked before execution because the run reached its
// step limit: the call's never-executed result. The module's runner reads it back from
// the host's tool part (NOT_EXECUTED in crates/thalamus-harness-module/src/runner/run_params.rs).
export const NOT_EXECUTED = "THALAMUS_TOOL_NOT_EXECUTED";
const NO_BASE = Object.freeze({ last_mid: null, last_digest: null });
const DIGEST = /^[0-9a-f]{64}$/;
// The model's context window and output limit as OpenCode resolved them, for the
// module's ceiling; absent when OpenCode did not say.
const limitsOf = (model) => {
  const context = model?.limit?.context, output = model?.limit?.output;
  const limits = {};
  if (Number.isSafeInteger(context) && context > 0) limits.context = context;
  if (Number.isSafeInteger(output) && output > 0) limits.output = output;
  return limits;
};
const modelKey = (model) => typeof model?.providerID === "string" && typeof model?.id === "string"
  ? JSON.stringify([model.providerID, model.id]) : undefined;

// Pairs each system-prompt array OpenCode hands the system hook with the one
// history transform (`messages.transform`) of the same model request, whichever
// of the two hooks OpenCode calls first; builds differ in that order. Per
// session it keeps only the newest user message's id and agent for that
// pairing, never a copy of the conversation history.
function systemTracker() {
  const sessions = new Map();
  const stateOf = (id) => {
    if (!sessions.has(id)) sessions.set(id, { pending: new Set(), pass: null, title: null });
    return sessions.get(id);
  };
  const add = (set, request) => { if (set.size < 2) set.add(request); };
  return {
    system(id, output, model) {
      const state = stateOf(id);
      if (stockTitleSystem(output?.system)) {
        state.title = { output, system: output.system, text: output.system[0], model: modelKey(model) };
        return;
      }
      if (state.pass?.consumed) state.pass = null;
      const request = { output, system: output?.system, model: modelKey(model), limits: limitsOf(model), manage: true, ready: !!state.pass };
      add(state.pass?.systems ?? state.pending, request);
      return request;
    },
    consumeTitle(input) {
      const state = sessions.get(input?.sessionID);
      const title = state?.title;
      // Title and conversation preparation can overlap. The agent/model only
      // correlate this call with the content-bound token; names never grant it.
      if (!title || input?.agent !== "title") return false;
      state.title = null;
      return typeof title.model === "string" && title.model === modelKey(input.model) &&
        title.output.system === title.system && Array.isArray(title.system) && title.system.length === 1 &&
        title.system[0] === title.text && stockTitleSystem(title.system) && state.pending.size === 0 &&
        !(state.pass?.agent === "title" && state.pass.systems.size > 0);
    },
    rotate(id) {
      const state = stateOf(id);
      const pass = { systems: state.pending, consumed: false };
      state.pending = new Set();
      state.pass = pass;
      return pass;
    },
    claim(_id, pass, messages) {
      // OpenCode's tail is the current user or an assistant linked to that user.
      // The link avoids scanning the session's history again just to bind params.
      const tail = messages?.at(-1)?.info;
      pass.agent = tail?.agent;
      pass.userID = tail?.role === "user" ? tail.id : tail?.role === "assistant" ? tail.parentID : undefined;
    },
    deferred(id, pass) {
      if (sessions.get(id)?.pass !== pass || pass.systems.size !== 1) return;
      return [...pass.systems][0];
    },
    managed(id, request) {
      if (sessions.get(id)?.pass?.systems.has(request)) request.managed = [...request.system];
    },
    failed(id, pass) { if (sessions.get(id)?.pass === pass) sessions.get(id).pass = null; },
    rejectedSystem(id, request) {
      const state = sessions.get(id);
      if (state?.pass?.systems.has(request)) state.pass = null;
      state?.pending.delete(request);
    },
    request(input) {
      const pass = sessions.get(input?.sessionID)?.pass;
      const request = pass?.systems.size === 1 ? [...pass.systems][0] : undefined;
      if (pass) pass.consumed = true;
      const managed = typeof request?.model === "string" && request.model === modelKey(input.model) &&
        request.output?.system === request.system && typeof pass?.agent === "string" && pass.agent === input.agent &&
        typeof pass.userID === "string" && pass.userID === input.message?.id && Array.isArray(request?.managed) &&
        Array.isArray(request.system) && request.system.length === request.managed.length &&
        request.system.every((text, index) => text === request.managed[index]);
      return { managed, system: request?.system };
    },
    forget(id) { sessions.delete(id); },
  };
}

// A message the host will not change any more. Only a prefix of these moves the
// cursor; the first message still in progress, and everything after it, is sent
// on every step and never acknowledged.
export function complete(message) {
  const info = message?.info;
  return info?.role === "user" || typeof info?.time?.completed === "number" || (info?.error !== undefined && info?.error !== null);
}

// The run limits a step reply carries: the output cap for this step's model request,
// and whether this is the run's last allowed step. Absent means no limits. The module
// always sends both members on open, as `max_output_tokens: null` when there is no cap
// and `final_step: false` when the step isn't the last, so null and false are valid.
function runLimitsOf(value) {
  if (value === undefined) return null;
  if (!value || typeof value !== "object" || Array.isArray(value)) throw failure("invalid_reply");
  const cap = value.max_output_tokens ?? undefined;
  const last = value.final_step;
  if (cap !== undefined && (!Number.isSafeInteger(cap) || cap <= 0)) throw failure("invalid_reply");
  if (last !== undefined && typeof last !== "boolean") throw failure("invalid_reply");
  return { maxOutputTokens: cap, finalStep: last === true };
}

function cursorOf(value) {
  if (!value || typeof value !== "object") throw failure("invalid_reply");
  const { last_mid: mid, last_digest: hash, view_version: version } = value;
  const empty = mid === null && hash === null;
  const named = typeof mid === "string" && mid.length > 0 && mid.length <= 512 && typeof hash === "string" && DIGEST.test(hash);
  if (!(empty || named) || !Number.isSafeInteger(version) || version < 0) throw failure("invalid_reply");
  return { last_mid: mid, last_digest: hash, view_version: version };
}

// Where the unacknowledged messages start. The cursor's message is searched for by
// id from the end, so it is found wherever the array now starts. A missing id or a
// changed digest means the stored history no longer matches the host's: resync all.
export function locate(completed, cursor, cost) {
  if (cursor.last_mid === null) return { start: 0, reset: true };
  for (let index = completed.length - 1; index >= 0; index--) {
    if (completed[index].info.id === cursor.last_mid) {
      cost?.digested?.increment();
      return digest(completed[index]) === cursor.last_digest ? { start: index + 1, reset: false } : { start: 0, reset: true };
    }
  }
  return { start: 0, reset: true };
}

// Splits encoded message entries into request pages under `cap` bytes. The final
// page also carries the in-progress messages, so it leaves room for them.
function paginate(entries, pendingBytes, cap) {
  if (pendingBytes > cap) throw failure("message_too_large");
  const pages = [];
  let page = [];
  let bytes = 0;
  for (const entry of entries) {
    const size = Buffer.byteLength(entry.text, "utf8") + 1;
    if (size > cap) throw failure("message_too_large");
    if (bytes + size > cap) {
      pages.push(page);
      page = [];
      bytes = 0;
    }
    page.push(entry);
    bytes += size;
  }
  if (bytes + pendingBytes > cap) {
    pages.push(page);
    page = [];
  }
  pages.push(page);
  return pages;
}

export function createShim({ now = () => performance.now(), budgetMs = STEP_BUDGET_MS, report = () => {},
  connect, numberParts, cleanModelText, exposeModelText, cost, stateDirectory } = {}) {
  // Per session: the module's cursor as last confirmed (null until a handshake), the
  // module's request cap, the compiled view, and the tail of its serialized steps.
  const sessions = new Map();
  const material = systemTracker();
  const composed = new WeakMap();
  const rides = createRides({ now, cost });

  function systemRefusal() {
    report({ code: "THALAMUS_SHIM_REFUSED", reason: "runner_system_unavailable" });
    const error = failure(MARKER);
    error.reason = "runner_system_unavailable";
    return error;
  }

  async function compose(settings, sessionID, request, inHook = false) {
    try {
      const { model, system } = request;
      if (!Array.isArray(system) || !system.every((s) => typeof s === "string") ||
          typeof model !== "string") throw failure("invalid_system");
      const body = { ...shimEnvelope(sessionID), model, host_system: system.join("\n\n"), limits: request.limits ?? {} };
      if (inHook) cost?.awaitedInHook?.increment();
      const reply = await shimExchange(settings, SYSTEM, body, JSON.stringify(body), now() + budgetMs, now);
      if (typeof reply.system !== "string") throw failure("invalid_reply");
      // OpenCode copies the system strings into the provider request before it
      // calls `chat.params`, so the composed prompt must be in place by then.
      // Replace the contents of the array OpenCode passed in (never swap in a
      // new array), with the module's whole composition as its single entry.
      system.splice(0, system.length, reply.system);
      composed.set(system, reply.system);
      if (request.ready) material.managed(sessionID, request);
    } catch {
      material.rejectedSystem(sessionID, request);
      throw systemRefusal();
    }
  }

  function refuse(cause) {
    const error = failure(MARKER);
    error.retryable = true;
    error.reason = REFUSAL_REASON;
    error.detail = typeof cause?.code === "string" ? cause.code : "threw";
    report({ code: "THALAMUS_SHIM_REFUSED", reason: REFUSAL_REASON, detail: error.detail });
    return error;
  }

  async function handshake(settings, sessionID, deadline) {
    const request = shimEnvelope(sessionID);
    cost?.awaitedInHook?.increment();
    const reply = await shimExchange(settings, HANDSHAKE, request, JSON.stringify(request), deadline, now);
    const cursor = cursorOf(reply.cursor);
    if (!Number.isSafeInteger(reply.max_body_bytes) || reply.max_body_bytes < 2 * PAGE_RESERVE_BYTES) throw failure("invalid_reply");
    const stepBudget = reply.step_budget_ms;
    if (stepBudget !== undefined && (!Number.isSafeInteger(stepBudget) || stepBudget <= 0)) throw failure("invalid_reply");
    return { cursor, maxBody: reply.max_body_bytes, stepBudget: Math.min(stepBudget ?? budgetMs, MAX_STEP_BUDGET_MS) };
  }

  // Sends the pages, moving the cursor after each acknowledged page. Returns the
  // final page's reply, or null when the module's cursor is not the base sent.
  async function upload(settings, sessionID, state, completed, pending, deadline) {
    const { start, reset } = locate(completed, state.cursor, cost);
    const entries = [];
    for (let index = start; index < completed.length; index++) {
      const message = completed[index];
      cost?.digested?.increment();
      const hash = digest(message);
      cost?.serialized?.increment();
      entries.push({ id: message.info.id, digest: hash, text: JSON.stringify({ id: message.info.id, digest: hash, message: wireMessage(message) }) });
    }
    cost?.serialized?.increment(pending.length);
    const pendingText = JSON.stringify(pending);
    const pages = paginate(entries, Buffer.byteLength(pendingText, "utf8"), state.maxBody - PAGE_RESERVE_BYTES);
    let base = reset ? NO_BASE : { last_mid: state.cursor.last_mid, last_digest: state.cursor.last_digest };
    let reply;
    for (let index = 0; index < pages.length; index++) {
      const page = pages[index];
      const final = index === pages.length - 1;
      const request = {
        ...shimEnvelope(sessionID), base, reset: reset && index === 0, final,
        view_version: final ? (state.view?.version ?? null) : null,
      };
      // The entries are already encoded; splice them into the envelope's text.
      const body = `${JSON.stringify(request).slice(0, -1)},"messages":[${page.map((e) => e.text).join(",")}],"pending":${final ? pendingText : "[]"}}`;
      cost?.awaitedInHook?.increment();
      reply = await shimExchange(settings, STEP, request, body, deadline, now);
      if (reply.accepted === false && reply.reason === "cursor_mismatch") {
        cursorOf(reply.cursor);
        return null;
      }
      if (reply.accepted !== true) throw failure("invalid_reply");
      const cursor = cursorOf(reply.cursor);
      const last = page.at(-1);
      const expected = last ? { last_mid: last.id, last_digest: last.digest } : base;
      if (cursor.last_mid !== expected.last_mid || cursor.last_digest !== expected.last_digest) throw failure("invalid_reply");
      state.cursor = cursor;
      base = { last_mid: cursor.last_mid, last_digest: cursor.last_digest };
    }
    return reply;
  }

  async function run(settings, sessionID, messages, state, refusal) {
    const start = now();
    // Normal model steps learn their budget from the first handshake.
    let deadline = start + Math.max(budgetMs, state.stepBudget ?? 0);
    try {
      if (!settings || !Array.isArray(messages) || !messages.every((m) => typeof m?.info?.id === "string")) throw failure("invalid_messages");
      // A host-side compaction override makes its current message window unsafe to ingest.
      // Tell the module to close the waiting run without sending any of those messages.
      if (refusal) {
        const request = {
          ...shimEnvelope(sessionID), base: NO_BASE, reset: false, final: true,
          view_version: state.view?.version ?? null, refusal, messages: [], pending: [],
        };
        const reply = await shimExchange(settings, STEP, request, JSON.stringify(request), deadline, now);
        if (reply.accepted !== true || reply.refusal?.reason !== refusal.reason ||
            reply.refusal?.detail !== refusal.detail) throw failure("refusal_unconfirmed");
        throw failure(refusal.detail);
      }
      let split = messages.findIndex((message) => !complete(message));
      if (split < 0) split = messages.length;
      const completed = messages.slice(0, split);
      const pending = messages.slice(split).map(wireMessage);
      for (let attempt = 0; ; attempt++) {
        if (!state.cursor) {
          Object.assign(state, await handshake(settings, sessionID, deadline));
          deadline = start + Math.max(budgetMs, state.stepBudget);
        }
        const reply = await upload(settings, sessionID, state, completed, pending, deadline);
        if (reply === null) {
          // Another writer moved the cursor (or the module lost it): start over once.
          if (attempt > 0) throw failure("cursor_mismatch");
          state.cursor = null;
          continue;
        }
        const view = reply.view;
        if (!view || typeof view !== "object" || !Number.isSafeInteger(view.view_version)) throw failure("invalid_reply");
        const limits = runLimitsOf(reply.limits);
        if (Object.hasOwn(view, "edits")) state.view = compile(view.view_version, view.edits);
        else if (state.view?.version !== view.view_version) throw failure("invalid_reply");
        cost?.prefixRenders?.increment();
        apply(messages, state.view);
        state.limits = limits;
        return;
      }
    } catch (cause) {
      // After an exchange failure, the next normal model step starts with a handshake
      // instead of trusting the cursor this plugin last saw. Config refusals send no cursor.
      state.cursor = null;
      state.limits = null;
      // Without a fresh reply nothing may be sent: not the host's raw array, and
      // not an earlier view, since only the module can tag the new parts.
      throw refuse(refusal ? failure(refusal.detail) : cause);
    }
  }

  async function windowRun(settings, sessionID, messages, state, refusal) {
    try {
      if (!state.connection) {
        const directory = stateDirectory ?? settings?.stateDirectory;
        state.persistence = directory ? createPersistence(directory, sessionID) : null;
        const saved = await state.persistence?.load();
        const controls = [];
         const push = (change) => {
           if (state.deleted) return;
           try {
             rides.observe(sessionID, change);
             if (Object.hasOwn(change, "limits")) state.limits = runLimitsOf(change.limits);
             if (Object.hasOwn(change, "refusal")) state.refusal = change.refusal;
             if (change.reason === "message_too_large") state.refusal = { reason: change.reason };
            if (change.reopen) { state.reopen = true; return; }
            if (state.window) state.window.push(change);
            else controls.push(change);
          } catch (error) { state.error = error; }
        };
        state.connection = connect(settings, sessionID, { push, acknowledge: (reply) => {
          try { state.window?.acknowledge(reply); } catch (error) { state.error = error; }
         }, cost });
        const initialize = (initial) => {
           state.window = createWindow({ initial, numberParts, cleanModelText, exposeModelText, cost,
            persist: (value) => {
              // Control changes are saved asynchronously; a save failure refuses
              // the next send rather than silently losing the restart view.
              void state.persistence?.save(value).catch((error) => { state.error = error; });
            }, resync: (value) => state.connection.resync(value),
          });
        };
        if (saved) initialize(saved);
        state.opening = Promise.resolve(state.connection.open()).then((reply) => {
          if (state.deleted) return;
          if (!state.window) initialize(reply);
          push(reply);
          for (const change of controls.splice(0)) push(change);
          if (!saved && state.persistence) return state.persistence.save(state.window.snapshot());
        }).catch((error) => { state.error = error; });
        // A saved view is available before the connection finishes opening. A
        // session with no persisted window waits for the initial open reply.
        if (!saved) await state.opening;
      }
      if (state.reopen) {
        state.reopen = false;
        await state.connection.open().then((reply) => state.window.push(reply));
      }
       if (state.error) throw state.error;
        if (!state.window) throw failure("invalid_reply");
        if (state.refusal) throw failure(state.refusal.reason);
        if (!refusal) await state.window.before(messages, (model) => rides.before({ settings, sessionID, model, push: (change) => state.window.push(change) }));
        const batch = refusal ? { lineage: state.window.snapshot().lineage, messages: [], steps: [], refusal } : state.window.step(messages);
       state.connection.enqueue(batch);
       if (refusal) throw failure(refusal.detail);
    } catch (cause) { throw refuse(refusal ? failure(refusal.detail) : cause); }
  }

  return {
    cacheParams: (input, output) => rides.params(input, output),
    // The system hook can precede /bridge/v2/admit's reply. Retain its system
    // array without changing it until messages.transform confirms runner ownership.
    capture(input, output) { material.system(input?.sessionID, output, input?.model); },
    async system(settings, input, output) {
      const request = material.system(input?.sessionID, output, input?.model);
      if (!request?.manage) return;
      await compose(settings, input.sessionID, request);
    },
    params(input, output) {
      if (material.consumeTitle(input)) return;
      const request = material.request(input);
      if (!request?.managed || request.system.length !== 1 ||
          !composed.has(request.system) || request.system[0] !== composed.get(request.system)) throw systemRefusal();
      // The session's output cap, never above what OpenCode itself set (the model's
      // own maximum), so a model with a lower maximum is never asked for more.
      const cap = sessions.get(input?.sessionID)?.limits?.maxOutputTokens;
      if (cap !== undefined && output && typeof output === "object") {
        const own = output.maxOutputTokens;
        output.maxOutputTokens = Number.isSafeInteger(own) && own > 0 ? Math.min(cap, own) : cap;
      }
      return true;
    },
    // A tool call of the run's last allowed step: refused before it executes, with
    // the never-executed result, so the run ends `max_steps` with nothing dispatched.
    toolRefusal(sessionID) {
      if (sessions.get(sessionID)?.limits?.finalStep !== true) return null;
      const error = new Error(`${NOT_EXECUTED}: max_steps`);
      error.code = NOT_EXECUTED;
      error.reason = "max_steps";
      return error;
    },
    // Rewrites `messages` (the host's array) in place for this model step, or throws
    // the model-send refusal.
    step(settings, sessionID, messages, refusal = null) {
      const taken = material.rotate(sessionID);
      material.claim(sessionID, taken, messages);
      let state = sessions.get(sessionID);
      if (!state) {
        state = { cursor: null, maxBody: 0, view: null, limits: null, tail: Promise.resolve() };
        sessions.set(sessionID, state);
      }
      const result = state.tail.then(async () => {
        if (connect) await windowRun(settings, sessionID, messages, state, refusal);
        else await run(settings, sessionID, messages, state, refusal);
        const request = material.deferred(sessionID, taken);
        if (request) {
          if (!composed.has(request.system)) await compose(settings, sessionID, request, true);
          material.managed(sessionID, request);
        }
      }).catch((error) => { material.failed(sessionID, taken); throw error; });
      state.tail = result.catch(() => {});
      return result;
    },
    // Deletion releases the connection, cached render and durable restart view.
    forget(sessionID) {
      const state = sessions.get(sessionID);
      if (state) {
        state.deleted = true;
        state.window?.dispose();
        state.connection?.close();
        void state.persistence?.remove().catch((error) => report({ code: "THALAMUS_SHIM_PERSIST_FAILED", detail: error.code }));
      }
      sessions.delete(sessionID);
      rides.forget(sessionID);
      material.forget(sessionID);
    },
    // Idle is not a transcript boundary: the next turn reuses its rendered
    // prefix. Deletion alone releases the window and its persisted view.
    event(event, sessionID) {
      const type = event?.type;
      if (type === "session.deleted") this.forget(sessionID);
      if (type === "message.removed" || type === "message.part.removed") sessions.get(sessionID)?.window?.remove(event?.properties?.messageID);
    },
    cached: (sessionID) => sessions.get(sessionID)?.window?.view ?? sessions.get(sessionID)?.view ?? null,
    settled: async (sessionID) => {
      const state = sessions.get(sessionID);
      await state?.opening;
      await state?.persistence?.flush();
      if (state?.error) throw state.error;
    },
  };
}
