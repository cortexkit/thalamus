// The thin shim for runner-managed OpenCode sessions. It holds no history logic:
// on each model step it sends the module the messages the module has not
// acknowledged yet, and applies the module's view (a list of edits) to the host's
// message array in place. See docs/harness-bridge-protocol.md, "OpenCode thin shim".
import { failure } from "../transport.mjs";
import { digest, wireMessage } from "./digest.mjs";
import { shimEnvelope, shimExchange } from "./transport.mjs";
import { apply, compile } from "./view.mjs";

export const HANDSHAKE = "/bridge/v3/shim/handshake";
export const STEP = "/bridge/v3/shim/step";
// A full resync of a long session is many requests; one model step may spend this
// long on them before it is refused.
export const STEP_BUDGET_MS = 30_000;
// Room left in each request for the envelope around its messages.
export const PAGE_RESERVE_BYTES = 4096;
// Every shim refusal carries this one reason; the cause stays in `detail`.
export const REFUSAL_REASON = "runner_view_unavailable";
const MARKER = "THALAMUS_MODEL_SEND_REFUSED";
const NO_BASE = Object.freeze({ last_mid: null, last_digest: null });
const DIGEST = /^[0-9a-f]{64}$/;

// A message the host will not change any more. Only a prefix of these moves the
// cursor; the first message still in progress, and everything after it, is sent
// on every step and never acknowledged.
export function complete(message) {
  const info = message?.info;
  return info?.role === "user" || typeof info?.time?.completed === "number" || (info?.error !== undefined && info?.error !== null);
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
export function locate(completed, cursor) {
  if (cursor.last_mid === null) return { start: 0, reset: true };
  for (let index = completed.length - 1; index >= 0; index--) {
    if (completed[index].info.id === cursor.last_mid) {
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

export function createShim({ now = () => performance.now(), budgetMs = STEP_BUDGET_MS, report = () => {} } = {}) {
  // Per session: the module's cursor as last confirmed (null until a handshake), the
  // module's request cap, the compiled view, and the tail of its serialized steps.
  const sessions = new Map();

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
    const reply = await shimExchange(settings, HANDSHAKE, request, JSON.stringify(request), deadline, now);
    const cursor = cursorOf(reply.cursor);
    if (!Number.isSafeInteger(reply.max_body_bytes) || reply.max_body_bytes < 2 * PAGE_RESERVE_BYTES) throw failure("invalid_reply");
    return { cursor, maxBody: reply.max_body_bytes };
  }

  // Sends the pages, moving the cursor after each acknowledged page. Returns the
  // final page's reply, or null when the module's cursor is not the base sent.
  async function upload(settings, sessionID, state, completed, pending, deadline) {
    const { start, reset } = locate(completed, state.cursor);
    const entries = [];
    for (let index = start; index < completed.length; index++) {
      const message = completed[index];
      const hash = digest(message);
      entries.push({ id: message.info.id, digest: hash, text: JSON.stringify({ id: message.info.id, digest: hash, message: wireMessage(message) }) });
    }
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

  async function run(settings, sessionID, messages, state) {
    const deadline = now() + budgetMs;
    try {
      if (!settings || !Array.isArray(messages) || !messages.every((m) => typeof m?.info?.id === "string")) throw failure("invalid_messages");
      let split = messages.findIndex((message) => !complete(message));
      if (split < 0) split = messages.length;
      const completed = messages.slice(0, split);
      const pending = messages.slice(split).map(wireMessage);
      for (let attempt = 0; ; attempt++) {
        if (!state.cursor) Object.assign(state, await handshake(settings, sessionID, deadline));
        const reply = await upload(settings, sessionID, state, completed, pending, deadline);
        if (reply === null) {
          // Another writer moved the cursor (or the module lost it): start over once.
          if (attempt > 0) throw failure("cursor_mismatch");
          state.cursor = null;
          continue;
        }
        const view = reply.view;
        if (!view || typeof view !== "object" || !Number.isSafeInteger(view.view_version)) throw failure("invalid_reply");
        if (Object.hasOwn(view, "edits")) state.view = compile(view.view_version, view.edits);
        else if (state.view?.version !== view.view_version) throw failure("invalid_reply");
        apply(messages, state.view);
        return;
      }
    } catch (cause) {
      // Forget the cursor: after any failure, the session's next model step starts
      // with a handshake instead of trusting the cursor this plugin last saw.
      state.cursor = null;
      // Without a fresh reply nothing may be sent: not the host's raw array, and
      // not an earlier view, since only the module can tag the new parts.
      throw refuse(cause);
    }
  }

  return {
    // Rewrites `messages` (the host's array) in place for this model step, or throws
    // the model-send refusal.
    step(settings, sessionID, messages) {
      let state = sessions.get(sessionID);
      if (!state) {
        state = { cursor: null, maxBody: 0, view: null, tail: Promise.resolve() };
        sessions.set(sessionID, state);
      }
      const result = state.tail.then(() => run(settings, sessionID, messages, state));
      state.tail = result.catch(() => {});
      return result;
    },
    // Drops a session's cursor and view cache; the next step starts with a handshake.
    forget(sessionID) {
      sessions.delete(sessionID);
    },
    // Forgets a session once it is deleted or goes idle.
    event(event, sessionID) {
      const type = event?.type;
      if (type === "session.deleted" || type === "session.idle" ||
          (type === "session.status" && event?.properties?.status?.type === "idle")) {
        sessions.delete(sessionID);
      }
    },
    cached: (sessionID) => sessions.get(sessionID)?.view ?? null,
  };
}
