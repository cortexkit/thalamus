import { randomUUID } from "node:crypto";
import { installRouting } from "./routing.mjs";
import { nativeTools } from "./native-tools.mjs";
import { createShim } from "./shim/index.mjs";
import { createCost } from "./shim/cost.mjs";
import { connect, postEvents } from "./shim/transport.mjs";
import { numberParts, cleanModelText, exposeModelText } from "./shim/tags.mjs";
import { hostCompactionRefusal } from "./shim/host-config.mjs";
import { LOCALLY_REFUSED, toolCallRefusal } from "./shim/tool-gate.mjs";
import {
  BRIDGE_PROTOCOLS, CAPABILITIES, DEADLINE_MS, PLUGIN_VERSION, PROTOCOL_VERSION,
  encode, exchange, failure, settingsFromEnv, within,
} from "./transport.mjs";

export const QUEUE_CAPACITY = 64;
export const SESSION_CAPACITY = 128;

function identity(value) {
  if (typeof value !== "string" || !value.trim() || value.length > 512) {
    throw failure("invalid_identity");
  }
  return value;
}

// Strings Rust's `str::trim` empties: the Unicode White_Space characters. JavaScript's
// `trim` also removes U+FEFF but keeps U+0085, so neither rule alone matches the module.
const RUST_BLANK = /^[\t\n\v\f\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]*$/;
// A JSON string escape of an unpaired UTF-16 surrogate. JSON.stringify escapes only
// unpaired ones, and the module's JSON parser refuses them, so such a request never
// reached a decision. The lookbehind skips an escaped backslash followed by "u".
const LONE_SURROGATE = /(?<!\\)(?:\\\\)*\\ud[89a-f][0-9a-f]{2}/;
// The fixed-length request id of the locally built envelope; only its size matters.
const LOCAL_REQUEST_ID = "00000000-0000-4000-8000-000000000000";

// An id the module's preflight accepted: this plugin's own rule and the module's
// (at most 512 UTF-8 bytes, not blank after Rust's trim) together.
function wireIdentity(value) {
  identity(value);
  if (RUST_BLANK.test(value) || Buffer.byteLength(value, "utf8") > 512) throw failure("invalid_identity");
  return value;
}

export function eventSession(event) {
  const props = event?.properties;
  return typeof event?.type === "string" && event.type.startsWith("session.") && props?.info?.id
    ? props.info.id
    : props?.sessionID ?? props?.info?.sessionID ?? props?.part?.sessionID;
}

// `createBridge` owns only the module-authenticated harness lane and its runner shim.
export function createBridge({ env = process.env, now = () => performance.now(), report = (entry) => {
  process.stderr.write(JSON.stringify(entry) + "\n");
} } = {}) {
  let settings;
  try {
    settings = settingsFromEnv(env);
  } catch {
    // Keep refusal hooks installed when the private launch settings are invalid.
  }
  const sessions = new Map();
  installRouting({ settings, sessions, now });
  const queue = [];
  const waiters = [];
  let active = false;
  let sequence = 0;
  let overflow = 0;
  let failed = 0;
  let nativeReady = false;
  // Set once the module admits a session as runner-managed. A private host serves one
  // session, so from then on every real tool call is decided by the local tool gate,
  // including one for a session the module never admitted.
  let runnerLaunch = false;
  let hostRefusal = null;
  let hostRefusalReported = false;
  const cost = createCost();
  const shim = createShim({ now, report, cost, connect, numberParts, cleanModelText, exposeModelText,
    postEvents: (sessionID, batch) => postEvents(settings, sessionID, batch, now) });

  function envelope(sessionID) {
    return { protocol_version: PROTOCOL_VERSION, request_id: randomUUID(), session_id: identity(sessionID) };
  }

  function diagnostic(code, hook, seq, reason) {
    try { report({ code, hook, sequence: seq, reason, loss: { overflow, failed } }); } catch {}
  }

  async function admit(sessionID, deadline) {
    identity(sessionID);
    if (!settings) throw failure("invalid_launch_settings");
    let state = sessions.get(sessionID);
    if (!state) {
      if (sessions.size >= SESSION_CAPACITY) throw failure("session_capacity");
      state = { admitted: false, pending: null, runnerManaged: false };
      sessions.set(sessionID, state);
    }
    if (state.admitted) return state;
    if (!state.pending) {
      state.pending = (async () => {
        const capabilities = { ...CAPABILITIES, ...(nativeReady ? { native_tools: true } : {}) };
        const reply = await exchange(settings, "/bridge/v2/admit", {
          ...envelope(sessionID),
          plugin_version: PLUGIN_VERSION,
          bridge_protocols: BRIDGE_PROTOCOLS,
          opencode_version: settings.version,
          capabilities,
        }, deadline, now);
        if (reply.decision !== "allow") {
          throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
        }
        state.runnerManaged = reply.runner_managed === true;
        if (state.runnerManaged) runnerLaunch = true;
        state.admitted = true;
      })().finally(() => { state.pending = null; });
    }
    await within(state.pending, deadline, now);
    return state;
  }

  function startAdmission(sessionID) {
    void admit(sessionID, now() + DEADLINE_MS).catch((error) => {
      diagnostic("THALAMUS_ADMISSION_FAILED", "admission", undefined, error?.code);
    });
  }

  function observe(hook, sessionID, payload) {
    const seq = ++sequence;
    try {
      identity(sessionID);
    } catch {
      failed++;
      diagnostic("THALAMUS_OBSERVE_UNROUTABLE", hook, seq, "invalid_identity");
      return;
    }
    if (queue.length >= QUEUE_CAPACITY) {
      overflow++;
      diagnostic("THALAMUS_OBSERVE_OVERFLOW", hook, seq, "queue_capacity");
      return;
    }
    try {
      const request = JSON.parse(encode({ ...envelope(sessionID), hook, payload, sequence: seq }));
      queue.push({ request });
    } catch {
      failed++;
      diagnostic("THALAMUS_OBSERVE_FAILED", hook, seq, "invalid_payload");
      return;
    }
    if (!active) void drain();
  }

  function observeSafely(hook, read) {
    try {
      const { sessionID, payload } = read();
      observe(hook, sessionID, payload);
    } catch {
      failed++;
      diagnostic("THALAMUS_OBSERVE_FAILED", hook, undefined, "invalid_payload");
    }
  }

  async function drain() {
    active = true;
    try {
      while (queue.length) {
        const item = queue.shift();
        const deadline = now() + DEADLINE_MS;
        try {
          if (item.request.payload?.event?.type !== "session.deleted") {
            await admit(item.request.session_id, deadline);
          }
          const reply = await exchange(settings, "/bridge/v2/observe", {
            ...item.request, loss: { overflow, failed },
          }, deadline, now);
          if (reply.accepted !== true) throw failure("invalid_reply");
        } catch (error) {
          failed++;
          diagnostic("THALAMUS_OBSERVE_FAILED", item.request.hook, item.request.sequence, error?.code);
        }
      }
    } finally {
      active = false;
      for (const resolve of waiters.splice(0)) resolve();
    }
  }

  // Whether real tool calls of this session are decided by the local tool gate. The
  // path follows the module's admission reply, never whether a gate record happens to
  // be present: a runner-managed session without a usable record is refused, never
  // sent to the module's preflight.
  function runnerSession(sessionID) {
    return runnerLaunch || sessions.get(sessionID)?.runnerManaged === true;
  }

  // The local tool gate: the checks the module's preflight made, decided from the
  // newest record the module pushed. It sends nothing and awaits nothing. Returns the
  // refusal to throw, or null when the call may go on to its tool.
  function localToolRefusal(input, output) {
    try {
      if (!settings) throw failure("invalid_launch_settings");
      const sessionID = wireIdentity(input?.sessionID);
      if (LONE_SURROGATE.test(JSON.stringify(wireIdentity(input?.callID)))) throw failure("invalid_identity");
      const args = output?.args;
      if (!args || typeof args !== "object" || Array.isArray(args)) throw failure("invalid_payload");
      // The envelope the preflight sent, encoded under the same 1 MiB bound but never
      // sent. Its wire form must be one the module could parse: no unpaired surrogate,
      // and arguments that still serialize to an object (a toJSON may change them).
      const text = encode({ protocol_version: PROTOCOL_VERSION, request_id: LOCAL_REQUEST_ID, session_id: sessionID,
        hook: "tool.execute.before", payload: { tool: wireIdentity(input?.tool), call_id: wireIdentity(shim.callKey(sessionID, input?.callID)), args } });
      if (LONE_SURROGATE.test(text)) throw failure("invalid_payload");
      const wire = JSON.parse(text).payload.args;
      if (!wire || typeof wire !== "object" || Array.isArray(wire)) throw failure("invalid_payload");
      if (sessions.get(sessionID)?.admitted !== true || !shim.toolGate(sessionID)) throw failure("denied");
      return null;
    } catch (error) {
      if (error?.code === "tool_part_not_found") return error;
      return toolCallRefusal(LOCALLY_REFUSED);
    }
  }

  async function gate(hook, marker, prepare, transform) {
    const deadline = now() + DEADLINE_MS;
    try {
      const { sessionID, payload, local } = prepare();
      const state = await admit(sessionID, deadline);
      // A tool call that raced this session's admission and found it runner-managed
      // is decided locally like any other; it never reaches the module's preflight.
      if (hook === "tool.execute.before" && state.runnerManaged) {
        const refusal = localToolRefusal(...local);
        if (refusal) throw refusal;
        return;
      }
      const shimStep = hook === "experimental.chat.messages.transform" && state.runnerManaged;
      if (!shimStep) {
        const reply = await exchange(settings, "/bridge/v2/hook", {
          ...envelope(sessionID), hook, payload,
        }, deadline, now);
        if (reply.decision !== "allow") throw failure(reply.decision === "deny" ? "denied" : "invalid_reply");
      }
      if (transform) await transform(sessionID, state);
    } catch (cause) {
      if (cause?.code === "tool_part_not_found") throw cause;
      if (cause?.code === marker) throw cause;
      const error = failure(marker);
      error.retryable = true;
      error.reason = cause?.code === "deadline" ? "deadline" : "refused";
      throw error;
    }
  }

  const hooks = {
    config(config) {
      hostRefusal = hostCompactionRefusal(config);
      if (hostRefusal && !hostRefusalReported) {
        hostRefusalReported = true;
        diagnostic("THALAMUS_HOST_COMPACTION_ENABLED", "config", undefined, hostRefusal.detail);
      }
    },
    event(input) {
      const event = input?.event;
      const sessionID = eventSession(event);
      const state = sessions.get(sessionID);
      if (state && !state.admitted && event?.type === "message.updated" && event.properties?.info?.role === "assistant") state.assistantInfo = event;
      shim.event(event, sessionID, state?.runnerManaged === true);
      if (event?.type === "session.created") startAdmission(sessionID);
      // Most of OpenCode's bus events (file watching, language servers, installation)
      // belong to no session, so there is nothing to observe and nothing is lost. An
      // event that names a session the plugin can't use is still reported as loss.
      if (sessionID !== undefined && sessionID !== null) observe("event", sessionID, { event });
      if (event?.type === "session.deleted") sessions.delete(sessionID);
    },
    async "chat.message"(input, output) {
      startAdmission(input?.sessionID);
      if (sessions.get(input?.sessionID)?.runnerManaged === true) {
        await shim.preUser(settings, input, output);
        shim.message(settings, input, output);
      }
      observe("chat.message", input?.sessionID, { input, output });
    },
    async "chat.params"(input, output) {
      if (sessions.get(input?.sessionID)?.runnerManaged) {
        if (shim.params(input, output)) shim.cacheParams(input, output);
      }
    },
    "experimental.chat.system.transform"(input, output) {
      const state = sessions.get(input?.sessionID);
      if (state?.runnerManaged) return shim.system(settings, input, output);
      if (!state?.admitted) shim.capture(input, output);
    },
    "experimental.chat.messages.transform"(_input, output) {
      const started = now();
      return gate("experimental.chat.messages.transform", "THALAMUS_MODEL_SEND_REFUSED", () => {
        const messages = output?.messages;
        if (!Array.isArray(messages) || !messages.length) throw failure("invalid_identity");
        const sessionID = identity(messages[0]?.info?.sessionID);
        // Admitted runner sessions validate only their new suffix in the window;
        // constructing an observation's id list would reread the cached prefix.
        if (sessions.get(sessionID)?.runnerManaged) return { sessionID };
        const messageIDs = messages.map((message) => {
          if (identity(message?.info?.sessionID) !== sessionID) throw failure("invalid_identity");
          return identity(message?.info?.id);
        });
        return { sessionID, payload: { message_ids: messageIDs, message_count: messages.length } };
      }, async (sessionID, state) => {
        if (state.runnerManaged) {
          // Admission can finish after the assistant's first info event. Replay
          // that one event before streaming, without reading the history array.
          if (state.assistantInfo) { shim.event(state.assistantInfo, sessionID); state.assistantInfo = null; }
          await shim.step(settings, sessionID, output.messages, hostRefusal);
        }
      }).finally(() => {
        if (env.THALAMUS_SHIM_TIMING === "1") {
          try { report({ code: "THALAMUS_SHIM_STEP_TIME", hook_ms: now() - started }); } catch {}
        }
      });
    },
    "tool.execute.before"(input, output) {
      // OpenCode's built-in invalid reporter only formats an error; it cannot
      // execute the requested tool. Gating it can replace that error with a
      // transport refusal. Plan admission reserves its name for this reporter.
      if (input?.tool === "invalid") return;
      // OpenCode 1.18.35 calls this hook inside every tool's execute, before the tool
      // runs: built-in and plugin tools (session/tools.ts:106), MCP resource tools
      // (:175, :258, :338) and MCP tools (:402). Throwing here is the only point where a
      // call the model already made can still be kept from executing.
      const refusal = shim.toolRefusal(input?.sessionID, input?.tool);
      if (refusal) { shim.toolDenied(input); throw refusal; }
      if (runnerSession(input?.sessionID)) {
        const denied = localToolRefusal(input, output);
        if (denied) { shim.toolDenied(input); throw denied; }
        return;
      }
      // Sessions the module did not admit as runner-managed keep its preflight.
      return gate("tool.execute.before", "THALAMUS_TOOL_REFUSED", () => {
        if (!output?.args || typeof output.args !== "object" || Array.isArray(output.args)) {
          throw failure("invalid_payload");
        }
        return {
          sessionID: identity(input?.sessionID),
          payload: { tool: identity(input?.tool), call_id: identity(shim.callKey(input?.sessionID, input?.callID)), args: output.args },
          local: [input, output],
        };
      }).catch((error) => { shim.toolDenied(input); throw error; });
    },
    "tool.execute.after"(input, output) {
      observe("tool.execute.after", input?.sessionID, { input, output });
    },
  };

  return {
    hooks,
    cost,
    async initializeNativeTools() {
      try {
        const lane = await nativeTools({ settings, env, now,
          authorize: async (sessionID, callID) => {
            // A runner-managed session's call already passed the local gate in the
            // before hook. Check it again here, without a request: a session deleted
            // in between must be refused, never admitted again.
            if (runnerSession(sessionID)) {
              if (sessions.get(sessionID)?.admitted !== true || !shim.toolGate(sessionID)) {
                shim.toolDenied({ sessionID, callID });
                throw toolCallRefusal(LOCALLY_REFUSED);
              }
              return true;
            }
            await admit(sessionID, now() + DEADLINE_MS);
            return false;
          },
          callKey: (sessionID, callID) => shim.callKey(sessionID, callID),
          refused: (sessionID, callID) => shim.toolDenied({ sessionID, callID }),
          runnerTool: (name) => shim.runnerTool(name) });
        if (lane) {
          Object.assign(hooks, lane);
          nativeReady = true;
        }
      } catch {
        diagnostic("THALAMUS_NATIVE_TOOLS_FAILED", "catalog", undefined, "catalog_unavailable");
      }
      // Resuming a stored session emits no session.created event. The private host
      // names exactly the session whose admission the manager is waiting for.
      if (env.THALAMUS_BRIDGE_RESUME_SESSION) {
        await admit(env.THALAMUS_BRIDGE_RESUME_SESSION, now() + DEADLINE_MS);
      }
    },
    async idle() {
      if (active) await new Promise((resolve) => waiters.push(resolve));
    },
    stats: () => ({ queued: queue.length, active, overflow, failed, sessions: sessions.size }),
  };
}
