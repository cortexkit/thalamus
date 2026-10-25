// The tool gate of a runner-managed session, decided in the plugin. The module pushes
// a small record on every window open and watch reply: whether the launch is active,
// whether this session is the one it admitted, and whether the runner still serves it.
// A real tool call is refused at once unless the newest record allows it; the hook
// never asks the module and never waits for a reply. The record only lets the plugin
// refuse early: the module checks the same facts again when it executes a native
// tool, so a record that is out of date can never let a call run.
import { failure } from "../transport.mjs";

export const TOOL_REFUSED = "THALAMUS_TOOL_REFUSED";
// Encoded records above this size are refused; the ordinary one is about 200 bytes.
export const MAX_RECORD_BYTES = 4096;
const FIELDS = ["schema", "launch_epoch", "revision", "session_id", "active", "recorded", "serving"];
const SERVING = new Set(["live", "parked", "ended", "retired", "unbound"]);
const TERMINAL = new Set(["ended", "retired"]);
const EPOCH = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
// The bridge's execution refusals that mean "this session may not run tools": an
// inactive or unknown launch, a session the launch did not admit, and a runner
// session that ended or was retired. Every other failure keeps its own error.
const EXECUTION_REFUSALS = new Set(["unauthorized", "not_admitted", "session_not_served"]);

// Passed to `toolCallRefusal` when the plugin itself refused the call.
export const LOCALLY_REFUSED = Object.freeze({ local: true });

// The only place a refused real tool call of a runner-managed session becomes the
// error the model reads. It is the marker the module's former preflight produced, so
// the model sees the same text whether the plugin or the module refused the call.
// Returns null for any other failure, which keeps its own error: a missing sink, a
// provider error such as `tool_not_selected`, or a transport failure.
export function toolCallRefusal(cause) {
  const refused = cause === LOCALLY_REFUSED ||
    (cause?.code === "http_status" && cause.status === 401 && EXECUTION_REFUSALS.has(cause.bridgeError));
  if (!refused) return null;
  const error = failure(TOOL_REFUSED);
  error.retryable = true;
  error.reason = "refused";
  return error;
}

// A complete record for `sessionID`, or null. A record missing a field, carrying an
// unknown one, or any value outside its domain is never used.
export function validRecord(value, sessionID) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const keys = Object.keys(value);
  if (keys.length !== FIELDS.length || !FIELDS.every((field) => Object.hasOwn(value, field))) return null;
  let bytes;
  try { bytes = Buffer.byteLength(JSON.stringify(value), "utf8"); } catch { return null; }
  if (bytes > MAX_RECORD_BYTES) return null;
  const { schema, launch_epoch: epoch, revision, session_id: session, active, recorded, serving } = value;
  if (schema !== 1 || typeof epoch !== "string" || !EPOCH.test(epoch) ||
      !Number.isSafeInteger(revision) || revision < 0 || typeof session !== "string" || session !== sessionID ||
      typeof active !== "boolean" || typeof recorded !== "boolean" || !SERVING.has(serving)) return null;
  return Object.freeze({ epoch, revision, session, active, recorded, serving });
}

// One session's gate state, owned by its window connection. `withdraw` makes the gate
// unusable until a reply sent after it installs a new record; the connection calls it
// when it closes, reopens or loses its watch.
export function createToolGate(sessionID) {
  let record = null;
  let usable = false;
  return {
    // `open` marks an open reply: only those may introduce another launch's record.
    install(value, { open = false } = {}) {
      const next = validRecord(value, sessionID);
      if (!next) { usable = false; return; }
      if (record) {
        if (next.epoch === record.epoch) {
          // An older snapshot never restores what a newer one withdrew.
          if (next.revision < record.revision) return;
          if (next.revision === record.revision &&
              (next.active !== record.active || next.recorded !== record.recorded || next.serving !== record.serving)) {
            usable = false;
            return;
          }
          // An ended or retired session stays refused for the rest of its launch.
          if (TERMINAL.has(record.serving)) return;
        } else if (!open) {
          usable = false;
          return;
        }
      }
      record = next;
      usable = true;
    },
    withdraw() { usable = false; },
    allows(id) {
      return usable && record !== null && record.session === id && record.active === true &&
        record.recorded === true && record.serving === "live";
    },
  };
}
