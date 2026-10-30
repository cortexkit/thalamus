import { connect as connectNeutral, shimEnvelope as windowEnvelope } from "./neutral/transport.mjs";
import { SHIM_PROTOCOL_VERSION } from "../transport.mjs";
import { frozenDigest } from "./digest.mjs";
import { createToolGate } from "./tool-gate.mjs";

export { SHIM_PROTOCOL_VERSION };
export { WINDOW_PROTOCOL_VERSION, MAX_REPLY_BYTES, shimExchange, postEvents } from "./neutral/transport.mjs";

// The synchronous OpenCode shim still speaks protocol 3; window traffic is v4.
export function shimEnvelope(sessionID) {
  return { ...windowEnvelope(sessionID), protocol_version: SHIM_PROTOCOL_VERSION };
}

export function connect(settings, sessionID, options = {}) {
  const gate = createToolGate(sessionID);
  const connection = connectNeutral(settings, sessionID, { ...options,
    queueOptions: { messageID: (message) => message.info.id, modelDigest: frozenDigest },
    withdraw: () => gate.withdraw(), control: (reply, flags) => gate.install(reply.tool_gate, flags) });
  const open = connection.open;
  return Object.assign(connection, {
    // OpenCode's native compaction marker is an open field, not a message entry.
    open: (marker, fresh = false) => open(marker === undefined ? undefined : { window_marker: marker }, fresh),
    toolGate: (id) => gate.allows(id),
  });
}
