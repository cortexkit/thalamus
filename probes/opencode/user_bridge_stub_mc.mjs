// Stand-in for Magic Context's standalone OpenCode plugin in the user-bridge
// live probe. It is loaded after Thalamus's user entry and records, for each
// hook call, the session and whether Thalamus's ownership marker was present.
// Like Magic Context, it stands down for a marked session and otherwise "acts"
// (here: only records that it acted; it changes nothing).
import { appendFileSync } from "node:fs";

const MARKER = Symbol.for("cortexkit.bridged-sessions");
const record = (entry) => appendFileSync(process.env.USER_BRIDGE_PROBE_STUB_LOG, JSON.stringify(entry) + "\n");
const marked = (session) => {
  const map = globalThis[MARKER];
  return map instanceof Map && map.get(session)?.product === "thalamus";
};
const role = (session) => {
  const map = globalThis[MARKER];
  return map instanceof Map ? map.get(session)?.role ?? null : null;
};
// The same session lookup Thalamus's bridge uses for `event` payloads.
const eventSession = (event) => {
  const props = event?.properties;
  return typeof event?.type === "string" && event.type.startsWith("session.") && props?.info?.id
    ? props.info.id
    : props?.sessionID ?? props?.info?.sessionID ?? props?.part?.sessionID;
};

function hook(name, sessionOf) {
  return async (input, output) => {
    const session = sessionOf(input, output);
    if (typeof session !== "string") return;
    const standDown = marked(session);
    record({ hook: name, session, marker: standDown, role: role(session), acted: !standDown });
  };
}

export default async function stubMagicContext() {
  return {
    event: hook("event", (input) => eventSession(input?.event)),
    "chat.message": hook("chat.message", (input) => input?.sessionID),
    "experimental.chat.messages.transform": hook("experimental.chat.messages.transform", (_input, output) => output?.messages?.[0]?.info?.sessionID),
    "experimental.chat.system.transform": hook("experimental.chat.system.transform", (input) => input?.sessionID),
    "chat.params": hook("chat.params", (input) => input?.sessionID),
    "tool.execute.before": hook("tool.execute.before", (input) => input?.sessionID),
  };
}
