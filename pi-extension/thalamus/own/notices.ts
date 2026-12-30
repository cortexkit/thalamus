import type { ExtensionAPI, SessionManager } from "../host.ts";

export type Notice = {
  session_id: string;
  message_id: string;
  text: string;
  label?: string;
  source: string;
  start: boolean;
};

export function notices(pi: Pick<ExtensionAPI, "sendMessage">, manager: SessionManager) {
  // Pi keeps a steer in memory until its agent takes it. A retry in that interval
  // must not queue it again, including when the same window reconnects.
  const queued = new Set<string>();
  let closed = false;
  const storedIds = () => manager.getEntries().flatMap((entry) => {
    if (entry.type !== "custom_message" || entry.customType !== "cortexkit-notice") return [];
    const id = (entry.details as { cortexkit?: { id?: unknown } } | undefined)?.cortexkit?.id;
    return typeof id === "string" ? [id] : [];
  });
  const accept = (input: Notice) => {
    if (closed) throw new Error("This Pi window is closing.");
    if (input.session_id !== manager.getSessionId()) return { state: "gone" };
    if (queued.has(input.message_id)) return { state: "handed" };
    if (!storedIds().includes(input.message_id)) {
      pi.sendMessage({
        customType: "cortexkit-notice",
        content: input.text,
        display: true,
        details: { cortexkit: { id: input.message_id, source: input.source } },
        // With `triggerTurn: false`, Pi keeps a message from a running turn until that turn has ended.
      }, { ...(input.start ? { triggerTurn: true } : {}), deliverAs: "steer" });
      queued.add(input.message_id);
    }
    // Delivery is confirmed when the entry appears in Pi's session journal.
    return { state: "handed" };
  };
  return {
    accept,
    settled() { if (queued.size) for (const id of storedIds()) queued.delete(id); },
    close() { closed = true; },
  };
}
