// Fake Magic Context host runner for the user-bridge live probe. The fake
// module's admission binding points here. Every model step sends one frame
// through the relay transport Thalamus injects, and the step's view is the
// host's messages unchanged (a pass-through), so a relay failure refuses the step.
export async function createBridgeAdapter(options) {
  if (!options?.transport) throw new Error("relay transport missing");
  return {
    async run({ sessionId, messages }) {
      const reply = await options.transport.request("run", Buffer.from(JSON.stringify({ session: sessionId, count: messages.length })), { deadlineMs: Date.now() + 5_000 });
      const answer = JSON.parse(Buffer.from(reply).toString("utf8"));
      if (answer?.view !== "pass-through") throw Object.assign(new Error("unexpected relay answer"), { code: "probe_bad_answer" });
      return { messages, kind: "ordinary" };
    },
    isFallbackAdmissible: () => ({ admissible: false, reason: "probe" }),
    recordProviderUsage() {},
    async recordHostFact() { return { accepted: true }; },
    receipt() { return undefined; },
    async advanceNativeMarker() { return { kind: "deferred", reason: "probe" }; },
    onOutcome() {},
    async onSessionDeleted() {},
    async dispose() {},
  };
}
