// Fake Magic Context host runner for the user-bridge live probe. The fake
// module's admission binding points here. Every model step sends one frame
// through the relay transport Thalamus injects, and the step's view is the
// host's messages unchanged (a pass-through), so a relay failure refuses the step.
// Publish a pending lineage and return accepted system guidance too: the bridge
// requires both before a managed conversation can reach the provider.
export async function createBridgeAdapter(options) {
  if (!options?.transport) throw new Error("relay transport missing");
  let published;
  let request = 0;
  return {
    async run({ sessionId, messages }) {
      const reply = await options.transport.request("run", Buffer.from(JSON.stringify({ session: sessionId, count: messages.length })), { deadlineMs: Date.now() + 5_000 });
      const answer = JSON.parse(Buffer.from(reply).toString("utf8"));
      if (answer?.view !== "pass-through") throw Object.assign(new Error("unexpected relay answer"), { code: "probe_bad_answer" });
      published = { request_id: `probe-${sessionId}-${++request}`, delivery: "pending",
        lineage_id: `probe-lineage-${sessionId}`, served_through_ordinal: 0, unserved_subjects: [] };
      return { messages, kind: "ordinary", receipt: published };
    },
    isFallbackAdmissible: () => ({ admissible: false, reason: "probe" }),
    recordProviderUsage() {},
    async recordHostFact(fact) {
      return { accepted: true, ...(fact.kind === "system_prompt" ? { system: ["Magic Context probe guidance", ...fact.system] } : {}) };
    },
    receipt() { return published; },
    async advanceNativeMarker() { return { kind: "deferred", reason: "probe" }; },
    onOutcome() {},
    async onSessionDeleted() {},
    async dispose() {},
  };
}
