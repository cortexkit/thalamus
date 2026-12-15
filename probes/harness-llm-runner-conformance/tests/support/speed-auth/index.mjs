const routing = Symbol.for("cortexkit.routing");

export default { id: "conformance-speed-auth", async setup(ctx) {
  await ctx.session.hook("http.request", async ({ kind, sessionID, model }) => {
    if (kind !== "primary" || model.providerID !== "openai" || !model.id.startsWith("script-")) return;
    const handle = globalThis[routing]?.(sessionID);
    const choice = await handle?.accountFor({ provider: "openai", modelId: model.id, refusals: true });
    if (choice?.credential_id !== "kit-credential") throw new Error("routing did not admit the loopback account");
  });
} };
