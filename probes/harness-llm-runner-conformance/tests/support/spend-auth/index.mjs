const routing = Symbol.for("cortexkit.routing");

export default { id: "conformance-spend-auth", async setup(ctx) {
  await ctx.session.hook("http.request", async ({ kind, sessionID, model }) => {
    if (kind !== "primary" || model.providerID === "openai") return;
    const handle = globalThis[routing]?.(sessionID);
    const choice = await handle?.accountFor({
      provider: model.providerID, modelId: model.id, refusals: true, step: "main",
    });
    if (choice?.credential_id !== "kit-credential") {
      throw new Error("routing did not admit the scripted model request");
    }
  });
} };
