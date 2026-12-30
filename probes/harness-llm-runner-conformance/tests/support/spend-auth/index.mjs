import { createHash } from "node:crypto";

const routing = Symbol.for("cortexkit.routing");
const witness = process.env.KIT_WITHDRAWAL_AUTH_WITNESS;
let sequence = 0;

function observe(fields) {
  if (!witness) return;
  void fetch(witness, { method: "POST", body: JSON.stringify({ ...fields, time: performance.now() }) }).catch(() => {});
}

export default { id: "conformance-spend-auth", async setup(ctx) {
  await ctx.session.hook("http.request", async ({ kind, sessionID, model, request }) => {
    const id = witness ? ++sequence : null;
    if (witness) {
      const body = await request.clone().text();
      let roles;
      try { roles = JSON.parse(body).messages?.map((message) => message.role); } catch {}
      observe({ phase: "request", id, kind, sessionID, model: model.id, path: new URL(request.url).pathname,
        digest: createHash("sha256").update(body).digest("hex"), roles });
    }
    if (kind !== "primary" || model.providerID === "openai") return;
    const handle = globalThis[routing]?.(sessionID);
    const choice = await handle?.accountFor({
      provider: model.providerID, modelId: model.id, refusals: true, step: "main",
    });
    if (witness) observe({ phase: "routing_answer", id, refused: choice?.routing_code ?? null });
    if (choice?.credential_id !== "kit-credential") {
      throw new Error("routing did not admit the scripted model request");
    }
  });
} };
