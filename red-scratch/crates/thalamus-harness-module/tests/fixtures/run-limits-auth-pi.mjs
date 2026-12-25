// Stand in for the auth plugin's final Anthropic request-body clamp.
export default function runLimitsAuthStandIn(pi) {
  pi.on("before_provider_request", (event, ctx) => {
    const session = ctx.sessionManager.getSessionId();
    const cap = globalThis[Symbol.for("cortexkit.routing")]?.(session)?.max_output_tokens();
    const body = event.payload;
    if (cap == null || typeof body?.max_tokens !== "number") return;
    return { ...body, max_tokens: Math.min(body.max_tokens, cap) };
  });
}
