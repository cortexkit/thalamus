// Host observations Magic Context's Pi adapter accepts through `recordHostFact` (MC f76234b8
// packages/pi-plugin/src/bridge-adapter-pi.ts, fact shapes in
// packages/plugin/src/hooks/magic-context/host-runner/bridge-types.ts:46-98). Every value is
// read from a Pi 1.3.0 extension event; the citations below name where.
//
// Todos: Pi 1.3.0 has no todo surface. Its built-in tools are read, bash, powershell, edit,
// write, grep, find and ls (dist/core/tools/index.js:19-28) and its extension events carry
// no todo state (dist/core/extensions/types.d.ts:535-1039), so no `todowrite` fact is sent.

const integer = (value) => Number.isSafeInteger(value) && value >= 0;

/**
 * The provider's meters for one completed request, from the assistant message Pi finishes
 * (`message_end`, types.d.ts:848-851; `usage` in pi-ai dist/types.d.ts:279-299). Pi already
 * reports them without overlap: `input` excludes cache reads and writes (pi-ai
 * dist/api/openai-completions.js:1166-1189). A reading whose prompt total is zero is no
 * reading: Pi starts every response at all-zero usage and keeps it when the provider reports
 * none (openai-completions.js:155-170), so zero stays missing rather than becoming a sample.
 */
export function providerUsage(usage) {
  const values = [usage?.input, usage?.cacheRead, usage?.cacheWrite, usage?.output];
  if (!values.every(integer) || values[0] + values[1] + values[2] <= 0) return undefined;
  return { input: values[0], cacheRead: values[1], cacheWrite: values[2], output: values[3] };
}

// Pi's stop reasons for a finished response (pi-ai dist/types.d.ts:301). `pending` and
// `deferred` are not terminal and produce no fact.
const TERMINAL = new Set(["stop", "length", "toolUse", "error", "aborted"]);

/**
 * The `provider_response` fact for the request `step` published, built from the assistant
 * message Pi finished for it, or undefined when that message does not belong to the request
 * (another model, a non-terminal stop) or a required value is missing.
 */
export function providerResponseFact(step, message, { observedAt }) {
  const model = step?.host?.model;
  if (message?.role !== "assistant" || !TERMINAL.has(message.stopReason) || typeof step?.receipt?.lineage_id !== "string" ||
      message.provider !== model?.provider || message.model !== model?.id ||
      !integer(observedAt) || observedAt === 0) return undefined;
  // `timestamp` is when the request started and `durationMs` how long the response took
  // (pi-ai dist/types.d.ts:385-392), so their sum is when it completed.
  const end = integer(message.timestamp) && Number.isFinite(message.durationMs) && message.durationMs >= 0 ?
    Math.round(message.timestamp + message.durationMs) : observedAt;
  const completedAt = Math.min(end, observedAt);
  const finishReason = typeof message.rawStopReason === "string" && message.rawStopReason ? message.rawStopReason : message.stopReason;
  const outcome = message.stopReason === "aborted" ? "aborted" :
    message.stopReason === "error" || message.errorMessage ? "failed" : "success";
  const usage = providerUsage(message.usage);
  return {
    kind: "provider_response",
    sessionId: step.session,
    lineageId: step.receipt.lineage_id,
    requestId: step.receipt.request_id,
    model: { providerID: model.provider, modelID: model.id },
    observedAt,
    completedAt,
    finishReason,
    outcome,
    // Pi keeps only the provider's error text on the message (pi-ai dist/types.d.ts:378).
    ...(typeof message.errorMessage === "string" && message.errorMessage ? { error: { message: message.errorMessage } } : {}),
    ...(usage ? { usage } : {}),
    contextWindow: step.host.contextWindow,
    ...(step.material ? { material: step.material } : {}),
  };
}

/**
 * The `system_prompt` fact: the system strings of the request body Pi is about to send, as
 * read by `requestMaterial`. Magic Context's returned strings are not written back into
 * Pi's request; the bridge reports what Pi sends and leaves the prompt to Pi.
 */
export function systemPromptFact(step, system, { observedAt }) {
  const model = step?.host?.model;
  if (!Array.isArray(system) || !system.every((text) => typeof text === "string") || typeof step?.receipt?.lineage_id !== "string" ||
      !model?.provider || !model.id || !integer(observedAt) || observedAt === 0) return undefined;
  return {
    kind: "system_prompt",
    sessionId: step.session,
    lineageId: step.receipt.lineage_id,
    model: { providerID: model.provider, modelID: model.id },
    observedAt,
    system: [...system],
  };
}
