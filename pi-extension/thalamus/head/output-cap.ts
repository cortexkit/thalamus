// The run's output cap (llm-runner `max_output_tokens`) on the request Pi sends.
//
// Pi has no per-run output limit: each provider's request builder writes its own output
// field from the model's maximum (Pi's `buildBaseOptions` always sets one). The runner
// declares `max_output_tokens` on Pi, so every model request of a capped run must carry a
// limit no higher than the cap. `capPayload` lowers the output field a request carries to
// the cap in `before_provider_request`, the last point where an extension can change the
// request, and keeps the rule Pi's own builders follow when given a smaller limit: an
// Anthropic manual thinking budget leaves 1,024 tokens for the answer, and is left out
// when less than Anthropic's 1,024-token minimum would remain. A cap routing resolved for
// the run is exact: the field is set to it, raised as well as lowered.
//
// The field is recognised by the request's shape, not by Pi's `api` name: a sign-in
// plugin can register its own stream under a built-in api name and build a request of a
// different shape. A request carrying none of these fields is left as it is. Sign-in
// plugins whose own stream builds the request read the same cap from the routing handle
// (`max_output_tokens()`, head/routing.ts) and apply it themselves, as anthropic-auth
// does; lowering a field here first changes nothing they do, since both take the lesser
// value.
//
// Only the objects holding a lowered field are copied: the messages, which make up
// nearly all of a request, are shared with Pi's payload, never copied or walked.

// OpenAI's Responses API refuses `max_output_tokens` below 16, as Pi's own builders note.
const RESPONSES_MIN_OUTPUT_TOKENS = 16;
// Anthropic's smallest manual thinking budget, and the answer room Pi and anthropic-auth
// keep beside one.
const MIN_THINKING_BUDGET = 1_024;
const MIN_ANSWER_TOKENS = 1_024;

type Json = Record<string, unknown>;

function object(value: unknown): Json | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? (value as Json) : undefined;
}

function count(value: unknown): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0 ? value : undefined;
}

// `holder` with `field` lowered to `cap` (never below `floor`) when it is set and
// higher, as a copy; `holder` itself when nothing changes. With `exact`, a set field is
// moved to `cap` whether that lowers or raises it.
function lowered(holder: Json, field: string, cap: number, floor = 1, exact = false): Json {
  const current = count(holder[field]);
  const limit = Math.max(cap, floor);
  const change = current !== undefined && (exact ? limit !== current : limit < current);
  return change ? { ...holder, [field]: limit } : holder;
}

// `holder` with its Anthropic manual thinking budget fitted under `ceiling` as Pi's
// Anthropic builder fits it, as a copy; `holder` itself when nothing changes. Adaptive
// thinking has no budget and is left alone.
function fitted(holder: Json, ceiling: number | undefined): Json {
  const thinking = object(holder.thinking);
  const budget = count(thinking?.budget_tokens);
  if (thinking?.type !== "enabled" || ceiling === undefined || budget === undefined) return holder;
  const room = Math.min(budget, ceiling - MIN_ANSWER_TOKENS);
  if (room < MIN_THINKING_BUDGET) {
    const { thinking: _left, ...rest } = holder;
    return rest;
  }
  return room < budget ? { ...holder, thinking: { ...thinking, budget_tokens: room } } : holder;
}

// `request[key]` replaced by `change(request[key])` when it is an object and the change
// copies it.
function nested(request: Json, key: string, change: (holder: Json) => Json): Json {
  const holder = object(request[key]);
  if (holder === undefined) return request;
  const next = change(holder);
  return next === holder ? request : { ...request, [key]: next };
}

// `payload` with every output field it carries lowered to `cap`, or `undefined` when
// nothing needed lowering. A cap routing resolved (`exact`) sets each field the payload
// carries to the cap, raising it too: routing holds it within the model's catalog limit,
// and the request asks for exactly that. A field the payload leaves out stays out. The
// payload passed in is never changed.
export function capPayload(payload: unknown, cap: number, exact = false): Json | undefined {
  const original = object(payload);
  if (original === undefined || count(cap) === undefined) return undefined;
  let request = original;
  // Anthropic Messages (and its manual thinking), OpenAI Chat Completions, Mistral.
  for (const field of ["max_tokens", "max_completion_tokens", "maxTokens"]) request = lowered(request, field, cap, 1, exact);
  request = fitted(request, count(request.max_tokens));
  // An OpenAI-compatible server's separate reasoning budget shares the response ceiling.
  // As in Pi's builder, a budget with no room left beside the answer is not sent at all.
  const ceiling = count(request.max_tokens) ?? count(request.max_completion_tokens);
  const reasoning = count(request.thinking_token_budget);
  if (ceiling !== undefined && reasoning !== undefined) {
    const room = Math.min(reasoning, ceiling - MIN_ANSWER_TOKENS);
    if (room <= 0) {
      const { thinking_token_budget: _left, ...rest } = request;
      request = rest;
    } else if (room < reasoning) request = { ...request, thinking_token_budget: room };
  }
  // OpenAI Responses, Azure and Codex.
  request = lowered(request, "max_output_tokens", cap, RESPONSES_MIN_OUTPUT_TOKENS, exact);
  // Google: the SDK's flattened `config`, the REST `generationConfig`, and the
  // Interactions API's `generation_config`.
  request = nested(request, "config", (config) => lowered(config, "maxOutputTokens", cap, 1, exact));
  request = nested(request, "generationConfig", (config) => lowered(config, "maxOutputTokens", cap, 1, exact));
  request = nested(request, "generation_config", (config) => lowered(config, "max_output_tokens", cap, 1, exact));
  // Bedrock Converse, with a Claude model's manual thinking in its extra fields.
  request = nested(request, "inferenceConfig", (config) => lowered(config, "maxTokens", cap, 1, exact));
  const inference = count(object(request.inferenceConfig)?.maxTokens);
  request = nested(request, "additionalModelRequestFields", (extra) => fitted(extra, inference));
  return request === original ? undefined : request;
}
