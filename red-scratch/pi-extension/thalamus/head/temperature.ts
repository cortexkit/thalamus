// The run's temperature (llm-runner `temperature`) on the request Pi sends.
//
// Pi has no temperature of its own for a run, so it goes in at `before_provider_request`, the
// last point where an extension can change the request, as the output cap does
// (head/output-cap.ts). Where it belongs is recognised by the request's shape. A request in
// none of the known shapes, or one that lets a Claude model think, which then takes no
// temperature, is left as it is.
type Json = Record<string, unknown>;

function object(value: unknown): Json | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? (value as Json) : undefined;
}

const thinks = (holder: Json | undefined) => {
  const type = object(holder?.thinking)?.type;
  return type !== undefined && type !== "disabled";
};

// `payload` with `temperature`, or `undefined` when it stays as it is. The payload passed in
// is never changed.
export function temperaturePayload(payload: unknown, temperature: number): Json | undefined {
  const request = object(payload);
  if (request === undefined || thinks(request) || thinks(object(request.additionalModelRequestFields))) return undefined;
  // Google: the SDK's flattened `config`, the REST `generationConfig`, and the Interactions
  // API's `generation_config`. Then Bedrock Converse.
  for (const key of ["config", "generationConfig", "generation_config", "inferenceConfig"]) {
    const holder = object(request[key]);
    if (holder) return { ...request, [key]: { ...holder, temperature } };
  }
  // Anthropic Messages, OpenAI Chat Completions and Responses, Mistral.
  return Array.isArray(request.messages) || Array.isArray(request.input) ? { ...request, temperature } : undefined;
}
