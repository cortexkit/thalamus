// The output cap every model request carries (runner contract §9.3.1, llm-runner 0.10.1:
// every step's output is bounded, whether or not the run asked for a cap).
import type { SessionContext } from "./host.ts";

// The runner's documented default, for a request OpenCode sends with no cap of its own.
// OpenCode fills `maxTokens` from the model's catalog output limit for most drivers; its
// OpenAI Responses drivers leave the member out, and the model would then write until the
// provider's own limit. Every Responses model the shared server lists for the providers it
// enables (OpenAI, OpenCode and OpenCode Go: 112 models on OpenCode 2.4.2, the smallest
// limit 128,000) allows at least this many output tokens.
export const DEFAULT_MAX_OUTPUT_TOKENS = 32_000;

type Options = SessionContext["options"];

function positive(value: unknown): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0 ? value : undefined;
}

// The request's options with its output cap: the run's cap, never above what OpenCode put
// there (the model's own limit); OpenCode's value when the run set none; the default when
// neither did. A cap routing resolved for the run (`exact`) is the request's output
// exactly: routing already holds it within the model's catalog limit, and OpenCode's own
// figure is at most 32,000 whatever the model allows. Returns `options` itself when its
// cap is already that.
export function withOutputCap(options: Options, runCap: unknown, exact = false): Options {
  const own = positive(options?.maxTokens);
  const cap = positive(runCap);
  const bound =
    cap === undefined ? own ?? DEFAULT_MAX_OUTPUT_TOKENS : exact || own === undefined ? cap : Math.min(own, cap);
  return bound === options?.maxTokens ? options : { ...options, maxTokens: bound };
}

// The request's options with the run's temperature (runner contract §9.3.1), which the module
// names only when the run's send asked for one and its model takes one. Every other request
// keeps the options it had.
export function withTemperature(options: Options, temperature: unknown): Options {
  return typeof temperature === "number" && Number.isFinite(temperature) ? { ...options, temperature } : options;
}
