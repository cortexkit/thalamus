// Benchmark-only wrapper around the Thalamus OpenCode 1 plugin. Normal installs never
// load this file: only the scaling benchmark names it as the plugin. It returns the real
// plugin's hooks unchanged unless THALAMUS_SCALING_HOOK_LOG names a file; then it also
// times every `experimental.chat.messages.transform` call (the hook OpenCode runs on each
// model step before it builds the request) and appends one JSON line per call:
//   {"start_ms": wall-clock start, "hook_ms": time inside the hook, "ok": completed
//    without throwing, "messages": messages OpenCode passed in}
// The wall-clock start lets the benchmark match each call to the model request it
// preceded; `hook_ms` comes from the monotonic clock.
import { appendFileSync } from "node:fs";
import thalamus from "../../opencode-plugin/thalamus/index.mjs";

const HOOK = "experimental.chat.messages.transform";

export default async function scalingTimedThalamus(input, options) {
  const hooks = await thalamus(input, options);
  const log = process.env.THALAMUS_SCALING_HOOK_LOG;
  const inner = hooks[HOOK];
  if (!log || typeof inner !== "function") return hooks;
  hooks[HOOK] = async function timedTransform(hookInput, output) {
    const startMs = Date.now();
    const started = performance.now();
    const messages = Array.isArray(output?.messages) ? output.messages.length : null;
    let ok = false;
    try {
      const result = await inner.call(this, hookInput, output);
      ok = true;
      return result;
    } finally {
      const hookMs = performance.now() - started;
      try {
        appendFileSync(log, JSON.stringify({ start_ms: startMs, hook_ms: hookMs, ok, messages }) + "\n");
      } catch {}
    }
  };
  return hooks;
}
