import { appendFileSync } from "node:fs";
const record = (kind, value) =>
  appendFileSync(process.env.PROBE_PLUGIN_LOG, JSON.stringify({ kind, value }) + "\n");
export default {
  id: "thalamus-probe",
  effect: false,
    async session(input) {
    record("v2_session_loaded", Object.keys(input));
    if (input.session?.hook) {
      input.session.hook("context", async (...args) => record("v2_context", args));
    }
    return {};
  },
  async setup(input) {
    record("v2_loaded", Object.keys(input));
    for (const [key, value] of Object.entries(input)) {
      record("v2_surface_" + key, value && { keys: Object.keys(value), proto: Object.getOwnPropertyNames(Object.getPrototypeOf(value) || {}) });
    }
    record("v2_session", input.session && Object.keys(input.session));
    if (input.session?.hook) {
      input.session.hook("context", async (...args) => record("v2_context", args));
    }
    if (input.tool?.transform) {
      input.tool.transform(async (...args) => record("v2_tool_transform", args));
    }
    return {};
  },
};
