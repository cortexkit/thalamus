// The system and tool content one Pi provider request carries, read from the request body Pi
// hands to its `before_provider_request` extension event (Pi 1.3.0
// dist/core/extensions/types.d.ts:692-696, emitted from runner.js:1066-1093 with the body the
// provider adapter built: pi-ai dist/api/openai-completions.js:186-191). That body is the one
// the provider receives unless a later extension replaces it; in a bridged session this
// extension is the only one registered. Magic Context uses this material to prove that a
// history cut fits the next request (MC b058b08e marker-envelope.ts:53-73, MarkerEnvelope).

const plain = (value) => value !== null && typeof value === "object" && !Array.isArray(value);
const SYSTEM_ROLES = new Set(["system", "developer"]);

/**
 * The material of an `openai-completions` request body, or undefined when any part of it is
 * not in a shape this reader knows. Pi 1.3.0 builds that body in
 * pi-ai dist/api/openai-completions.js: top-level `tools` from the current tool declarations
 * (buildParams, lines 568-610), system text as `system` or `developer` messages and tool
 * additions anchored on a `{ role: "system", tools }` message (convertMessages, lines 913-925),
 * and each tool as a JSON-schema `function` or a grammar `custom` tool (convertTools, lines
 * 1133-1165). A `function` tool's name, description and schema are exact, so it goes into
 * `tools`; any other tool shape that names itself is sent but has no JSON schema to count, so
 * its name goes into `unobserved_tools`. Only tools present in this body are named: a tool
 * Pi has registered but does not send is never in the result.
 */
function openAiCompletions(payload) {
  if (!plain(payload) || !Array.isArray(payload.messages)) return;
  if (payload.tools !== undefined && !Array.isArray(payload.tools)) return;
  const system = [];
  const tools = [];
  const unobserved = [];
  const take = (tool) => {
    if (!plain(tool)) return false;
    const fn = tool.function;
    if (tool.type === "function" && plain(fn) && typeof fn.name === "string" && fn.name &&
        (fn.description === undefined || typeof fn.description === "string") &&
        (fn.parameters === undefined || plain(fn.parameters))) {
      // A tool sent without a description or schema carries no bytes for it; "" and {} give
      // Magic Context the same nothing to count.
      tools.push({ name: fn.name, description: fn.description ?? "", inputSchema: fn.parameters ?? {} });
      return true;
    }
    const name = tool.type === "function" ? fn?.name : tool[tool.type]?.name;
    if (typeof name !== "string" || !name) return false;
    unobserved.push(name);
    return true;
  };
  for (const tool of payload.tools ?? []) if (!take(tool)) return;
  for (const message of payload.messages) {
    if (!plain(message) || !SYSTEM_ROLES.has(message.role)) continue;
    if (message.tools !== undefined) {
      if (!Array.isArray(message.tools)) return;
      for (const tool of message.tools) if (!take(tool)) return;
    }
    const content = message.content;
    if (typeof content === "string") system.push(content);
    else if (Array.isArray(content)) {
      for (const part of content) {
        if (part?.type !== "text" || typeof part.text !== "string") return;
        system.push(part.text);
      }
    } else if (content !== undefined && content !== null) return;
  }
  const names = [...tools.map((tool) => tool.name), ...unobserved];
  // A name sent twice makes the sent tool set ambiguous; Magic Context refuses such material.
  if (new Set(names).size !== names.length) return;
  return { system, tools, unobserved_tools: unobserved.sort() };
}

const READERS = { "openai-completions": openAiCompletions };

/**
 * The request's final system strings and every tool it sends, or undefined when the body's
 * API has no reader here or the body is not in the shape its reader knows. Other APIs
 * (Anthropic's, for one, which can add and remove tools inside system blocks) are not read:
 * their material stays missing, and without complete material the lane never asks Magic
 * Context to move Pi's native compaction boundary (mc-marker.mjs, `advanceMarker`).
 */
export function requestMaterial(api, payload) {
  try {
    const material = READERS[api]?.(payload);
    // A detached copy: Pi may reuse the body after the handler returns.
    return material && structuredClone(material);
  } catch {
    return undefined;
  }
}
