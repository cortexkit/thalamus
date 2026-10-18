// System bytes are read from the provider-formatted payload Pi hands to
// `before_provider_request`. Tool schemas are separate: this module has complete tool material
// only for `openai-completions`, which the native compaction marker needs.

const plain = (value) => value !== null && typeof value === "object" && !Array.isArray(value);
const SYSTEM_ROLES = new Set(["system", "developer"]);

/**
 * The complete material of an `openai-completions` request body, or undefined when any part of
 * it is not in a shape this reader knows. Pi 1.3.0 builds that body in
 * pi-ai dist/api/openai-completions.js: top-level `tools` from the current tool declarations
 * (buildParams, lines 568-610), system text as `system` or `developer` messages and tool
 * additions anchored on a `{ role: "system", tools }` message (convertMessages, lines 913-925),
 * and each tool as a JSON-schema `function` or a grammar `custom` tool (convertTools, lines
 * 1133-1165). Only tools present in this body are named: a tool Pi has registered but does not
 * send is never in the result.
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

function messageSystem(payload, field) {
  if (!plain(payload) || !Array.isArray(payload[field])) return;
  const system = [];
  for (const message of payload[field]) {
    if (!plain(message)) return;
    if (!SYSTEM_ROLES.has(message.role)) continue;
    if (typeof message.content !== "string") return;
    system.push(message.content);
  }
  return { system };
}

function openAiResponses(payload) {
  const material = messageSystem(payload, "input");
  if (!material) return;
  if (payload.instructions === undefined) return material;
  if (typeof payload.instructions !== "string") return;
  return { system: [payload.instructions, ...material.system] };
}

function openAiCodexResponses(payload) {
  if (!plain(payload) || typeof payload.instructions !== "string") return;
  const material = messageSystem(payload, "input");
  if (!material) return;
  return { system: [payload.instructions, ...material.system] };
}

function anthropicMessages(payload) {
  if (!plain(payload)) return;
  const value = payload.system;
  const system = [];
  if (value !== undefined) {
    if (typeof value === "string") system.push(value);
    else if (Array.isArray(value)) {
      for (const block of value) {
        if (!plain(block) || block.type !== "text" || typeof block.text !== "string" ||
            Object.keys(block).some((key) => !["type", "text", "cache_control"].includes(key)) ||
            (block.cache_control !== undefined && !plain(block.cache_control))) return;
        system.push(block.text);
      }
    } else return;
  }
  if (!Array.isArray(payload.messages)) return;
  for (const message of payload.messages) {
    if (!plain(message)) return;
    if (message.role !== "system") continue;
    if (!Array.isArray(message.content)) return;
    for (const block of message.content) {
      if (!plain(block)) return;
      if (block.type === "text" && typeof block.text === "string" &&
          Object.keys(block).every((key) => ["type", "text"].includes(key))) system.push(block.text);
      else if (block.type === "tool_addition" || block.type === "tool_removal") continue;
      else return;
    }
  }
  return { system };
}

function bedrockConverse(payload) {
  if (!plain(payload) || !Array.isArray(payload.messages)) return;
  const value = payload.system;
  if (value === undefined) return { system: [] };
  if (!Array.isArray(value)) return;
  const system = [];
  for (const block of value) {
    if (!plain(block)) return;
    if (typeof block.text === "string" && Object.keys(block).length === 1) {
      system.push(block.text);
      continue;
    }
    const cachePoint = block.cachePoint;
    if (plain(cachePoint) && Object.keys(block).length === 1 && cachePoint.type === "default" &&
        Object.keys(cachePoint).every((key) => ["type", "ttl"].includes(key)) &&
        (cachePoint.ttl === undefined || typeof cachePoint.ttl === "string")) continue;
    return;
  }
  return { system };
}

function googleSystem(payload) {
  if (!plain(payload) || !Array.isArray(payload.contents) || !plain(payload.config)) return;
  const instruction = payload.config.systemInstruction;
  if (instruction === undefined) return { system: [] };
  if (typeof instruction !== "string") return;
  return { system: [instruction] };
}

function googleGenerativeAi(payload) {
  return googleSystem(payload);
}

function googleVertex(payload) {
  return googleSystem(payload);
}

function mistralConversations(payload) {
  return messageSystem(payload, "messages");
}

function piMessages(payload) {
  if (!plain(payload) || !plain(payload.context) || !Array.isArray(payload.context.messages)) return;
  const system = [];
  for (const message of payload.context.messages) {
    if (!plain(message)) return;
    if (message.role !== "system") continue;
    if (message.sections !== undefined) return;
    if (typeof message.content === "string") system.push(message.content);
    else if (Array.isArray(message.content)) {
      for (const block of message.content) {
        if (!plain(block) || block.type !== "text" || typeof block.text !== "string" ||
            Object.keys(block).some((key) => !["type", "text", "textSignature"].includes(key)) ||
            (block.textSignature !== undefined && typeof block.textSignature !== "string")) return;
        system.push(block.text);
      }
    } else return;
  }
  return { system };
}

// Pi 1.3.0 request shapes are cited beside their conformance cases and in the bridge protocol.
// Only the OpenAI Completions reader understands tools; other readers deliberately return
// system-only material so the compaction marker cannot treat unknown tools as an empty set.
const READERS = Object.freeze({
  "openai-completions": openAiCompletions,
  "openai-responses": openAiResponses,
  "azure-openai-responses": openAiResponses,
  "openai-codex-responses": openAiCodexResponses,
  "anthropic-messages": anthropicMessages,
  "bedrock-converse-stream": bedrockConverse,
  "google-generative-ai": googleGenerativeAi,
  "google-vertex": googleVertex,
  "mistral-conversations": mistralConversations,
  "pi-messages": piMessages,
});

/**
 * The request's exact system strings and, only for OpenAI Completions, complete tool material.
 * Unknown APIs and unreadable known-API payloads stay unavailable. System-only material for
 * other APIs cannot satisfy the native marker's complete-tool requirement.
 */
export function requestMaterial(api, payload) {
  try {
    const reader = typeof api === "string" && Object.hasOwn(READERS, api) ? READERS[api] : undefined;
    const material = reader?.(payload);
    // A detached copy: Pi may reuse the body after the handler returns.
    return material && structuredClone(material);
  } catch {
    return undefined;
  }
}
