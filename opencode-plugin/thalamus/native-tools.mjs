import { randomUUID } from "node:crypto";
import { exchange, failure, PROTOCOL_VERSION } from "./transport.mjs";

const DISCOVERY_MS = 30_000;

function deadlineMs(tool, args, fallback) {
  if (!tool.reply) return fallback;
  const reply = tool.reply;
  const hold = reply.hold_argument;
  if (!hold) return reply.max_ms;
  const value = args[hold.name];
  const ms = Number.isSafeInteger(value) && value >= 1 ? value : hold.default_ms;
  return Math.min(ms + hold.grace_ms, reply.max_ms);
}

function identifier(value) {
  if (typeof value !== "string" || !value.trim() || value.length > 512) throw failure("invalid_identity");
  return value;
}

export async function nativeTools({ settings, env, admit, now = () => performance.now() }) {
  if (env.THALAMUS_NATIVE_TOOLS !== "true") return null;
  if (!settings) throw failure("invalid_launch_settings");
  const envelope = () => ({ protocol_version: PROTOCOL_VERSION, request_id: randomUUID() });
  const reply = await exchange(settings, "/bridge/v2/native-tools/catalog", envelope(), now() + DISCOVERY_MS, now);
  const catalog = reply.catalog;
  if (!Array.isArray(catalog?.tools) || !catalog.tools.length ||
      !Number.isSafeInteger(catalog.fallback_ms) || catalog.fallback_ms <= 0 ||
      !Number.isSafeInteger(catalog.relay_margin_ms) || catalog.relay_margin_ms < 0) throw failure("invalid_catalog");
  // Snapshot once: a provider deployment or outage must not change this host's
  // definitions between model steps. The module is the catalog authority.
  const tools = JSON.parse(JSON.stringify(catalog.tools));
  const definitions = Object.create(null);
  const byName = new Map();
  for (const tool of tools) {
    const name = identifier(tool.name);
    const moduleID = identifier(tool.module_id);
    if (byName.has(name) || typeof tool.description !== "string" || tool.input_schema?.type !== "object" ||
        !tool.input_schema.properties || typeof tool.input_schema.properties !== "object" ||
        (tool.reply && (!Number.isSafeInteger(tool.reply.max_ms) || tool.reply.max_ms < 1))) throw failure("invalid_catalog");
    byName.set(name, tool);
    definitions[name] = {
      description: tool.description,
      // The pinned v1 registry accepts JSON Schema properties as legacy args.
      // tool.definition below retains the owner's root keywords too.
      args: tool.input_schema.properties,
      async execute(args, context) {
        const sessionID = identifier(context?.sessionID);
        const callID = identifier(context?.callID);
        await admit(sessionID);
        const budget = deadlineMs(tool, args, catalog.fallback_ms);
        const cancel = () => {
          void exchange(settings, "/bridge/v2/native-tools/cancel", {
            ...envelope(), session_id: sessionID, call_id: callID,
          }, now() + 1_000, now).catch(() => {});
        };
        if (context.abort?.aborted) throw failure("cancelled");
        context.abort?.addEventListener("abort", cancel, { once: true });
        try {
          const response = await exchange(settings, "/bridge/v2/native-tools/execute", {
            ...envelope(), session_id: sessionID, tool: name, call_id: callID, args,
          }, now() + budget + catalog.relay_margin_ms, now);
          const outcome = response.result;
           if (outcome?.outcome === "provider_unavailable") return `provider_unavailable: ${moduleID}`;
          if (outcome?.outcome !== "completed") {
            if (!["provider_error", "deadline_exceeded", "cancelled", "outcome_unknown", "session_scope_missing"].includes(outcome?.outcome)) throw failure("invalid_reply");
            return JSON.stringify(outcome);
          }
          return renderResult(outcome.result);
        } catch (error) {
          cancel();
          throw error;
        } finally {
          context.abort?.removeEventListener("abort", cancel);
        }
      },
    };
  }
  return {
    tool: definitions,
    "tool.definition"(input, output) {
      const tool = byName.get(input?.toolID);
      if (!tool) return;
      output.description = tool.description;
      output.jsonSchema = JSON.parse(JSON.stringify(tool.input_schema));
    },
  };
}

function renderResult(result) {
  if (typeof result === "string") return result;
  if (typeof result?.output === "string") return result;
  if (Array.isArray(result?.content)) {
    const output = result.content.filter((part) => part.type === "text").map((part) => part.text).join("\n");
    const attachments = result.content.filter((part) => part.type === "image" && typeof part.data === "string" && typeof part.mimeType === "string")
      .map((part) => ({ type: "file", mime: part.mimeType, url: `data:${part.mimeType};base64,${part.data}` }));
    // First-party AFT replies can include images and structured sidecars. Keep
    // them in the host's result slots instead of degrading the reply to text.
    if (attachments.length || result.structuredContent !== undefined) {
      return { output, attachments, metadata: { aft: result.structuredContent } };
    }
    return output;
  }
  return JSON.stringify(result);
}
