import { randomUUID } from "node:crypto";
import { exchange, failure, PROTOCOL_VERSION } from "./transport.mjs";
import { toolCallRefusal } from "./shim/tool-gate.mjs";

const DISCOVERY_MS = 30_000;
// The runner's own tool for structured output (llm-runner 9.4). The catalog marks it
// `runner: true`; the plugin answers it itself, so its input never travels to a provider.
export const SUBMIT_RESULT_TOOL = "submit_result";
// What a counted submit_result call returns to the model. The module reads only the
// call's input, never this text.
export const SUBMITTED_TEXT = "Result submitted. The task is complete.";

// A native tool call's arguments go from the module through the daemon to the tool
// provider, and its result comes back the same way. The daemon delivers frames of at
// most 4,194,304 bytes, header included, so a call is sized to that rather than to the
// bridge's 1 MiB default. The request cap matches the module's
// (bridge.rs NATIVE_CALL_LIMIT, the frame less a 64 KiB envelope reserve); a reply may
// carry a full frame's result plus the bridge's own envelope.
const DELIVERED_FRAME_BYTES = 4_194_304;
const ENVELOPE_RESERVE_BYTES = 64 * 1024;
export const NATIVE_CALL_MAX_BYTES = DELIVERED_FRAME_BYTES - ENVELOPE_RESERVE_BYTES;
export const NATIVE_REPLY_MAX_BYTES = DELIVERED_FRAME_BYTES + ENVELOPE_RESERVE_BYTES;

// A refusal the model reads as the tool's error, naming the size and the limit.
function argumentsTooLarge(bytes) {
  const error = new Error(`tool call is ${bytes} bytes with its arguments; a native tool call carries at most ${NATIVE_CALL_MAX_BYTES} bytes`);
  error.code = "arguments_too_large";
  return error;
}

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

// `authorize(sessionID, callID)` admits the call before it reaches the module. It
// resolves true when the session is runner-managed and the plugin's own tool gate
// allowed the call without a request, and false when it awaited ordinary admission.
// `refused(sessionID, callID)` records a call the module refused for authorization.
// The OpenCode 2 lane passes only `admit`, which keeps its ordinary admission.
// `runnerTool(name)` is told about each tool the runner itself defines, so the shim can
// apply that tool's rules (a counted submit_result ends the step).
export async function nativeTools({ settings, env, admit, refused = () => {}, now = () => performance.now(),
  authorize = async (sessionID) => { await admit(sessionID); return false; }, runnerTool = () => {},
  callKey = (_sessionID, callID) => callID }) {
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
    if (tool.runner === true) {
      // The caller's schema is the input schema as it stands, so only its being an
      // object is checked here; admission compiled it.
      if (name !== SUBMIT_RESULT_TOOL || byName.has(name) || typeof tool.description !== "string" ||
          !tool.input_schema || typeof tool.input_schema !== "object" || Array.isArray(tool.input_schema)) throw failure("invalid_catalog");
      byName.set(name, tool);
      const properties = tool.input_schema.properties;
      definitions[name] = {
        description: tool.description,
        args: properties && typeof properties === "object" && !Array.isArray(properties) ? properties : {},
        // The shim's tool gate has already counted this call, or refused it as a later
        // call of the same step, before this runs. The module reads the submitted value
        // from the host's own tool part once the step finishes.
        async execute(_args, context) {
          identifier(context?.sessionID);
          return SUBMITTED_TEXT;
        },
      };
      runnerTool(name);
      continue;
    }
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
        const local = await authorize(sessionID, callID);
        const key = identifier(callKey(sessionID, callID));
        const budget = deadlineMs(tool, args, catalog.fallback_ms);
        const cancel = () => {
          void exchange(settings, "/bridge/v2/native-tools/cancel", {
            ...envelope(), session_id: sessionID, call_id: key,
          }, now() + 1_000, now).catch(() => {});
        };
        if (context.abort?.aborted) throw failure("cancelled");
        // Refused here, before the module sees the call, so nothing runs and nothing
        // needs cancelling.
        const request = { ...envelope(), session_id: sessionID, tool: name, call_id: key, tool_call_id: callID, args };
        let bytes;
        try {
          bytes = Buffer.byteLength(JSON.stringify(request), "utf8");
        } catch {
          throw failure("invalid_payload");
        }
        if (bytes > NATIVE_CALL_MAX_BYTES) throw argumentsTooLarge(bytes);
        context.abort?.addEventListener("abort", cancel, { once: true });
        let failed;
        try {
          const response = await exchange(settings, "/bridge/v2/native-tools/execute", request,
            // The module enforces the first-reply budget. After a held reply it
            // owns a deadline-free wait, which a bridge timer must not cut short.
            catalog.held_calls === true ? null : now() + budget + catalog.relay_margin_ms, now,
            { maxBytes: NATIVE_REPLY_MAX_BYTES, bridgeErrors: local });
          const outcome = response.result;
          if (outcome?.outcome === "completed") return renderResult(outcome.result);
          if (outcome?.outcome === "provider_unavailable") failed = `provider_unavailable: ${moduleID}`;
          else if (["provider_error", "deadline_exceeded", "cancelled", "outcome_unknown", "session_scope_missing"].includes(outcome?.outcome)) {
            failed = JSON.stringify(outcome);
          } else throw failure("invalid_reply");
        } catch (error) {
          // The module refused to run the call because the session may not run tools:
          // nothing ran, so there is nothing to cancel, and the model reads the same
          // refusal the plugin's own gate gives.
          const refusal = local ? toolCallRefusal(error) : null;
          if (refusal) {
            refused(sessionID, callID);
            throw refusal;
          }
          cancel();
          throw error;
        } finally {
          context.abort?.removeEventListener("abort", cancel);
        }
        // The call ended without a result, so it is a failed call: OpenCode records the
        // part as an error with this text, and the model reads the same text as an error
        // result. Thrown after the call settled, so nothing is cancelled.
        throw new Error(failed);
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
    // A reply's images go in the host's attachment slot rather than being degraded to
    // text. Its `structuredContent` is not kept: the model never reads it, nothing
    // serves it from the stored message, and some tools put whole file diffs in it.
    if (attachments.length) {
      // OpenCode stores output text separately from files. Keep interleaved order
      // without copying image bytes, so history readers can render the same sequence.
      let image = 0;
      const order = result.content.flatMap((part) => part.type === "text" ? [{ text: part.text }]
        : part.type === "image" && typeof part.data === "string" && typeof part.mimeType === "string" ? [{ attachment: image++ }] : []);
      const firstImage = order.findIndex((part) => part.attachment !== undefined);
      const interleaved = firstImage >= 0 && order.slice(firstImage + 1).some((part) => part.text !== undefined);
      return interleaved ? { output, attachments, metadata: { media_order: order } } : { output, attachments };
    }
    return output;
  }
  return JSON.stringify(result);
}
