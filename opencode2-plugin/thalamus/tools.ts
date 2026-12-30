// How a CortexKit tool is offered to OpenCode and how its results are handed over, the same
// in a managed chat (index.ts) and in a person's own (own/tools.ts).
import type { ToolContext, ToolEditor } from "./host.ts";
import type { PlanTool, ToolOutcome } from "./wire.ts";

// Only the module sees provider progress. Let it enforce silence and the
// two-minute fallback; the plugin guards the longest possible wait (tool-provider §4.4).
const UNDECLARED_CALL_MS = 24 * 60 * 60_000;
export const REPLY_MARGIN_MS = 30_000;
// One tool request's wait. The module answers each `execute` or `wait` within its own
// slice (under a minute), `pending` while the call still runs, so no request outlives
// the runtime's own fetch limit (Bun gives up after 360 s) however long a call is held.
export const TOOL_REQUEST_MS = 120_000;
// Use the module's warning for a lost call outcome (LOST in
// crates/thalamus-harness-module/src/head_tools/durable.rs).
export const TOOL_OUTCOME_UNKNOWN = "this call may have run; check its effects before repeating it";

// How long a call may take before the plugin gives up on it.
export function deadline(tool: PlanTool, args: unknown) {
  const reply = tool.reply;
  if (!reply || !Number.isSafeInteger(reply.max_ms)) return UNDECLARED_CALL_MS + REPLY_MARGIN_MS;
  const max = reply.max_ms!;
  const hold = reply.hold_argument;
  if (!hold) return max + REPLY_MARGIN_MS;
  const value = (args as Record<string, unknown> | undefined)?.[hold.name];
  const ms = Number.isSafeInteger(value) && (value as number) >= 1 ? value as number : hold.default_ms;
  return Math.min(ms + hold.grace_ms, max) + REPLY_MARGIN_MS;
}

// A tool result as OpenCode 2 takes it from a plugin tool, and one item of its content.
type HostToolResult = Awaited<ReturnType<ToolContextExecute>>;
type ToolContextExecute = Parameters<ToolEditor["add"]>[0]["execute"];
type HostToolContent = Exclude<NonNullable<HostToolResult["content"]>, string>[number];

// A provider's result in OpenCode 2's tool-result shape (`{content}`): text and files in
// order. OpenCode 2's `output` field means structured output, so text goes in `content`.
// `result` is whatever the provider answered (`native_tools::Outcome::Completed`), so
// each shape is checked before it is used.
// Keep the selection in sync with the runner's `tool_result::Content::of` byte count.
export function toolResult(result: unknown): HostToolResult {
  const given = result as { output?: unknown; content?: unknown } | null | undefined;
  if (typeof result === "string") return { content: result };
  if (typeof given?.output === "string") return { content: given.output };
  if (Array.isArray(given?.content)) {
    const content = (given.content as unknown[]).flatMap((item): HostToolContent[] => {
      const part = item as { type?: unknown; text?: unknown; data?: unknown; mimeType?: unknown } | null | undefined;
      if (part?.type === "text" && typeof part.text === "string") return [{ type: "text" as const, text: part.text }];
      if (part?.type === "image" && typeof part.data === "string" && typeof part.mimeType === "string") {
        return [{ type: "file" as const, uri: `data:${part.mimeType};base64,${part.data}`, mime: part.mimeType }];
      }
      return [];
    });
    // OpenCode stores the word `undefined` for an empty list, and the model reads that.
    // For an empty text it sends its own words, "(no tool output)", to every provider.
    return { content: content.length > 0 ? content : [{ type: "text", text: "" }] };
  }
  return { content: JSON.stringify(result) };
}

export function completedToolResult(result: unknown): HostToolResult {
  const given = result as { isError?: unknown; error?: unknown } | null | undefined;
  const answer = toolResult(result);
  if (given?.isError !== true && !(given?.error != null && typeof given.error === "object" && !Array.isArray(given.error))) return answer;
  // OpenCode's plugin API marks a tool as failed on rejection. Its failed tool
  // state has an error message, not the content and file fields of a success.
  const content = answer.content;
  throw new Error(typeof content === "string" ? content : content?.flatMap((part) => part.type === "text" ? [part.text] : []).join("\n"));
}

// What a settled call answers the model with, or the error that OpenCode records for it.
// `stopped` says that the person stopped it, who then knows why it was cancelled.
export function outcomeResult(outcome: ToolOutcome | undefined, stopped: boolean): HostToolResult {
  if (outcome?.outcome === "completed") return completedToolResult(outcome.result);
  if (outcome?.outcome === "cancelled" && !stopped) {
    throw Object.assign(new Error("The call was cancelled before it finished, so it may have run partly or fully. Check its effects before repeating it."), outcome);
  }
  if (outcome?.outcome === "outcome_unknown" && outcome.code === "provider_route_closed") {
    throw Object.assign(new Error("The connection to the tool provider closed during the call. Its outcome is unknown; check its effects before repeating it."), outcome);
  }
  if (outcome?.outcome === "provider_error" && outcome.code === "call_not_run") {
    throw Object.assign(new Error(outcome.message), outcome);
  }
  const code = JSON.stringify(outcome ?? { outcome: "invalid_reply" });
  throw Object.assign(new Error(code), { code });
}

export function inputSchema(tool: PlanTool) {
  const schema = tool.input_schema ?? { type: "object", properties: {} };
  // Only catalog tools have a schema digest; leave caller-authored submit_result alone.
  return typeof tool.schema_digest === "string" && schema.type === "object" && !Object.hasOwn(schema, "properties")
    ? { ...schema, properties: {} }
    : schema;
}
