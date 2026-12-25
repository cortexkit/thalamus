// The parts of OpenCode 2.2.3's plugin interface this plugin uses, from the published
// `@opencode/plugin` package at the server's version (a dev dependency pinned in
// package.json). Only types are imported, so nothing here exists at run time: the
// server supplies the real objects.
import type { Plugin } from "@opencode/plugin";
import type { PermissionEvaluation } from "@opencode/plugin/promise/permission";
import type {
  SessionCompaction,
  SessionContext,
  SessionPrompt,
} from "@opencode/plugin/promise/session";
import type { ToolContext, ToolEditor } from "@opencode/plugin/promise/tool";

export type { PermissionEvaluation, SessionCompaction, SessionContext, SessionPrompt, ToolContext, ToolEditor };

export type Context = Plugin.Context;
// A plugin's default export: its id and its setup.
export type PluginDefinition = Plugin.Plugin;

// The parts of a plugin's context the plugin calls: its hooks, the session's stored rows,
// and the tool registry.
export type HostContext = {
  readonly session: Pick<Context["session"], "hook" | "context">;
  readonly tool: Pick<Context["tool"], "hook" | "transform" | "reload">;
  readonly permission: Pick<Context["permission"], "hook">;
};

// One message of a model request, as OpenCode builds it and as the `context` hook hands
// it over (`Message` in @opencode/ai).
export type RequestMessage = SessionContext["messages"][number];
export type ContentPart = RequestMessage["content"][number];
export type TextPart = Extract<ContentPart, { type: "text" }>;
export type MediaPart = Extract<ContentPart, { type: "media" }>;
export type ToolCallPart = Extract<ContentPart, { type: "tool-call" }>;
export type ToolResultPart = Extract<ContentPart, { type: "tool-result" }>;
export type ToolResultValue = ToolResultPart["result"];
// OpenCode's `Media.Asset`, which a media part carries.

// A session's stored message, as `session.context` answers it and as OpenCode's HTTP API
// serves it (`SessionMessage.Info`).
export type StoredRow = Awaited<ReturnType<Context["session"]["context"]>>[number];
export type StoredRowOf<Type extends StoredRow["type"]> = Extract<StoredRow, { type: Type }>;
export type UserRow = StoredRowOf<"user">;
export type AssistantRow = StoredRowOf<"assistant">;
export type AssistantItem = AssistantRow["content"][number];
export type FileAttachment = NonNullable<UserRow["files"]>[number];

// The model a request goes to (`Model.Ref`).
export type ModelRef = SessionContext["model"];

// The `execute.before` tool hook's event: the tool a model call names and its session.
export type ToolCallEvent = {
  readonly sessionID: string;
  tool: string;
};

export type ToolAfterEvent = Pick<ToolCallEvent, "sessionID" | "tool"> & (
  | { readonly status: "completed" }
  | { readonly status: "error"; readonly error: { readonly message: string } }
);
