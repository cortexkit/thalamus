// The parts of Pi's extension interface this extension uses, from the published
// `@earendil-works/pi-coding-agent` declarations at the version package.json pins as a dev
// dependency (1.7.0 today). Only types are imported, so nothing here exists at run time: Pi
// supplies the real objects.
import type { ContextEvent, ExtensionAPI, ExtensionContext, SessionEntry, TurnEndEvent } from "@earendil-works/pi-coding-agent";

export type {
  AgentBeforeSettleEvent,
  BeforeAgentStartEvent,
  BeforeProviderRequestEvent,
  ContextEvent,
  ContextWithSystemEvent,
  ExtensionAPI,
  ExtensionCommandContext,
  ExtensionContext,
  InputEvent,
  InputEventResult,
  SessionEntry,
  ToolCallEvent,
  ToolCallEventResult,
  ToolDefinition,
  ToolInfo,
  TurnEndEvent,
} from "@earendil-works/pi-coding-agent";

// The session manager an extension context reads from (`ReadonlySessionManager`, which
// the package doesn't export by name).
export type SessionManager = ExtensionContext["sessionManager"];
// Pi's effective settings, as `getSettings` answers them.
export type PiSettings = ReturnType<ExtensionAPI["getSettings"]>;
// One message of the agent's transcript, as the `context` hook hands it over.
export type AgentMessage = ContextEvent["messages"][number];
// The model a context names (pi-ai's `Model`).
export type PiModel = NonNullable<ExtensionContext["model"]>;

// Pi's messages by role, and the content blocks they hold (pi-ai's `TextContent`,
// `ImageContent`, `ThinkingContent` and `ToolCall`).
export type MessageOf<Role extends AgentMessage["role"]> = Extract<AgentMessage, { role: Role }>;
export type AssistantMessage = MessageOf<"assistant">;
export type ToolResultMessage = MessageOf<"toolResult">;
export type ContentBlock = AssistantMessage["content"][number] | ToolResultMessage["content"][number];
export type TextBlock = Extract<ContentBlock, { type: "text" }>;
export type ToolCallBlock = Extract<ContentBlock, { type: "toolCall" }>;
// One of Pi's session entries by type (`SessionEntry` in Pi's session manager).
export type EntryOf<Type extends SessionEntry["type"]> = Extract<SessionEntry, { type: Type }>;
// An entry an extension adds at a turn boundary (`SessionBoundaryDraft`), and what a
// boundary handler answers (`BoundaryResult`).
export type BoundaryDraft = TurnEndEvent["entries"][number];
export type BoundaryResult = { entries?: BoundaryDraft[]; continue?: boolean };

// `ExtensionAPI.on` for a hook named by a variable. Pi declares one overload per hook
// name, which a name held in a variable can't pick, so a loop over several hooks that
// take the same handler registers them through this signature.
export type AnyHook = (event: string, handler: (event: unknown, ctx: ExtensionContext) => unknown) => () => void;
