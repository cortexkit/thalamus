import type { AgentTool, QueueMode, StreamFn } from "@earendil-works/pi-agent-core";
import type { AgentSessionConfig } from "@earendil-works/pi-coding-agent";
import type {
  AgentMessage,
  AssistantMessage,
  EntryOf,
  ExtensionAPI,
  ExtensionContext,
  InputEvent,
  InputEventResult,
  PiModel,
  SessionEntry,
} from "../host.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// Pi's entries are append-only; /tree changes the active leaf without changing
// the array. Keep the lookup and traversal counters separate from fixture setup.
// An entry as a test writes it: one of Pi's entry types, with only the fields the code
// under test reads.
export type TestEntry = { type: string; id: string; parentId: string | null; [field: string]: unknown };

// The fields are `declare`d so that, with types stripped, the class defines no fields
// of its own: the constructor creates them, as it always has.
export class FakeSessionManager {
  declare entries: SessionEntry[];
  declare byId: Map<string, SessionEntry>;
  declare leafId: string | null;
  declare sessionID: string;
  declare calls: { getEntry: number; getEntries: number; getBranch: number };
  // Set by a test whose code under test reads Pi's session file.
  declare getSessionFile?: () => string;
  constructor(entries: readonly (SessionEntry | TestEntry)[] = [], sessionID = "pi-session") {
    this.entries = [...entries] as SessionEntry[];
    this.byId = new Map(entries.map((entry) => [entry.id, entry as SessionEntry]));
    this.leafId = entries.at(-1)?.id ?? null;
    this.sessionID = sessionID;
    this.resetCounters();
  }
  resetCounters() { this.calls = { getEntry: 0, getEntries: 0, getBranch: 0 }; }
  getSessionId() { return this.sessionID; }
  getLeafId() { return this.leafId; }
  getLeafEntry() { return this.leafId === null ? undefined : this.getEntry(this.leafId); }
  getEntry(id: string | null) { this.calls.getEntry++; return this.byId.get(id as string); }
  getEntries() { this.calls.getEntries++; return [...this.entries]; }
  getBranch(fromId = this.leafId) {
    this.calls.getBranch++;
    const branch: SessionEntry[] = [];
    for (let entry = this.getEntry(fromId); entry; entry = this.getEntry(entry.parentId)) branch.push(entry);
    return branch.reverse();
  }
  append<Entry extends SessionEntry | TestEntry>(entry: Entry) {
    if (this.byId.has(entry.id)) throw new Error("duplicate_entry");
    this.entries.push(entry as SessionEntry);
    this.byId.set(entry.id, entry as SessionEntry);
    this.leafId = entry.id;
    return entry;
  }
  branch(id: string | null) {
    if (id !== null && !this.byId.has(id)) throw new Error("unknown_entry");
    this.leafId = id;
  }
}

// A message entry of `role` holding `content`, with only the fields the code reads.
export function message(id: string, parentId: string | null = null, role: AgentMessage["role"] = "user", content: unknown = id) {
  return fake<EntryOf<"message">>({ type: "message", id, parentId, timestamp: "2026-10-30T00:00:00.000Z",
    message: { role, content } });
}

// A hook handler the extension registered.
type Handler = (event: Observed, ctx: Observed) => unknown;
// The extension API the code registers with (only `on` is real), and `emit`, which runs a
// hook's handlers in order and answers what each returned.
// `commands` holds the commands it registered, by name.
export type FakePi = ExtensionAPI & {
  emit(name: string, event: unknown, ctx: unknown): Promise<Observed[]>;
  commands: Map<string, { handler: (args: string, ctx: unknown) => Promise<void> }>;
};

export function fakePi(): FakePi {
  const handlers = new Map<string, Handler[]>();
  const commands: FakePi["commands"] = new Map();
  return fake<FakePi>({
    commands,
    registerCommand(name: string, command: { handler: (args: string, ctx: unknown) => Promise<void> }) {
      commands.set(name, command);
    },
    on(name: string, handler: Handler) {
      const list = handlers.get(name) ?? [];
      list.push(handler);
      handlers.set(name, list);
    },
    async emit(name: string, event: unknown, ctx: unknown) {
      const results: unknown[] = [];
      for (const handler of handlers.get(name) ?? []) results.push(await handler(event, ctx));
      return results;
    },
  });
}

// What a fake provider answers: fields of the assistant message that replace the defaults.
export type Response = Partial<AssistantMessage>;
type Stream = Awaited<ReturnType<StreamFn>>;

export function responseStream(response: Response): Stream {
  const message: AssistantMessage = { role: "assistant", content: [{ type: "text", text: "done" }],
    api: "anthropic-messages", provider: "anthropic", model: "fake", timestamp: 0,
    usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    stopReason: "stop", ...response };
  // Only the members Pi's agent loop reads of its provider stream.
  return fake<Stream>({ async *[Symbol.asyncIterator]() { yield { type: "done", message }; },
    result: async () => message });
}

// A send the extension asked Pi for, as `sendUserMessage` received it.
type Send = { text: string; options: { deliverAs?: string } | undefined };

// Use Pi's pinned agent loop and FIFO queues, with only the provider and journal
// replaced. Persistence follows message_end handlers, just like AgentSession.
export async function agentPi({ manager = new FakeSessionManager(), responses, tools = [], steeringMode = "all" }: {
  manager?: FakeSessionManager;
  // Called for each request the agent streams, with the request's abort signal: a real
  // provider sends nothing for a request whose signal is already aborted.
  responses: (request: { signal?: AbortSignal }) => Response | Promise<Response>;
  tools?: AgentTool[];
  steeringMode?: QueueMode;
}) {
  const { Agent } = await import("@earendil-works/pi-agent-core");
  const pi = fakePi();
  const sends: Send[] = [];
  const errors: unknown[] = [];
  const requests: AgentMessage[][] = [];
  let active = false;
  let serial = 0;
  let run: Promise<void> | undefined;
  const ctx = fake<ExtensionContext>({ sessionManager: manager, isIdle: () => !active, abort: async () => agent.abort() });
  const agent = new Agent({ steeringMode, initialState: { tools },
    transformContext: async (messages) => {
      requests.push([...messages]);
      const results = await pi.emit("context", { type: "context", messages }, ctx);
      return results.findLast((result) => result?.messages)?.messages ?? messages;
    },
    streamFn: async (_model, _context, options) => responseStream(await responses({ signal: options?.signal })) });
  agent.subscribe(async (event) => {
    await pi.emit(event.type, event, ctx);
    if (event.type === "message_end") {
      const stored = event.message as AgentMessage & { customType?: string; content?: unknown; display?: boolean; details?: unknown };
      // Pi keeps the finished message object itself in its entry; an extension's message
      // is stored as Pi's `custom_message` entry instead, which keeps its content but no
      // message.
      if (stored.role === "custom") {
        manager.append({ type: "custom_message", id: `entry-${++serial}`, parentId: manager.getLeafId(),
          customType: stored.customType, content: stored.content, display: stored.display, details: stored.details });
      } else manager.append({ ...message(`entry-${++serial}`, manager.getLeafId()), message: event.message });
    }
  });
  function start(input: string | AgentMessage) {
    active = true;
    run = (typeof input === "string" ? agent.prompt(input) : agent.prompt(input)).catch((error) => errors.push(error)).then(async () => {
      active = false;
      await pi.emit("agent_settled", { type: "agent_settled" }, ctx);
    });
  }
  pi.sendUserMessage = ((text: string, options: Send["options"]) => {
    sends.push({ text, options });
    if (!active) { start(text); return; }
    const queued: AgentMessage = { role: "user", content: [{ type: "text", text }], timestamp: 0 };
    if (options?.deliverAs === "steer") agent.steer(queued);
    else if (options?.deliverAs === "followUp") agent.followUp(queued);
    else throw new Error("busy_without_delivery_mode");
  }) as ExtensionAPI["sendUserMessage"];
  // An extension's own message, as Pi's `sendMessage` takes it: it starts a run when Pi is
  // idle and asked to, and joins the running one as a steer.
  pi.sendMessage = ((sent: { customType: string; content: unknown; display?: boolean; details?: unknown },
    options: { deliverAs?: string; triggerTurn?: boolean } | undefined) => {
    const custom = { role: "custom", customType: sent.customType, content: sent.content ?? [], display: sent.display,
      details: sent.details, timestamp: 0 } as unknown as AgentMessage;
    if (!active && options?.triggerTurn) { start(custom); return; }
    if (active) agent.steer(custom);
    else throw new Error("custom_message_without_turn");
  }) as ExtensionAPI["sendMessage"];
  return { pi, ctx, manager, sends, errors, requests, agent, start,
    async idle() {
      let previous: Promise<void> | undefined;
      do { previous = run; await previous; } while (run !== previous);
    } };
}

// Exercise AgentSession's real input handling, extension dispatch, journal and
// settlement. Only resources, credentials and the provider are in-memory fakes.
export async function sessionPi({ responses, input }: {
  responses: () => Response | Promise<Response>;
  input: (event: InputEvent, ctx: ExtensionContext) => InputEventResult | void | Promise<InputEventResult | void>;
}) {
  const { Agent } = await import("@earendil-works/pi-agent-core");
  const { AgentSession, SessionManager, SettingsManager, createExtensionRuntime } =
    await import("@earendil-works/pi-coding-agent");
  const handlers = new Map<string, Handler[]>();
  const runtime = createExtensionRuntime();
  const manager = SessionManager.inMemory(process.cwd());
  const errors: unknown[] = [];
  const sends: Send[] = [];
  const requests: unknown[] = [];
  const ref: NonNullable<AgentSessionConfig["extensionRunnerRef"]> = {};
  const model: PiModel = { id: "fake", name: "fake", api: "anthropic-messages", provider: "anthropic",
    baseUrl: "https://provider.invalid", reasoning: false, input: ["text"],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow: 128000, maxTokens: 4096 };
  const pi = fake<FakePi>({
    on(name: string, handler: Handler) {
      const list = handlers.get(name) ?? [];
      list.push(handler);
      handlers.set(name, list);
    },
    sendUserMessage(text: string, options: Send["options"]) {
      sends.push({ text, options });
      runtime.sendUserMessage(text, options as Parameters<typeof runtime.sendUserMessage>[1]);
    },
  });
  pi.on("input", input);
  // A loaded extension as Pi's resource loader reports it, with only the fields the
  // session reads.
  const extension = { path: "<delivery-test>", resolvedPath: "<delivery-test>", handlers,
    tools: new Map(), commands: new Map(), flags: new Map(), shortcuts: new Map(), messageRenderers: new Map() };
  const agent = new Agent({ initialState: { model },
    transformContext: async (messages) => ref.current!.emitContext(messages),
    streamFn: async (_model, context) => {
      requests.push(context.messages);
      return responseStream(await responses());
    } });
  const session = new AgentSession({ agent, sessionManager: manager, cwd: process.cwd(),
    settingsManager: SettingsManager.inMemory({ compaction: { enabled: false }, retry: { enabled: false }, cacheWarming: "off" }),
    extensionRunnerRef: ref, baseToolsOverride: {},
    modelRuntime: fake<AgentSessionConfig["modelRuntime"]>({ hasConfiguredAuth: () => true, getModel: () => model, getPhysicalModel: () => model }),
    resourceLoader: fake<AgentSessionConfig["resourceLoader"]>({
      getExtensions: () => ({ extensions: [extension], errors: [], runtime }),
      getSystemPrompt: () => "test", getAppendSystemPrompt: () => [],
      getSkills: () => ({ skills: [] }), getAgentsFiles: () => ({ agentsFiles: [] }), getPrompts: () => ({ prompts: [] }),
    }) });
  let run: Promise<unknown> | undefined;
  return { pi, manager, session, agent, sends, errors, requests,
    async initialize() { await session.bindExtensions({ onError: (error) => errors.push(error) }); },
    start(text: string) { run = session.prompt(text, { expandPromptTemplates: false }).catch((error) => errors.push(error)); },
    async idle() { await run; await session.waitForIdle(); },
  };
}
