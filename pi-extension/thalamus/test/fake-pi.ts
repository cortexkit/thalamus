// Pi's entries are append-only; /tree changes the active leaf without changing
// the array. Keep the lookup and traversal counters separate from fixture setup.
export class FakeSessionManager {
  constructor(entries = [], sessionID = "pi-session") {
    this.entries = [...entries];
    this.byId = new Map(entries.map((entry) => [entry.id, entry]));
    this.leafId = entries.at(-1)?.id ?? null;
    this.sessionID = sessionID;
    this.resetCounters();
  }
  resetCounters() { this.calls = { getEntry: 0, getEntries: 0, getBranch: 0 }; }
  getSessionId() { return this.sessionID; }
  getLeafId() { return this.leafId; }
  getLeafEntry() { return this.leafId === null ? undefined : this.getEntry(this.leafId); }
  getEntry(id) { this.calls.getEntry++; return this.byId.get(id); }
  getEntries() { this.calls.getEntries++; return [...this.entries]; }
  getBranch(fromId = this.leafId) {
    this.calls.getBranch++;
    const branch = [];
    for (let entry = this.getEntry(fromId); entry; entry = this.getEntry(entry.parentId)) branch.push(entry);
    return branch.reverse();
  }
  append(entry) {
    if (this.byId.has(entry.id)) throw new Error("duplicate_entry");
    this.entries.push(entry);
    this.byId.set(entry.id, entry);
    this.leafId = entry.id;
    return entry;
  }
  branch(id) {
    if (id !== null && !this.byId.has(id)) throw new Error("unknown_entry");
    this.leafId = id;
  }
}

export function message(id, parentId = null, role = "user", content = id) {
  return { type: "message", id, parentId, timestamp: "2026-10-30T00:00:00.000Z",
    message: { role, content } };
}

export function fakePi() {
  const handlers = new Map();
  return {
    on(name, handler) {
      const list = handlers.get(name) ?? [];
      list.push(handler);
      handlers.set(name, list);
    },
    async emit(name, event, ctx) {
      const results = [];
      for (const handler of handlers.get(name) ?? []) results.push(await handler(event, ctx));
      return results;
    },
  };
}

export function responseStream(response) {
  const message = { role: "assistant", content: [{ type: "text", text: "done" }],
    api: "anthropic-messages", provider: "anthropic", model: "fake", timestamp: 0,
    usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    stopReason: "stop", ...response };
  return { async *[Symbol.asyncIterator]() { yield { type: "done", message }; },
    result: async () => message };
}

// Use Pi's pinned agent loop and FIFO queues, with only the provider and journal
// replaced. Persistence follows message_end handlers, just like AgentSession.
export async function agentPi({ manager = new FakeSessionManager(), responses, tools = [], steeringMode = "all" }) {
  const { Agent } = await import("@earendil-works/pi-agent-core");
  const pi = fakePi();
  const sends = [];
  const errors = [];
  const requests = [];
  let active = false;
  let serial = 0;
  let run;
  const ctx = { sessionManager: manager, isIdle: () => !active, abort: async () => agent.abort() };
  const agent = new Agent({ steeringMode, initialState: { tools },
    transformContext: async (messages) => {
      requests.push([...messages]);
      const results = await pi.emit("context", { type: "context", messages }, ctx);
      return results.findLast((result) => result?.messages)?.messages ?? messages;
    },
    streamFn: async () => responseStream(await responses()) });
  agent.subscribe(async (event) => {
    await pi.emit(event.type, event, ctx);
    if (event.type === "message_end") {
      // Pi keeps the finished message object itself in its entry.
      manager.append({ ...message(`entry-${++serial}`, manager.getLeafId()), message: event.message });
    }
  });
  function start(text) {
    active = true;
    run = agent.prompt(text).catch((error) => errors.push(error)).then(async () => {
      active = false;
      await pi.emit("agent_settled", { type: "agent_settled" }, ctx);
    });
  }
  pi.sendUserMessage = (text, options) => {
    sends.push({ text, options });
    if (!active) { start(text); return; }
    const queued = { role: "user", content: [{ type: "text", text }], timestamp: 0 };
    if (options?.deliverAs === "steer") agent.steer(queued);
    else if (options?.deliverAs === "followUp") agent.followUp(queued);
    else throw new Error("busy_without_delivery_mode");
  };
  return { pi, ctx, manager, sends, errors, requests, agent, start,
    async idle() {
      let previous;
      do { previous = run; await previous; } while (run !== previous);
    } };
}

// Exercise AgentSession's real input handling, extension dispatch, journal and
// settlement. Only resources, credentials and the provider are in-memory fakes.
export async function sessionPi({ responses, input }) {
  const { Agent } = await import("@earendil-works/pi-agent-core");
  const { AgentSession, SessionManager, SettingsManager, createExtensionRuntime } =
    await import("@earendil-works/pi-coding-agent");
  const handlers = new Map();
  const runtime = createExtensionRuntime();
  const manager = SessionManager.inMemory(process.cwd());
  const errors = [];
  const sends = [];
  const requests = [];
  const ref = {};
  const model = { id: "fake", name: "fake", api: "anthropic-messages", provider: "anthropic",
    baseUrl: "https://provider.invalid", reasoning: false, input: ["text"],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow: 128000, maxTokens: 4096 };
  const pi = {
    on(name, handler) {
      const list = handlers.get(name) ?? [];
      list.push(handler);
      handlers.set(name, list);
    },
    sendUserMessage(text, options) { sends.push({ text, options }); runtime.sendUserMessage(text, options); },
  };
  pi.on("input", input);
  const extension = { path: "<delivery-test>", resolvedPath: "<delivery-test>", handlers,
    tools: new Map(), commands: new Map(), flags: new Map(), shortcuts: new Map(), messageRenderers: new Map() };
  const agent = new Agent({ initialState: { model },
    transformContext: async (messages) => ref.current.emitContext(messages),
    streamFn: async (_model, context) => {
      requests.push(context.messages);
      return responseStream(await responses());
    } });
  const session = new AgentSession({ agent, sessionManager: manager, cwd: process.cwd(),
    settingsManager: SettingsManager.inMemory({ compaction: { enabled: false }, retry: { enabled: false }, cacheWarming: "off" }),
    extensionRunnerRef: ref, baseToolsOverride: {},
    modelRuntime: { hasConfiguredAuth: () => true, getModel: () => model, getPhysicalModel: () => model },
    resourceLoader: {
      getExtensions: () => ({ extensions: [extension], errors: [], runtime }),
      getSystemPrompt: () => "test", getAppendSystemPrompt: () => [],
      getSkills: () => ({ skills: [] }), getAgentsFiles: () => ({ agentsFiles: [] }), getPrompts: () => ({ prompts: [] }),
    } });
  let run;
  return { pi, manager, session, agent, sends, errors, requests,
    async initialize() { await session.bindExtensions({ onError: (error) => errors.push(error) }); },
    start(text) { run = session.prompt(text, { expandPromptTemplates: false }).catch((error) => errors.push(error)); },
    async idle() { await run; await session.waitForIdle(); },
  };
}
