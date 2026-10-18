import { DEADLINE_MS, failure, within } from "./transport.mjs";

const integer = (value) => Number.isSafeInteger(value) && value >= 0;
const positive = (value) => integer(value) && value > 0;
const data = (response) => response?.data;

export function resolvedModel(value) {
  const providerID = value?.providerID;
  const modelID = value?.modelID ?? value?.id;
  if (typeof providerID !== "string" || !providerID || typeof modelID !== "string" || !modelID) return;
  const limit = value.limit;
  // OpenCode's resolved model includes user/auth caps. An explicit input limit
  // is the prompt budget; otherwise subtract the full allowed output from context
  // so output space cannot be mistaken for additional input capacity.
  const contextWindow = positive(limit?.input) ? limit.input :
    positive(limit?.context) && positive(limit?.output) ? limit.context - limit.output : undefined;
  return { model: { providerID, modelID }, contextWindow: positive(contextWindow) ? contextWindow : undefined };
}

export function providerUsage(tokens) {
  const values = [tokens?.input, tokens?.cache?.read, tokens?.cache?.write, tokens?.output];
  if (!values.every(integer) || values[0] + values[1] + values[2] <= 0) return;
  return { input: values[0], cacheRead: values[1], cacheWrite: values[2], output: values[3] };
}

function rules(value) {
  if (Array.isArray(value)) return value.every((rule) => typeof rule?.permission === "string" &&
    typeof rule.pattern === "string" && ["allow", "ask", "deny"].includes(rule.action)) ? value : undefined;
  if (!value || typeof value !== "object") return;
  const result = [];
  for (const [permission, action] of Object.entries(value)) {
    if (!["allow", "ask", "deny"].includes(action)) return;
    result.push({ permission, pattern: "*", action });
  }
  return result;
}

async function todoWitness(client, sessionId, input) {
  if (!client?.session?.get || !client?.app?.agents || !client?.session?.messages) return;
  const [session, agents, messages] = await Promise.all([
    client.session.get({ path: { id: sessionId } }).then(data),
    client.app.agents().then(data),
    client.session.messages({ path: { id: sessionId } }).then(data),
  ]);
  if (!session || session.parentID || !Array.isArray(agents) || !Array.isArray(messages)) return;
  const owner = messages.find((message) => message.info?.role === "assistant" &&
    message.parts?.some((part) => part.type === "tool" && part.tool === "todowrite" && part.callID === input.callID));
  if (!owner?.info?.id || owner.info.sessionID !== sessionId) return;
  const agent = agents.find((agent) => agent.name === (input.agent ?? owner.info.agent));
  const agentRules = rules(agent?.permission);
  const sessionRules = rules(session.permission ?? session.permissions ?? []);
  if (!agentRules || !sessionRules) return;
  let callable = true;
  for (const rule of [...agentRules, ...sessionRules]) {
    const pattern = new RegExp("^" + rule.permission.split("*").map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join(".*") + "$");
    if (pattern.test("todowrite")) callable = !(rule.action === "deny" && rule.pattern === "*");
  }
  const user = messages.find((message) => message.info?.role === "user");
  if (user?.info?.tools?.todowrite === false) callable = false;
  return { ownerMessageId: owner.info.id, callable };
}

/** Serialize host facts with model passes; Magic Context rejects concurrent calls for one session. */
export function createHostFacts(adapter, { client, now = Date.now, report = () => {} } = {}) {
  let tail = Promise.resolve();
  let receipt;
  let current;
  let pendingReply;
  let requestReply;
  // The material the marker evaluated for a published request, keyed by that receipt.
  let bound;
  const reported = new Set();
  const calls = new Map();
  function enqueue(operation, required = false) {
    const result = tail.then(operation);
    tail = result.catch(() => report({ code: "THALAMUS_MC_HOST_FACT_FAILED" }));
    return required ? result : tail;
  }
  function scope(sessionId) {
    if (!receipt?.lineage_id || !current?.model) return;
    return { sessionId, lineageId: receipt.lineage_id, model: { ...current.model }, observedAt: now() };
  }
  return {
    drain: () => tail,
    model(input) {
      const next = resolvedModel(input?.model);
      if (next) current = next;
    },
    published(value) {
      receipt = value;
      requestReply = pendingReply;
      pendingReply = undefined;
    },
    event(event) {
      const info = event?.type === "message.updated" && event.properties?.info;
      if (!info || info.role !== "assistant" || info.summary) return;
      if (!positive(info.time?.completed)) {
        if (!pendingReply || info.id > pendingReply) pendingReply = info.id;
        return;
      }
      // Claim the reply identity when selecting the request, not from the latest
      // session sample. Its token counts tell Magic Context how full the input was;
      // only with that request's exact material can they also inform a fit check.
      if (info.id !== requestReply || reported.has(info.id)) return;
      const selected = receipt;
      return enqueue(async () => {
        const base = scope(info.sessionID);
        if (!base || selected !== receipt || !positive(current.contextWindow) ||
            info.providerID !== base.model.providerID || info.modelID !== base.model.modelID ||
            typeof info.finish !== "string" || !info.finish || info.time.completed > base.observedAt) return;
        const usage = providerUsage(info.tokens);
        // MC reuses this reading only for the request whose material matches
        // (MC host-runner/bridge-adapter.ts:184-209); without material it stays
        // scheduling pressure.
        const material = bound?.receipt === selected ? bound.material : undefined;
        const fact = { ...base, kind: "provider_response", requestId: receipt.request_id,
          completedAt: info.time.completed, finishReason: info.finish,
          outcome: info.error ? (info.error.name === "MessageAbortedError" ? "aborted" : "failed") : "success",
          ...(info.error ? { error: info.error } : {}), ...(usage ? { usage } : {}), contextWindow: current.contextWindow,
          ...(material ? { material } : {}) };
        await adapter.recordHostFact(fact);
        // These events expose reply meters, not HTTP status or a clean stream end.
        // Keep tags pending: MC's ctx_reduce checks that references actually appeared
        // in the selected request before dropping them, without claiming completion.
        // See docs/harness-bridge-protocol.md#completion-audit.
        reported.add(info.id);
      });
    },
    system(input, output, { now: clock = () => performance.now(), deadline = clock() + DEADLINE_MS } = {}) {
      return within(enqueue(async () => {
        if (clock() >= deadline) throw failure("deadline");
        const next = resolvedModel(input?.model);
        if (next) current = next;
        const base = scope(input?.sessionID);
        if (!base || !Array.isArray(output?.system) || !output.system.every((text) => typeof text === "string")) throw failure("system_missing");
        let result;
        try {
          result = await within(Promise.resolve().then(() => adapter.recordHostFact({ ...base, kind: "system_prompt", system: [...output.system] })), deadline, clock);
        } catch (cause) {
          throw failure(cause?.code === "deadline" ? "deadline" : "threw");
        }
        if (clock() >= deadline) throw failure("deadline");
        if (result?.accepted !== true) throw failure("accepted_false");
        if (!Array.isArray(result.system) || !Array.from(result.system).every((text) => typeof text === "string")) throw failure("system_missing");
        output.system.splice(0, output.system.length, ...result.system);
      }, true), deadline, clock);
    },
    /**
     * Serializes a marker attempt after earlier facts. It binds `material` to
     * the currently published request so that request's provider_response fact
     * carries the same object, and passes that request's receipt on.
     */
    request(material, operation) {
      return enqueue(async () => {
        bound = { receipt, material };
        await operation(receipt);
      });
    },
    beforeTool(input, output) {
      if (input?.tool === "todowrite" && typeof input.callID === "string") calls.set(input.callID, structuredClone(output?.args));
    },
    afterTool(input) {
      if (input?.tool !== "todowrite") return;
      const args = calls.get(input.callID);
      calls.delete(input.callID);
      return enqueue(async () => {
        const base = scope(input.sessionID);
        const todos = args?.todos;
        if (!base || !Array.isArray(todos) || !todos.every((todo) => typeof todo?.content === "string" &&
            ["pending", "in_progress", "completed", "cancelled"].includes(todo.status) &&
            ["high", "medium", "low"].includes(todo.priority) && (todo.id === undefined || typeof todo.id === "string"))) return;
        const witness = await todoWitness(client, input.sessionID, input);
        if (!witness) return;
        await adapter.recordHostFact({ ...base, kind: "todowrite", tool: "todowrite", ...witness,
          todos: todos.map(({ id, content, status, priority }) => ({ ...(id === undefined ? {} : { id }), content, status, priority })) });
      });
    },
  };
}
