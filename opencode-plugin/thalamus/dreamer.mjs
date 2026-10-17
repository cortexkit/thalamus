// Runs Magic Context dream attempts in hidden OpenCode child sessions. The
// harness module holds MC's attempt credential; this plugin only creates,
// prompts, confines and deletes the child, and forwards its progress.
//
// Confinement has two layers. The child's agent, permissions and prompt tools
// expose only the MC task tools the attempt's descriptor names (never
// OpenCode's own file, shell, web, task or MCP tools, nor AFT's native tools),
// and the tool hook refuses any other call from the child. MC tools are
// registered here, hidden from every other agent, and routed to the module,
// which attaches the credential from its own record.
import { randomUUID } from "node:crypto";
import { failure } from "./transport.mjs";

export const AGENT = "thalamus-dreamer";
export const PREFIX = "thalamus-dreamer:";
// The only MC task tools this plugin can route. File or search tools would
// need a file-open fence this plugin does not provide, so the module declares
// no filesystem fence and MC refuses such descriptors before any prompt.
export const MC_TOOLS = Object.freeze(["ctx_memory"]);
const REFUSED = "THALAMUS_DREAMER_TOOL_REFUSED";

const allowedOf = (names) => (Array.isArray(names) ? names : []).filter((name) => MC_TOOLS.includes(name));

/** OpenCode's tool map for one attempt: everything off, then each allowed MC tool on. */
export function childTools(names) {
  const tools = { "*": false };
  for (const name of allowedOf(names)) tools[name] = true;
  return tools;
}

function childPermission(names) {
  const permission = { "*": "deny" };
  for (const name of allowedOf(names)) permission[name] = "allow";
  return permission;
}

export function dreamerConfig(config) {
  config.agent ??= {};
  config.agent[AGENT] = {
    mode: "subagent", hidden: true,
    tools: childTools(MC_TOOLS), permission: childPermission(MC_TOOLS),
  };
  // OpenCode applies the last matching permission rule, so each MC tool is
  // moved to the end as a deny: no other agent sees or can call it.
  const permission = typeof config.permission === "string" ? { "*": config.permission } : { ...(config.permission ?? {}) };
  for (const name of MC_TOOLS) {
    delete permission[name];
    permission[name] = "deny";
  }
  config.permission = permission;
}

const data = (reply) => {
  if (reply?.error) throw new Error("OpenCode dreamer request was refused");
  return reply?.data ?? reply;
};
const sleep = (ms, signal) => new Promise((resolve, reject) => {
  if (signal?.aborted) return reject(new Error("dreamer aborted"));
  const done = () => { clearTimeout(timer); signal?.removeEventListener("abort", abort); };
  const abort = () => { done(); reject(new Error("dreamer aborted")); };
  const timer = setTimeout(() => { done(); resolve(); }, ms);
  signal?.addEventListener("abort", abort, { once: true });
});
const meter = (n) => (Number.isFinite(n) && n > 0 ? Math.floor(n) : 0);
function usageOf(message) {
  const tokens = message.info?.tokens ?? {};
  return {
    input: meter(tokens.input), output: meter(tokens.output),
    cache_read: meter(tokens.cache?.read), cache_write: meter(tokens.cache?.write),
  };
}
const textOf = (message) => (message?.parts ?? []).filter((p) => p.type === "text").map((p) => p.text ?? "").join("\n");
const settled = (message) => message?.info?.role === "assistant" && Boolean(message.info?.time?.completed || message.info?.finish || message.info?.error);

export function createDreamerLane({ enabled = false, client, directory, pause = sleep, now = () => Date.now() } = {}) {
  const session = client?.session;
  const capable = enabled && ["create", "promptAsync", "status", "messages", "abort", "delete", "list"].every((method) => typeof session?.[method] === "function");
  // Hidden child ID -> attempt. An entry exists from creation until deletion.
  const children = new Map();

  async function request(method, params, signal, timeout = 10_000) {
    if (timeout <= 0) throw new Error("dreamer request budget expired");
    const controller = new AbortController();
    const abort = () => controller.abort();
    if (signal?.aborted) controller.abort();
    signal?.addEventListener("abort", abort, { once: true });
    const timer = setTimeout(abort, Math.max(1, timeout));
    let rejectAbort;
    const aborted = new Promise((_, reject) => { rejectAbort = () => reject(new Error("dreamer request interrupted")); });
    controller.signal.addEventListener("abort", rejectAbort, { once: true });
    try {
      if (controller.signal.aborted) throw new Error("dreamer request interrupted");
      return data(await Promise.race([session[method]({ ...params, signal: controller.signal }), aborted]));
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
      controller.signal.removeEventListener("abort", rejectAbort);
    }
  }

  function stop(attempt) {
    if (attempt.stopped) return;
    attempt.stopped = true;
    attempt.controller.abort();
    void request("abort", { path: { id: attempt.id }, query: { directory: attempt.directory } }).catch(() => {});
  }

  // Forwards one child event to the module. Anything but an acknowledgement
  // stops the attempt: MC's budget, step and credential decisions are final.
  async function report(attempt, event) {
    const reply = await attempt.send("/bridge/v2/dreamer/event", { entry_id: attempt.entryId, host_child_id: attempt.id, report: event });
    const result = reply?.result;
    if (result?.ok !== true || result.budget_action === "stop") {
      stop(attempt);
      throw failure("THALAMUS_DREAMER_STOPPED");
    }
    if (result.budget_action === "finalize") attempt.finalized = true;
    return result;
  }

  // Reports each newly settled assistant message once: its text, then its usage.
  async function flush(attempt, messages, final) {
    const fresh = (Array.isArray(messages) ? messages : []).filter((m) => settled(m) && !attempt.reported.has(m.info?.id));
    for (const [index, message] of fresh.entries()) {
      const id = message.info?.id;
      if (typeof id !== "string" || !id) continue;
      attempt.reported.add(id);
      const text = textOf(message);
      if (text) await report(attempt, { kind: "message", message_id: id, role: "assistant", text });
      const usage = usageOf(message);
      await report(attempt, { kind: "usage", message_id: id, usage, completed: final && index === fresh.length - 1 });
      attempt.charged += usage.input + usage.cache_read + usage.cache_write;
      if (attempt.tokenBudget !== null && attempt.charged > attempt.tokenBudget) {
        stop(attempt);
        throw failure("THALAMUS_DREAMER_TOKEN_CAP");
      }
    }
  }

  function live(attempt) {
    return attempt.started && !attempt.stopped && now() < attempt.deadline;
  }

  // Runs before every model step of a dreamer child, from the history
  // transform hook. Refusing here aborts the step before it is paid for.
  async function step(messages) {
    const attempt = children.get(messages?.[0]?.info?.sessionID);
    if (!attempt) throw failure(REFUSED);
    try {
      if (!live(attempt)) throw failure("THALAMUS_DREAMER_STOPPED");
      await flush(attempt, messages, false);
      if (attempt.steps >= attempt.maxSteps) throw failure("THALAMUS_DREAMER_STEP_CAP");
      await report(attempt, { kind: "step" });
      attempt.steps++;
    } catch (error) {
      stop(attempt);
      throw error;
    }
  }

  function admitted(attempt, tool) {
    return Boolean(attempt) && live(attempt) && attempt.allowed.includes(tool) && !(attempt.finalized && tool === "ctx_memory");
  }

  // Second barrier: a dreamer child may call only its admitted MC tools.
  function fence(input) {
    const attempt = children.get(input?.sessionID);
    if (!admitted(attempt, input?.tool)) throw failure(REFUSED);
  }

  function mcTool(name) {
    return {
      description: "Magic Context project memory: write, update, archive, merge or get durable project facts.",
      args: {
        action: { type: "string", description: "write | update | archive | merge | get" },
        content: { type: "string", description: "The memory text: one standalone fact." },
        category: { type: "string", description: "Kind of fact." },
        ids: { type: "array", items: { type: "number" }, description: "Memory ids." },
        reason: { type: "string", description: "Why it is being archived." },
        superseded_by: { type: "number", description: "Replacement memory id." },
      },
      async execute(args, context) {
        const attempt = children.get(context?.sessionID);
        // Only a running dreamer child may use this tool; for any other
        // session it does not exist as far as Magic Context is concerned.
        if (!admitted(attempt, name)) throw failure(REFUSED);
        const callID = context?.callID;
        if (typeof callID !== "string" || !callID) throw failure(REFUSED);
        const reply = await attempt.send("/bridge/v2/dreamer/tool", {
          entry_id: attempt.entryId, host_child_id: attempt.id, call_id: callID, tool: name,
          arguments: args && typeof args === "object" && !Array.isArray(args) ? args : {},
        });
        const result = reply?.result;
        if (result?.ok !== true) {
          if (!["tool_not_admitted", "call_conflict", "invalid_arguments"].includes(result?.refusal)) stop(attempt);
          return `${name} refused: ${typeof result?.refusal === "string" ? result.refusal : "unavailable"}`;
        }
        return typeof result.output === "string" ? result.output : JSON.stringify(result.output);
      },
    };
  }

  async function retire(id, dir = directory) {
    // Acknowledged only after interruption and removal both succeed; a failure
    // leaves the module's durable retirement fence in place.
    await request("abort", { path: { id }, query: { directory: dir } });
    await request("delete", { path: { id }, query: { directory: dir } });
    children.delete(id);
  }

  async function reconcile(command, parent, dir = directory) {
    const listed = await request("list", { query: { directory: dir } });
    if (!Array.isArray(listed)) throw new Error("dreamer child list unavailable");
    const ids = new Set(listed.filter((s) => s.parentID === parent && s.title === `${PREFIX}${command.entry_id}`).map((s) => s.id));
    if (command.host_child_id && listed.some((s) => s.id === command.host_child_id && s.parentID === parent)) ids.add(command.host_child_id);
    for (const [id, attempt] of children) if (attempt.entryId === command.entry_id) ids.add(id);
    for (const id of ids) await retire(id, dir);
  }

  // `send` posts to the module on behalf of the child's admitted parent session.
  async function open(command, send) {
    const dir = command.directory ?? directory;
    const created = await request("create", { body: { parentID: command.parent_session_id, title: command.title }, query: { directory: dir } });
    const id = created?.id;
    if (typeof id !== "string" || !id) throw new Error("dreamer child missing");
    children.set(id, {
      id, entryId: command.entry_id, parent: command.parent_session_id, directory: dir, send,
      started: false, stopped: false, finalized: false, allowed: [], steps: 0, maxSteps: 0,
      tokenBudget: null, charged: 0, deadline: 0, reported: new Set(), controller: new AbortController(),
    });
    return id;
  }

  // Sends the attempt's prompt once, waits for the child to settle, then
  // reports its remaining usage and terminal text. The caller deletes the child.
  async function run(id, spec) {
    const attempt = children.get(id);
    if (!attempt || attempt.started) throw new Error("dreamer attempt unavailable");
    const modelName = spec.model?.model;
    const slash = typeof modelName === "string" ? modelName.indexOf("/") : -1;
    if (slash < 1 || slash === modelName.length - 1) throw new Error("dreamer model invalid");
    Object.assign(attempt, {
      started: true, allowed: allowedOf(spec.allowed_tools),
      maxSteps: Number.isSafeInteger(spec.max_steps) && spec.max_steps > 0 ? spec.max_steps : 0,
      tokenBudget: Number.isSafeInteger(spec.token_budget) ? spec.token_budget : null,
      deadline: Number.isSafeInteger(spec.deadline_ms) ? spec.deadline_ms : 0,
    });
    const signal = attempt.controller.signal;
    const timer = setTimeout(() => stop(attempt), Math.max(0, attempt.deadline - now()));
    try {
      if (!live(attempt)) throw new Error("dreamer attempt expired");
      const model = { providerID: modelName.slice(0, slash), modelID: modelName.slice(slash + 1) };
      const qualifier = spec.model.qualifier;
      // A lost reply may already have started the prompt, so it is never resent.
      await request("promptAsync", {
        path: { id }, query: { directory: attempt.directory },
        body: {
          agent: AGENT, system: spec.system, model, ...(typeof qualifier === "string" && qualifier ? { variant: qualifier } : {}),
          tools: childTools(attempt.allowed), parts: [{ type: "text", text: spec.prompt, synthetic: true }],
        },
      }, signal, attempt.deadline - now());
      let messages;
      while (live(attempt)) {
        const status = await request("status", { query: { directory: attempt.directory } }, signal, attempt.deadline - now());
        messages = await request("messages", { path: { id }, query: { directory: attempt.directory, limit: 200 } }, signal, attempt.deadline - now());
        if (!Array.isArray(messages)) throw new Error("dreamer messages unavailable");
        const latest = messages.filter((m) => m.info?.role === "assistant").at(-1);
        if (settled(latest) && (status?.[id]?.type ?? "idle") === "idle") break;
        await pause(100, signal);
      }
      if (!live(attempt)) throw new Error("dreamer interrupted or timed out");
      await flush(attempt, messages, true);
      const assistants = messages.filter((m) => m.info?.role === "assistant");
      const latest = assistants.at(-1);
      if (latest?.info?.error) throw new Error("dreamer assistant failed");
      await report(attempt, {
        kind: "complete", text: textOf(latest),
        length_capped: assistants.some((m) => ["length", "max_tokens"].includes(m.info?.finish)),
      });
    } finally {
      clearTimeout(timer);
      attempt.stopped = true;
    }
  }

  function host(send) {
    const instance = randomUUID();
    const call = (path, body) => send(path, { host_instance: instance, ...body });
    let stopped = false;
    let pending;
    let active;
    let loop;
    async function retireEntry(command, parent) {
      const current = active;
      if (current) {
        const attempt = children.get(current.id);
        if (attempt) stop(attempt);
        if (current.task) await current.task;
      }
      await reconcile(command, parent, current?.directory);
      // The module tracks one attempt per session; any other local child is stale.
      if (current?.id && children.has(current.id)) await retire(current.id, current.directory);
      active = undefined;
      pending = { kind: "retired", entry_id: command.entry_id };
    }
    async function tick() {
      if (active?.done && !pending) {
        await retire(active.id, active.directory);
        pending = { kind: "retired", entry_id: active.entryId };
        active = undefined;
      }
      const event = pending;
      const command = (await call("/bridge/v2/dreamer/check-in", { event: event ?? null })).command;
      if (pending === event) pending = undefined;
      const ours = active !== undefined && active.entryId === command?.entry_id;
      if (command.kind === "open" && !active) {
        active = { entryId: command.entry_id, parent: command.parent_session_id, directory: command.directory ?? directory };
        active.id = await open(command, call);
        pending = { kind: "opened", entry_id: command.entry_id, host_child_id: active.id };
      } else if (command.kind === "start" && ours && active.id === command.host_child_id && !active.task) {
        const current = active;
        current.task = run(current.id, command.attempt).catch(() => {}).finally(() => { current.done = true; });
      } else if (command.kind === "retire") {
        await retireEntry(command, command.session_id);
      } else if (["hold", "running", "start"].includes(command.kind) && (!ours || (command.kind === "running" && !active.task))) {
        // The module believes an attempt is live that this process is not
        // running (for example after a lost start reply). Delete its child.
        await retireEntry(command, active?.parent ?? command.parent_session_id);
      }
    }
    return {
      start() {
        loop ??= (async () => {
          while (!stopped) {
            try { await tick(); } catch {
              // Losing the module stops paid work rather than leaving a child
              // running that the module may already be retiring.
              const attempt = active?.id && children.get(active.id);
              if (attempt?.started) stop(attempt);
            }
            if (!stopped) await pause(500);
          }
        })();
      },
      async stop() {
        stopped = true;
        const attempt = active?.id && children.get(active.id);
        if (attempt) stop(attempt);
        if (active?.task) await active.task;
        if (loop) await loop;
      },
    };
  }

  const owns = (sessionID, event) => children.has(sessionID) || Boolean(event?.properties?.info?.title?.startsWith(PREFIX));
  return {
    capable,
    children,
    tools: capable ? Object.fromEntries(MC_TOOLS.map((name) => [name, mcTool(name)])) : null,
    config(config) { if (capable) dreamerConfig(config); },
    owns,
    ownsMessages: (messages) => Boolean(messages?.length) && messages.every((m) => children.has(m.info?.sessionID)),
    step,
    fence,
    open,
    run,
    retire,
    reconcile,
    host,
  };
}
