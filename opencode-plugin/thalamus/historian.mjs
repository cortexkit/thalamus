// OpenCode owns credentials and provider configuration. Only hidden child
// sessions receive historian prompts; the parent is never prompted by this lane.
const AGENT = "thalamus-historian";
const PREFIX = "thalamus-historian:";
const NO_TOOLS = { tools: { "*": false }, permission: { "*": "deny", task: "deny" } };
const data = (reply) => {
  if (reply?.error) {
    const error = new Error("OpenCode historian request was refused");
    error.definiteRefusal = true;
    throw error;
  }
  return reply?.data ?? reply;
};
const identityOf = (claim) => ({ run_id: claim.run_id, attempt: claim.attempt, token: claim.token });
const titleOf = (identity) => `${PREFIX}${identity.run_id}:${identity.attempt}`;
const sleep = (ms, signal) => new Promise((resolve, reject) => {
  if (signal?.aborted) return reject(new Error("historian aborted"));
  const done = () => { clearTimeout(timer); signal?.removeEventListener("abort", abort); };
  const abort = () => { done(); reject(new Error("historian aborted")); };
  const timer = setTimeout(() => { done(); resolve(); }, ms);
  signal?.addEventListener("abort", abort, { once: true });
});

export function historianConfig(config) {
  config.agent ??= {};
  config.agent[AGENT] = {
    mode: "subagent", hidden: true, maxSteps: 4,
    tools: { ...NO_TOOLS.tools }, permission: { ...NO_TOOLS.permission },
  };
}

// `onChild(id)` runs synchronously the moment this executor takes ownership of
// a child session: right after creating it (before it is opened or prompted)
// and for leftover children found during reconciliation. In a user-started
// OpenCode server it marks the child as Thalamus-owned so Magic Context's own
// plugin leaves it alone. A throw for a newly created child abandons the run
// before any prompt, and the child is retired.
export function createHistorianExecutor({ client, directory, children = new Set(), pause = sleep, onChild }) {
  const session = client?.session;
  const capable = ["create", "promptAsync", "status", "messages", "abort", "delete", "list"].every((method) => typeof session?.[method] === "function");
  const request = (id) => ({ path: { id }, query: { directory } });
  const known = new Map();
  async function call(method, params, signal, timeout = 10000) {
    if (timeout <= 0) throw new Error("historian request budget expired");
    const controller = new AbortController();
    const abort = () => controller.abort();
    if (signal?.aborted) controller.abort();
    signal?.addEventListener("abort", abort, { once: true });
    const timer = setTimeout(abort, Math.max(1, timeout));
    let rejectAbort;
    const aborted = new Promise((_, reject) => { rejectAbort = () => reject(new Error("historian request interrupted")); });
    controller.signal.addEventListener("abort", rejectAbort, { once: true });
    try {
      if (controller.signal.aborted) throw new Error("historian request interrupted");
      return data(await Promise.race([session[method]({ ...params, signal: controller.signal }), aborted]));
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
      controller.signal.removeEventListener("abort", rejectAbort);
    }
  }
  async function retire(id) {
    // Deletion is acknowledged only after interruption and removal both succeed.
    // A failed cleanup keeps the module's durable retirement fence in place.
    await call("abort", request(id));
    await call("delete", request(id));
    children.delete(id);
    known.delete(id);
  }
  async function reconcile(identity, childID, parentID) {
    const listed = await call("list", { query: { directory } });
    if (!Array.isArray(listed)) throw new Error("historian child list unavailable");
    const ids = new Set(listed.filter((s) => s.parentID === parentID && s.title === titleOf(identity)).map((s) => s.id));
    if (childID && listed.some((s) => s.id === childID && s.parentID === parentID)) ids.add(childID);
    for (const id of ids) {
      children.add(id);
      // Marking is best effort here: the leftover child is retired either way.
      try { onChild?.(id); } catch { /* retire regardless */ }
      await retire(id);
    }
  }
  async function run(claim, opened, signal, runDeadline) {
    const invocations = [];
    const deadline = Math.min(runDeadline ?? Infinity, Date.now() + claim.await_budget_ms);
    let id;
    let assistantCount = 0;
    let failure = { code: "no_models", message: "No supplied historian model was admissible" };
    try {
      for (const modelName of claim.model_chain.slice(0, 64)) {
        if (signal.aborted || Date.now() >= deadline) {
          failure = { code: signal.aborted ? "aborted" : "timed_out", message: "Historian run interrupted or timed out" };
          break;
        }
        const slash = modelName.indexOf("/");
        if (slash < 1 || slash === modelName.length - 1) continue;
        const model = { providerID: modelName.slice(0, slash), modelID: modelName.slice(slash + 1) };
        const invocation = { provider_id: model.providerID, model_id: model.modelID, started_at: Date.now(), ended_at: 0, status: "failed", input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, cache_write_tokens: 0, error: null };
        let completion;
        const attemptDeadline = Math.min(deadline, Date.now() + (claim.historian_timeout_ms ?? 600000));
        try {
          if (!id) {
            id = (await call("create", { body: { parentID: claim.session_id, title: titleOf(claim) }, query: { directory } }, signal, Math.min(10000, attemptDeadline - Date.now())))?.id;
            if (!id) throw new Error("historian child missing");
            children.add(id);
            known.set(id, claim.session_id);
            onChild?.(id);
            // The module must durably record the child before it can send a prompt.
            await opened(id);
          }
          if (signal.aborted) throw new Error("historian aborted");
          for (let retry = 0; ; retry++) {
            try {
              await call("promptAsync", { ...request(id), body: { agent: AGENT, system: claim.prompt.system, model, tools: { ...NO_TOOLS.tools }, parts: [{ type: "text", text: claim.prompt.user, synthetic: true }] } }, signal, attemptDeadline - Date.now());
              break;
            } catch (error) {
              // A lost response may already have started the prompt. Only an
              // explicit host refusal is safe to retry in the same child.
              if (!error.definiteRefusal || signal.aborted || retry >= 2 || Date.now() >= attemptDeadline) throw error;
              await pause(Math.min(1000 * (retry + 1), attemptDeadline - Date.now()), signal);
            }
          }
          let messages;
          while (!signal.aborted && Date.now() < attemptDeadline) {
            const status = await call("status", { query: { directory } }, signal, attemptDeadline - Date.now());
            messages = await call("messages", { ...request(id), query: { directory, limit: 50 } }, signal, attemptDeadline - Date.now());
            if (!Array.isArray(messages)) throw new Error("historian messages unavailable");
            const assistants = messages.filter((m) => m.info?.role === "assistant").slice(assistantCount);
            const latest = assistants.at(-1);
            if (latest && (latest.info?.time?.completed || latest.info?.finish || latest.info?.error) && (status?.[id]?.type ?? "idle") === "idle") break;
            await pause(100, signal);
          }
          if (signal.aborted || Date.now() >= attemptDeadline) throw new Error("historian interrupted or timed out");
          const assistants = messages.filter((m) => m.info?.role === "assistant").slice(assistantCount);
          assistantCount += assistants.length;
          for (const message of assistants) {
            const tokens = message.info?.tokens ?? message.tokens ?? message.usage ?? {};
            const number = (n) => Number.isFinite(n) && n > 0 ? Math.floor(n) : 0;
            invocation.input_tokens += number(tokens.input ?? tokens.inputTokens);
            invocation.output_tokens += number(tokens.output ?? tokens.outputTokens);
            invocation.cache_read_tokens += number(tokens.cache?.read ?? tokens.cacheRead ?? tokens.cache_read);
            invocation.cache_write_tokens += number(tokens.cache?.write ?? tokens.cacheWrite ?? tokens.cache_write);
          }
          const latest = assistants.at(-1);
          if (latest?.info?.error) throw new Error("historian assistant failed");
          const text = (latest?.parts ?? []).filter((p) => p.type === "text").map((p) => p.text ?? "").join("\n");
          if (!text.trim()) {
            const error = new Error("historian returned no text");
            error.empty = true;
            throw error;
          }
          completion = { text, length_capped: assistants.some((m) => ["length", "max_tokens"].includes(m.info?.finish)) };
          invocation.status = "completed";
        } catch (error) {
          invocation.error = String(error?.message ?? "historian failed").slice(0, 512);
          invocation.status = signal.aborted ? "aborted" : Date.now() >= attemptDeadline ? "timed_out" : error.empty ? "empty" : "failed";
          failure = { code: invocation.status === "empty" ? "chain_exhausted" : invocation.status === "failed" ? "run_failed" : invocation.status, message: invocation.error };
        } finally {
          invocation.ended_at = Date.now();
          invocations.push(invocation);
        }
        if (completion) return { output: completion, invocations };
        // Only empty output is known to permit fallback here. A timeout, abort,
        // overflow or terminal host refusal must not spend on another model.
        if (invocation.status !== "empty") break;
      }
      return { error: failure, invocations };
    } finally {
      if (id) await retire(id);
    }
  }
  return { capable, run, retire, reconcile, children, known };
}

export function createHistorianHost({ executor, send, pause = sleep }) {
  let stopped = false;
  let active;
  let pending;
  let task;
  let loop;
  async function tick() {
    const event = pending;
    const command = await send(event);
    // Provider work can finish while this check-in is in flight. Do not erase
    // a newer result that has not yet been sent to the module.
    if (pending === event) pending = undefined;
    if (!task && event?.kind === "result") active = undefined;
    if (command.kind === "run" && !active) {
      const claim = command.claim;
      const controller = new AbortController();
      active = { identity: identityOf(claim), controller, parent: claim.session_id };
      task = executor.run(claim, async (child_id) => {
        const reply = await send({ kind: "opened", identity: identityOf(claim), child_id });
        if (reply.kind === "retire") { controller.abort(); throw new Error("claim revoked"); }
      }, controller.signal, command.deadline_ms).then((report) => {
        pending = { kind: "result", identity: identityOf(claim), report, retired: true };
      }).catch(() => { controller.abort(); pending = { kind: "abort", identity: identityOf(claim) }; }).finally(() => { task = undefined; });
    } else if (command.kind === "retire") {
      active?.controller.abort();
      if (task) await task;
      await executor.reconcile(command.identity, command.child_id, active?.parent ?? command.session_id);
      pending = { kind: "retired", identity: command.identity };
      active = undefined;
    } else if (!task && !pending) { active = undefined; }
  }
  return {
    start() {
      loop ??= (async () => {
        while (!stopped) {
          try { await tick(); } catch {
            // Loss of the claimant channel must stop provider work, not leave an
            // unleased child running while another claimant can take over.
            active?.controller.abort();
          }
          if (!stopped) await pause(500);
        }
      })();
    },
    async stop() { stopped = true; active?.controller.abort(); if (task) await task; if (loop) await loop; },
  };
}
