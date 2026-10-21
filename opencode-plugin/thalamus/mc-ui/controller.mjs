import { randomUUID } from "node:crypto";
import { realpath } from "node:fs/promises";
import { parse, usage } from "./grammar.mjs";
import { sameTarget, uiError, validTarget } from "./transport.mjs";

export const COMMANDS = ["ctx-status", "ctx-recomp", "ctx-rescore", "ctx-wrapup", "ctx-flush", "ctx-dream", "ctx-embed"];
export const RPCS = ["sidebar-snapshot", "session-owner", "status-detail", "embed-detail", "compartment-count", "rescore", "recomp", "flush", "wrapup", "embed", "toast-duration", "get-announcement", "mark-announced", "debug.memoryUsage", "debug.heapSnapshot"];
const actionFor = (name) => ({ status: "show-status", recomp: "recomp", flush: "flush", embed: "embed" })[name] ?? "result-dialog";
const terminalStates = new Set(["completed", "failed", "cancelled", "drained", "superseded"]);
const serialError = (error) => ({ source: error.source ?? "relay", code: error.code ?? "ui_notice_unsupported", retryable: error.retryable ?? false, message: error.message,
  ...Object.fromEntries(["request_id", "command_id", "job_id"].filter((key) => error[key] !== undefined).map((key) => [key, error[key]])) });
async function sameDirectory(a, b) {
  if (a === b) return true;
  try { return await realpath(a) === await realpath(b); }
  catch { return false; }
}

export function renderRead(model, stale = false) {
  const read = model?.read;
  if (!read || read.schema_version !== "1" || !["available", "disabled", "paused", "unknown", "error"].includes(read.state)) {
    throw uiError("malformed_reply", "Invalid MC read envelope");
  }
  const provenance = read.provenance;
  if (!provenance || typeof read.generation !== "number" || typeof read.as_of_ms !== "number") throw uiError("malformed_reply", "Missing MC read provenance");
  const state = stale ? `STALE last-known (${read.state})` : read.state.toUpperCase();
  const value = read.state === "available" ? read.value : read.last_known;
  return `Magic Context ${model.model}: ${state}\n${read.reason ?? read.error?.message ?? ""}\n` +
    `authority=${provenance.authority}; source=${provenance.source}; generation=${read.generation}; as-of=${read.as_of_ms}\n` +
    `${value === undefined || value === null ? "unknown / —" : JSON.stringify(value, null, 2)}`;
}

export function createUiController({ transport, nativeClient, sessionDirectory, present, journal = async () => {}, now = Date.now, pause = (ms) => new Promise((r) => setTimeout(r, ms)), report = (error) => process.stderr.write(JSON.stringify({ code: "THALAMUS_UI_FAILED", error }) + "\n") }) {
  let binding;
  let capabilities;
  let stale = true;
  let stopped = false;
  let stream;
  let after = 0;
  const receipts = new Map();
  const completions = new Set();
  const presentingCompletions = new Map();
  const confirmations = new Map();
  const reads = new Map();
  const jobs = new Map();
  const tasks = new Set();
  let cachedSidebar;
  let lastFailure;
  let gapResynced = false;

  async function resolve(session, directory) {
    if (typeof session !== "string" || !session) throw uiError("not_admitted", "Native session required");
    const result = await nativeClient.session.get({ path: { id: session } });
    if (result?.error || !result?.data?.directory) throw uiError("session_gone", "Native session directory unresolved");
    const nativeDirectory = result.data.directory;
    if (directory !== undefined && !await sameDirectory(directory, nativeDirectory)) throw uiError("scope_stale", "Directory differs from native session");
    const next = await transport.binding(session);
    // The module serves every session from the host's private session folder, never from
    // the admitted project, whose root the binding names. A session served anywhere else
    // is not this host's.
    if (typeof sessionDirectory !== "string" || !await sameDirectory(sessionDirectory, nativeDirectory)) throw uiError("scope_stale", "Native directory differs from the host's session folder");
    if (!sameTarget(binding?.target, next.target)) {
      confirmations.clear();
      capabilities = undefined;
      reads.clear();
      cachedSidebar = undefined;
      stale = true;
      if (binding?.target.session !== session) { stream?.abort(); after = 0; receipts.clear(); completions.clear(); }
    }
    binding = next;
    return next;
  }
  async function request(bound, operation, params = {}, mutation = false, commandId = randomUUID()) {
    if (!sameTarget(binding?.target, bound.target)) throw uiError("scope_stale", "UI binding changed");
    if (mutation) await journal({ command_id: commandId, target: bound.target, operation, params });
    let response;
    try { response = await transport.request(bound, operation, params, mutation ? commandId : null); }
    catch (error) {
      if (!mutation || error.code !== "outcome_unknown") throw error;
      error.command_id = commandId;
      const lookup = await transport.request(bound, "mc.job_read", { command_id: commandId }, null);
      if (lookup.kind !== "job" || !lookup.value || lookup.value.command_id !== commandId) throw error;
      response = { kind: "admission", value: { result: "accepted", command_id: commandId, job_id: lookup.value.job_id } };
    }
    if (!sameTarget(binding?.target, bound.target)) throw uiError("scope_stale", "UI reply belongs to an old binding");
    if (response.kind === "admission" && response.value.result === "refusal") {
      throw Object.assign(new Error(response.value.error.message), response.value.error);
    }
    return response;
  }
  async function negotiate(bound) {
    if (!capabilities) {
      const result = await request(bound, "mc.ui_capabilities");
      if (result.kind !== "capabilities" || result.value.schema_version !== "1") throw uiError("malformed_reply", "Invalid UI capabilities");
      capabilities = result.value;
    }
    return capabilities;
  }
  async function supported(bound, surface) {
    const support = (await negotiate(bound)).ui_capabilities[surface];
    if (support?.support !== "supported") throw uiError("unsupported_ui_capability", `${surface}: ${support?.reason ?? "unsupported"}`);
  }
  async function show(action, title, text, extra = {}) {
    try {
      const outcome = await present({ action, title, text, target: binding?.target, ...extra });
      if (outcome !== "shown" && outcome !== "persisted") throw uiError("ui_notice_unsupported", "Native UI did not display or persist the result");
      return outcome;
    } catch (cause) {
      lastFailure = serialError(cause);
      throw uiError("ui_notice_unsupported", `Native UI failed: ${cause.message}`, { cause });
    }
  }
  async function read(bound, operation) {
    const key = `${JSON.stringify(bound.target)}:${operation}`;
    if (!reads.has(key)) reads.set(key, request(bound, operation).finally(() => reads.delete(key)));
    const result = await reads.get(key);
    if (result.kind !== "read") throw uiError("malformed_reply", "Expected MC read model");
    renderRead(result.value);
    if (operation === "mc.read_sidebar") cachedSidebar = result.value;
    return result.value;
  }
  async function readDisplay(bound, operation, action) {
    const value = await read(bound, operation);
    await show(action, "Magic Context", renderRead(value), { read: value, stale: false });
    return { kind: "read", value };
  }
  function track(task) {
    tasks.add(task);
    task.finally(() => tasks.delete(task)).catch((error) => { lastFailure = serialError(error); report(lastFailure); });
    return task;
  }
  async function reportFailure(error) {
    lastFailure = serialError(error);
    await show("result-dialog", "Magic Context error", `${lastFailure.source}/${lastFailure.code}: ${lastFailure.message}`, { level: "error", error: lastFailure });
  }
  async function finishJob(bound, job) {
    if (!sameTarget(binding?.target, bound.target)) return "suppressed";
    const key = `job:${job.job_id}:${job.state.state}`;
    if (completions.has(key)) return "suppressed";
    if (presentingCompletions.has(key)) { await presentingCompletions.get(key); return "suppressed"; }
    let text;
    if (job.state.state === "drained") text = `flush drained: ${job.state.count}`;
    else if (job.state.state === "superseded") text = "flush superseded; no drained count claimed";
    else text = `${job.operation}: ${job.state.state}\n${JSON.stringify(job.state)}`;
    const presenting = show("result-dialog", "Magic Context job", text, { job_id: job.job_id });
    presentingCompletions.set(key, presenting);
    try { const outcome = await presenting; completions.add(key); return outcome; }
    finally { presentingCompletions.delete(key); }
  }
  // Magic Context's adapter applies these refresh obligations on its next run.
  // Forward them without editing the host history. `mc.flush_handoff` is a placeholder
  // name until Magic Context names the real operation.
  async function handoffFlush(bound, value) {
    const result = await request(bound, "mc.flush_handoff", { job_id: value.job_id, obligations: value.obligations }, true);
    if (result.kind !== "admission" || result.value.result !== "completed") throw uiError("outcome_unknown", "Flush adapter hand-off not confirmed");
  }
  async function followFlush(bound, value) {
    await handoffFlush(bound, value);
    for (;;) {
      if (stopped || !sameTarget(binding?.target, bound.target)) return;
      const reply = await request(bound, "mc.job_read", { job_id: value.job_id });
      const job = reply.value;
      if (reply.kind !== "job" || !job || job.job_id !== value.job_id || job.session !== bound.target.session) throw uiError("malformed_reply", "Flush job unavailable");
      jobs.set(job.job_id, job);
      if (terminalStates.has(job.state.state)) { await finishJob(bound, job); return; }
      await pause(100);
    }
  }
  async function execute(session, name, rawArgs = "", directory, surface = `command/${name}`) {
    if (typeof rawArgs !== "string") throw uiError("invalid_arguments", usage("opencode", name));
    const parsed = parse("opencode", name, rawArgs);
    if (!parsed.ok) throw uiError("invalid_arguments", parsed.usage);
    const command = parsed.ok;
    const bound = await resolve(session, directory);
    if (command.plan?.mode === "upgrade_guidance") {
        await show("recomp", "Recomp upgrade", "Legacy upgrade is deprecated; no migration started");
        return { result: "no_op", reason: "Legacy upgrade guidance only" };
    }
    await supported(bound, surface);
    if (["dream", "recomp", "wrapup"].includes(command.command)) {
      throw uiError("unsupported_ui_capability", `${command.command}: MC runner/control plane unavailable (not started)`);
    }
    if (command.command === "status") {
      const sidebar = await read(bound, "mc.read_sidebar");
      const result = await readDisplay(bound, "mc.read_status", "show-status");
      return { ...result, sidebar, ...(command.diagnostics ? { host: { bridge: "thalamus", native_persisted_results: "unsupported; using dialog/text", lastFailure } } : {}) };
    }
    if (command.command === "embed" && command.action === "status") return readDisplay(bound, "mc.read_embed", "embed");
    let params = command.command === "rescore" ? command.control : command.command === "embed" ? { action: command.action } : {};
    if (command.command === "rescore" && params.action === "confirm") {
      const token = confirmations.get(params.snapshot_id);
      if (!token || !sameTarget(token.target, bound.target) || now() >= token.expires_at_ms) throw uiError("scope_stale", "Rescore confirmation expired or source changed; preview again");
      params = { ...params, confirmation: token };
      confirmations.delete(params.snapshot_id);
    }
    const reply = await request(bound, `mc.${command.command}`, params, true);
    if (reply.kind !== "admission") throw uiError("malformed_reply", "Expected command admission");
    const result = reply.value;
    if (command.command === "flush" && result.result === "completed") {
      const value = result.value;
      if (!Number.isSafeInteger(value?.pending?.count) || value.pending.count < 0 || !Array.isArray(value.pending.tag_ids) ||
          typeof value.job_id !== "string" || !Array.isArray(value.obligations)) throw uiError("malformed_reply", "Flush requires pending drops and an adapter job, not immediate success");
      jobs.set(value.job_id, { job_id: value.job_id, operation: "mc.flush", state: { state: "armed" } });
      await show("flush", "Magic Context flush", `flush queued: ${value.pending.count} pending`, { ...value });
      track(followFlush(bound, value).catch(reportFailure));
      return result;
    }
    const token = result.value?.confirmation;
    if (token) {
      if (!validTarget(token.target) || !sameTarget(token.target, bound.target) || token.expires_at_ms <= now() ||
          !Number.isSafeInteger(token.source_generation) || !Array.isArray(token.compartment_ids) || typeof token.protected_tail_id !== "string") throw uiError("malformed_reply", "Invalid MC source-bound confirmation");
      confirmations.set(result.value.snapshot_id, token);
    }
    const text = result.result === "accepted" ? `${command.command} ${command.action === "pause" ? "pause requested" : "accepted"}: job ${result.job_id} (not completed)` : JSON.stringify(result);
    await show(actionFor(command.command), "Magic Context", text, { result });
    return result;
  }

  async function rpc(name, params = {}) {
    if (name.startsWith("debug.") || name === "dream") throw uiError("unsupported_ui_capability", `${name}: unsupported in this bridge release`);
    if (!RPCS.includes(name)) throw uiError("invalid_arguments", "Unknown UI RPC");
    if (name === "toast-duration") return { duration: 5000 };
    const session = params.sessionId;
    if (name === "session-owner") {
      try { await resolve(session); return { owned: true, directory: binding.project_root, target: binding.target }; }
      catch { return { owned: false }; }
    }
    if (name === "get-announcement") return { release: capabilities?.release ?? null, seen: "unknown" };
    if (name === "mark-announced") throw uiError("unsupported_ui_capability", "Module-owned shared seen-version state unavailable; announcement not dismissed");
    let args = "";
    if (name === "rescore") {
      args = params.arguments ?? "";
      if (typeof args !== "string" || !parse("opencode", "ctx-rescore", args).ok) throw uiError("invalid_arguments", usage("opencode", "ctx-rescore"));
    }
    if (name === "wrapup") {
      const count = params.messagesToKeep ?? 20;
      if (!Number.isSafeInteger(count) || count <= 0) throw uiError("invalid_arguments", usage("opencode", "ctx-wrapup"));
      args = String(count);
    }
    if (name === "embed") {
      const action = params.action ?? "status";
      if (!["status", "start", "pause"].includes(action)) throw uiError("invalid_arguments", "embed action must be status, start or pause");
      args = action === "status" ? "" : action;
    }
    const bound = await resolve(session, params.directory);
    await supported(bound, `opencode.rpc/${name}`);
    if (name === "sidebar-snapshot") return { model: await read(bound, "mc.read_sidebar"), stale, controls: controls() };
    if (name === "compartment-count") {
      const model = await read(bound, "mc.read_compartment_count");
      return { model, ...(model.read.state === "available" ? { count: model.read.value.count } : { count: 0, error: model.read.reason ?? "Count unknown" }) };
    }
    if (name === "status-detail") {
      if (params.modelKey !== undefined && typeof params.modelKey !== "string") throw uiError("invalid_arguments", "modelKey must be a string query");
      return readDisplay(bound, "mc.read_status", "show-status");
    }
    if (name === "embed-detail") return readDisplay(bound, "mc.read_embed", "embed");
    // `execute` checks its directory against the native session's, which is the host's
    // session folder, not the project root the binding names.
    return execute(session, `ctx-${name}`, args, params.directory, `opencode.rpc/${name}`);
  }
  function controls() {
    return COMMANDS.map((name) => {
      const support = capabilities?.ui_capabilities[`command/${name}`];
      const gap = ["ctx-recomp", "ctx-dream", "ctx-wrapup"].includes(name);
      return { name, enabled: !gap && support?.support === "supported", reason: gap ? `${name.slice(4)}: MC runner/control plane unavailable` : support?.reason ?? (support ? "" : "Capabilities unknown") };
    });
  }
  async function consume(push) {
    if (push.kind === "heartbeat") { stale = false; return; }
    if (push.kind === "error") throw Object.assign(new Error(push.value.message), push.value);
    if (push.kind === "stale") { stale = true; return; }
    if (push.kind === "resync") {
      stale = true;
      gapResynced = true;
      confirmations.clear();
      for (const envelope of push.value.canonical) {
        if (envelope.schema_version !== "1") throw uiError("malformed_reply", "Invalid canonical resync");
        if (envelope.response.kind === "read") {
          renderRead(envelope.response.value);
          if (envelope.response.value.model === "sidebar") cachedSidebar = envelope.response.value;
        }
      }
      await show("show-status", "Magic Context resync", `${push.value.announcement}\nStream gap: canonical reads/jobs resynced; missing completions are unknown`, { read: cachedSidebar, stale: true });
      return;
    }
    if (push.kind === "suppressed") { after = Math.max(after, push.value.sequence); return; }
    if (push.kind !== "event") throw uiError("malformed_reply", "Unknown UI push kind");
    const event = push.value;
    if (event.schema_version !== "1" || !validTarget(event.target) || !Number.isSafeInteger(event.sequence) || event.sequence < 1 || typeof event.event_id !== "string") throw uiError("malformed_reply", "Invalid UI event");
    let outcome = receipts.get(event.event_id);
    if (!outcome) {
      const bound = await resolve(binding?.target.session);
      if (!sameTarget(event.target, bound.target) || event.kind === "withdrawn") {
        outcome = "suppressed";
      } else if (event.kind === "read_invalidated") {
        confirmations.clear();
        await read(bound, "mc.read_sidebar");
        outcome = "suppressed";
      } else {
        if (event.sequence > after + 1 && !gapResynced) {
          confirmations.clear();
          await read(bound, "mc.read_sidebar");
          await read(bound, "mc.read_status");
          for (const jobId of jobs.keys()) await request(bound, "mc.job_read", { job_id: jobId });
          await show("show-status", "Magic Context resync", "Stream gap: canonical reads/jobs resynced; missing completions are unknown");
        }
        gapResynced = false;
        let knownJob = event.job_id && jobs.get(event.job_id);
        if (event.kind === "terminal" && knownJob?.operation === "mc.flush") {
          const lookup = await request(bound, "mc.job_read", { job_id: event.job_id });
          if (lookup.kind !== "job" || lookup.value?.job_id !== event.job_id || lookup.value?.session !== bound.target.session) throw uiError("malformed_reply", "Flush terminal job unavailable");
          knownJob = lookup.value;
          jobs.set(event.job_id, knownJob);
          if (!terminalStates.has(knownJob.state.state)) throw uiError("outcome_unknown", "Flush terminal event arrived before job drained or superseded");
        }
        if (knownJob && terminalStates.has(knownJob.state.state)) outcome = await finishJob(bound, knownJob);
        else outcome = await show(event.rpcDisplay?.action ?? "result-dialog", event.title, event.text, {
          event_id: event.event_id, job_id: event.job_id, details: event.details, level: event.level,
        });
      }
      receipts.set(event.event_id, outcome);
    }
    await transport.ack(binding.target.session, { event_id: event.event_id, sequence: event.sequence, outcome });
    after = Math.max(after, event.sequence);
  }
  async function connect(session) {
    stream?.abort();
    await resolve(session);
    const abort = new AbortController();
    stream = abort;
    track((async () => {
      while (!abort.signal.aborted && !stopped) {
        try {
          for await (const push of transport.events(session, after, abort.signal)) {
            if (abort.signal.aborted) break;
            await consume(push);
          }
        } catch (error) {
          if (!abort.signal.aborted) {
            lastFailure = serialError(error);
            await reportFailure(error);
          }
        }
        stale = true;
        if (!abort.signal.aborted && cachedSidebar) await show("show-status", "Magic Context stale", renderRead(cachedSidebar, true), { read: cachedSidebar, stale: true });
        if (!abort.signal.aborted) await pause(1000);
      }
    })());
  }
  return {
    execute, rpc, consume, connect, resolve, controls, reportFailure,
    snapshot: () => ({ binding, stale, after, lastFailure, sidebar: cachedSidebar }),
    close() { stopped = true; stream?.abort(); confirmations.clear(); binding = undefined; },
    idle: () => Promise.all([...tasks]),
  };
}

export function commandHooks(controller) {
  return {
    async config(config) {
      config.command ??= {};
      for (const name of COMMANDS) config.command[name] = { template: "", description: `Magic Context: ${usage("opencode", name)}` };
    },
    async "command.execute.before"(input) {
      if (!COMMANDS.includes(input.command)) return;
      let result;
      try { result = await controller.execute(input.sessionID, input.command, input.arguments ?? ""); }
      catch (error) { await controller.reportFailure(error); throw error; }
      // OpenCode has no handled return value. Throw before it inserts a user
      // message or calls prompt(), so a UI command cannot start a model turn.
      throw uiError("command_handled", `Magic Context UI only: ${JSON.stringify(result)}`);
    },
  };
}
