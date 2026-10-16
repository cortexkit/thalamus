import { randomUUID } from "node:crypto";
import { realpath } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { parse } from "./grammar.mjs";
import { moduleUiTransport, refusal } from "./transport.mjs";
import { footerText, formatRead, nativePresentation } from "./presentation.mjs";

export const COMMANDS = ["ctx-status", "ctx-recomp", "ctx-rescore", "ctx-wrapup",
  "ctx-flush", "ctx-dream", "ctx-embed", "todos"];
const key = (value) => JSON.stringify(value);
const sameTarget = (a, b) => a && b && ["session", "scope_epoch", "project_generation", "lineage_generation"]
  .every((field) => a[field] === b[field]);

// Ask Magic Context's adapter to arm its next-run refresh obligations through the module relay.
// The adapter owns those refreshes; this bridge never edits Pi's pending provider request.
export async function applyFlushObligationsToAdapter(request, { job_id, obligations }) {
  return request("mc.flush_handoff", { job_id, obligations }, randomUUID());
}

export function createMcUi({ settings, enabled = false, mode = "headless", resolveBinding,
  transport = moduleUiTransport(settings), now = Date.now, persistEntries = false, output,
  handoffFlushObligations = applyFlushObligationsToAdapter } = {}) {
  let pi, view, ctx, binding, cwd, session, capabilities, streamController, streamTask;
  let generation = 0, acknowledged = 0, stale = true, stopped = false;
  let reads = new Map(), confirmed = new Map(), receipts = new Map(), jobs = new Map();
  let serial = Promise.resolve();

  function invalidate() {
    generation++;
    binding = capabilities = undefined;
    confirmed.clear();
    reads.clear();
    for (const job of jobs.values()) job.reject(refusal("scope_stale", "The project or session changed. This view is no longer following the job."));
    jobs.clear();
    streamController?.abort();
    stale = true;
    view?.footer(ctx, "mc: unknown · binding unresolved");
  }
  function observeContext(current) {
    const currentSession = current.sessionManager.getSessionId();
    if (cwd !== current.cwd || session !== currentSession) {
      invalidate();
      cwd = current.cwd;
      session = currentSession;
      acknowledged = 0;
      receipts.clear();
    }
    ctx = current;
  }
  async function bind(current) {
    observeContext(current);
    if (!enabled) throw refusal("unsupported_ui_capability", "Magic Context commands are turned off.");
    const version = generation;
    let root;
    try { root = await realpath(current.cwd); }
    catch { throw refusal("scope_missing", "The current directory could not be found."); }
    // Revalidate every read/action, including after /cd. No startup-directory fallback exists.
    const next = resolveBinding ? await resolveBinding({ session, cwd: root }) : await transport.binding(session);
    if (version !== generation || current.cwd !== cwd) throw refusal("scope_stale");
    // The module reports the root as it was admitted, which can be another spelling of
    // the same directory (macOS writes /var/... and /private/var/... for one folder), so
    // compare resolved paths. A root that no longer resolves is not this project.
    const admitted = typeof next?.root === "string" ? await realpath(next.root).catch(() => null) : null;
    if (!next || admitted !== root || next.target?.session !== session ||
        !["scope_epoch", "project_generation", "lineage_generation"].every((f) =>
          Number.isSafeInteger(next.target[f]) && next.target[f] > 0)) {
      invalidate();
      throw refusal("scope_missing", "Magic Context is not connected to the current project.");
    }
    if (binding && (!sameTarget(binding.target, next.target) || binding.root !== next.root)) {
      invalidate(); acknowledged = 0; receipts.clear();
    }
    const recover = !binding;
    binding = next;
    if (recover) {
      for (const entry of current.sessionManager.getEntries?.() ?? []) {
        if (entry.type !== "custom" || !sameTarget(entry.data?.target, next.target)) continue;
        if (persistEntries && entry.customType === "ctx-status" && entry.data.event_id) receipts.set(entry.data.event_id, "persisted");
        if (entry.customType === "ctx-ui-cursor" && entry.data.root === next.root) acknowledged = Math.max(acknowledged, entry.data.sequence);
      }
    }
    return next;
  }
  function assertLive(target, version) {
    observeContext(ctx);
    if (generation !== version || !sameTarget(binding?.target, target)) throw refusal("scope_stale");
  }
  async function request(operation, params = {}, commandId = null) {
    const active = await bind(ctx);
    const version = generation;
    const response = await transport.request(active, operation, params, commandId);
    assertLive(active.target, version);
    return response;
  }
  function expect(response, kind) {
    if (response.kind !== kind) throw refusal("malformed_reply");
    return response.value;
  }
  async function show(title, text, options = {}, details) {
    return view.show(ctx, { title, text, level: "info", details }, options);
  }
  async function read(model, display = true) {
    const value = expect(await request(`mc.read_${model}`), "read");
    if (value.model !== model) throw refusal("correlation_mismatch");
    reads.set(model, value.read);
    if (model === "sidebar") view.footer(ctx, footerText(value.read, stale));
    if (display) await show(`MC ${model}`, formatRead(model, value.read, stale), { overlay: true }, value);
    return value.read;
  }
  async function negotiate(name) {
    capabilities = expect(await request("mc.ui_capabilities"), "capabilities");
    const support = capabilities.ui_capabilities?.[`command/${name}`];
    if (support?.support !== "supported") throw Object.assign(refusal("unsupported_ui_capability",
      `${name}: not supported by this version of Magic Context.`), { reason: support?.reason });
  }
  async function resync(announcement = "MC UI cursor gap: resynchronizing canonical reads and jobs") {
    await show("MC UI resync", announcement);
    await read("sidebar", false);
    await read("status", false);
    for (const [id, waiter] of jobs) {
      const job = expect(await request("mc.job_read", { job_id: id }), "job");
      if (job) finishJob(job.job_id, job.state, waiter);
    }
  }
  function finishJob(id, state, waiter = jobs.get(id)) {
    if (!waiter) return;
    const terminal = ["completed", "failed", "cancelled", "paused", "drained", "superseded"];
    if (terminal.includes(state?.state)) {
      jobs.delete(id);
      waiter.resolve(state);
    }
  }
  async function acknowledge(ack) {
    await transport.ack(session, ack);
    acknowledged = Math.max(acknowledged, ack.sequence);
    if (binding && typeof pi.appendEntry === "function") {
      await pi.appendEntry("ctx-ui-cursor", { target: binding.target, root: binding.root, sequence: acknowledged });
    }
  }
  async function consume(push) {
    if (push.kind === "heartbeat") { stale = false; return; }
    if (push.kind === "stale") { stale = true; view.footer(ctx, footerText(reads.get("sidebar"), true)); return; }
    if (push.kind === "error") throw Object.assign(new Error(push.value.message), push.value);
    if (push.kind === "resync") { await resync(push.value.announcement); return; }
    if (push.kind === "suppressed") {
      await acknowledge({ ...push.value, outcome: "suppressed" });
      return;
    }
    if (push.kind !== "event") throw refusal("malformed_reply");
    const event = push.value;
    if (event.schema_version !== "1" || !event.event_id || !Number.isSafeInteger(event.sequence) || event.sequence < 1) {
      throw refusal("malformed_reply");
    }
    observeContext(ctx);
    if (sameTarget(event.target, binding?.target)) await bind(ctx);
    if (sameTarget(event.target, binding?.target) && event.sequence > acknowledged + 1) await resync();
    let outcome = receipts.get(event.event_id);
    if (!outcome) {
      const version = generation;
      const active = binding;
      const current = sameTarget(event.target, active?.target) && event.kind !== "withdrawn";
      // Before pushing a notice, the harness module asks the module that sent it whether
      // it is still relevant; this check only handles a target that changed since.
      if (!current) outcome = "suppressed";
      else if (event.kind === "read_invalidated") {
        await read("sidebar", false);
        outcome = "suppressed";
      } else {
        outcome = await view.show(ctx, event, { persist: event.kind === "terminal" });
        assertLive(active.target, version);
        if (event.kind === "terminal" && jobs.has(event.job_id)) {
          const job = expect(await request("mc.job_read", { job_id: event.job_id }), "job");
          if (job) finishJob(event.job_id, job.state);
        }
      }
      receipts.set(event.event_id, outcome);
    }
    await acknowledge({ event_id: event.event_id, sequence: event.sequence, outcome });
  }
  async function connect() {
    const controller = streamController = new AbortController();
    const active = binding;
    while (!controller.signal.aborted && !stopped) {
      try {
        await transport.stream(active.target.session, acknowledged, controller.signal, enqueue);
      } catch { /* Unacknowledged events remain replayable on the next connection. */ }
      stale = true;
      if (!controller.signal.aborted) view.footer(ctx, footerText(reads.get("sidebar"), true));
      try { await delay(250, undefined, { signal: controller.signal }); } catch { break; }
    }
  }
  function enqueue(push) {
    const result = serial.then(() => consume(push));
    serial = result.catch(() => {});
    return result;
  }
  function startStream() {
    if (!binding || streamController && !streamController.signal.aborted) return;
    streamTask = connect();
  }
  async function waitJob(jobId, commandId) {
    const pending = new Promise((resolve, reject) => jobs.set(jobId, { resolve, reject, commandId }));
    // Reconcile once after subscribing to close the admission/event race; do not poll dream jobs.
    try {
      const job = expect(await request("mc.job_read", { job_id: jobId, command_id: commandId }), "job");
      if (job) finishJob(jobId, job.state);
    } catch (error) { jobs.get(jobId)?.reject(error); jobs.delete(jobId); }
    return pending;
  }
  async function drainFlush(jobId, commandId) {
    for (;;) {
      const job = expect(await request("mc.job_read", { job_id: jobId, command_id: commandId }), "job");
      const state = job?.state;
      if (["drained", "superseded", "failed", "cancelled", "outcome_unknown"].includes(state?.state)) return state;
      if (stopped) throw refusal("session_gone");
      await delay(250);
    }
  }
  async function admission(operation, params, name) {
    const commandId = randomUUID();
    // Save the command identity outside model history before sending it, so an ambiguous reply
    // can be reconciled by the same ID instead of accidentally starting a second job.
    if (typeof pi.appendEntry !== "function") throw refusal("ui_notice_unsupported", "Pi cannot save this command safely, so nothing was started.");
    await pi.appendEntry("ctx-command-intent", { command_id: commandId, target: binding.target, operation, params });
    let response;
    try { response = await request(operation, params, commandId); }
    catch (error) {
      if (error.code !== "outcome_unknown") throw error;
      const job = expect(await request("mc.job_read", { command_id: commandId }), "job");
      if (!job) throw error;
      response = { kind: "admission", value: { result: "accepted", command_id: commandId, job_id: job.job_id } };
    }
    const value = expect(response, "admission");
    if (value.result === "refusal") throw Object.assign(new Error(value.error.message), value.error);
    if (value.result === "no_op") return show(name, value.reason);
    if (name === "ctx-flush" && value.result === "completed") {
      const queued = value.value;
      if (!Number.isSafeInteger(queued?.pending?.count) || queued.pending.count < 0 ||
          !Array.isArray(queued.pending.tag_ids) || !queued.job_id || !Array.isArray(queued.obligations)) {
        throw refusal("malformed_reply", "flush: queued work unavailable; the initial reply does not confirm completion.");
      }
      await show(name, `flush queued: ${queued.pending.count} pending · target tags ${queued.pending.tag_ids.join(", ")}`);
      const handoff = expect(await handoffFlushObligations(request, queued), "admission");
      if (handoff.result === "refusal") throw Object.assign(new Error(handoff.error.message), handoff.error);
      const state = await drainFlush(queued.job_id, commandId);
      if (state.state === "drained" && Number.isSafeInteger(state.value?.count ?? state.count)) {
        return show(name, `flush drained: ${state.value?.count ?? state.count}`);
      }
      if (state.state === "superseded") return show(name, "flush superseded");
      return show(name, `flush: ${state.state}; drain not confirmed`);
    }
    if (value.result === "accepted") {
      await show(name, `accepted · job ${value.job_id}`);
      if (name === "ctx-dream" && mode !== "tui") {
        const state = await waitJob(value.job_id, commandId);
        await show(name, `job ${value.job_id}: ${state.state}`, {}, state);
      }
      return;
    }
    if (value.result !== "completed") throw refusal("malformed_reply");
    await show(name, JSON.stringify(value.value), { persist: true }, value.value);
    return value.value;
  }
  async function command(name, args, current) {
    try {
      observeContext(current);
      const parsed = parse("pi", name, args);
      if (!parsed.ok) throw refusal("invalid_arguments", parsed.usage);
      await bind(current);
      await negotiate(name);
      startStream();
      const action = parsed.ok;
      if (action.command === "status") { await read("sidebar", false); return await read("status"); }
      if (action.command === "todos") {
        if (!current.hasUI) throw refusal("ui_notice_unsupported", "todos: an interactive interface is required to view this list.");
        return await read("todos");
      }
      if (action.command === "embed" && action.action === "status") return await read("embed");
      if (action.command === "recomp") {
        if (action.plan.mode === "upgrade_guidance") return await show(name, "--upgrade is deprecated; no migration started");
        const support = action.plan.mode === "range" ? capabilities.partial_recomp : capabilities.full_recomp;
        if (support?.support !== "supported") throw Object.assign(refusal("unsupported_ui_capability",
          `recomp ${action.plan.mode}: not supported by this version of Magic Context.`), { reason: support?.reason });
        const previous = confirmed.get(key(action));
        if (previous && previous.expires_at_ms > now() && sameTarget(previous.target, binding.target)) {
          confirmed.delete(key(action));
          return await admission("mc.recomp_start", { confirmation: previous }, name);
        }
        const preview = expect(await request("mc.recomp_preview", { plan: action.plan }), "admission");
        if (preview.result === "refusal") throw Object.assign(new Error(preview.error.message), preview.error);
        const token = preview.value?.confirmation;
        if (!token || !sameTarget(token.target, binding.target) || token.expires_at_ms <= now()) throw refusal("malformed_reply");
        if (action.plan.mode === "range" && !token.effective_range) {
          throw refusal("unsupported_ui_capability", "recomp range: Magic Context only offered a full rebuild. Confirm a full rebuild separately.");
        }
        confirmed.set(key(action), { ...token, expires_at_ms: Math.min(token.expires_at_ms, now() + 60_000) });
        return await show(name, `Effective range: ${JSON.stringify(token.effective_range)}. Repeat identical arguments within 60 s to confirm.`, { overlay: true }, token);
      }
      if (action.command === "wrapup" && capabilities.wrapup?.support !== "supported") {
        throw Object.assign(refusal("unsupported_ui_capability", "wrapup: not supported by this version of Magic Context."),
          { reason: capabilities.wrapup?.reason });
      }
      if (action.command === "dream" && action.task && !capabilities.manual_tasks?.includes(action.task)) {
        throw refusal("unsupported_ui_capability", `dream task ${action.task}: unavailable or turned off.`);
      }
      if (action.command === "rescore") {
        const control = action.control;
        if (control.action === "confirm") {
          const preview = confirmed.get(`rescore/${control.snapshot_id}`);
          if (!preview || preview.expires_at_ms <= now() || !sameTarget(preview.target, binding.target)) {
            throw refusal("scope_stale", "rescore: preview this snapshot again before confirming it.");
          }
          confirmed.delete(`rescore/${control.snapshot_id}`);
        }
        const value = await admission("mc.rescore", control, name);
        if (control.action === "preview" && value?.snapshot_id) {
          confirmed.set(`rescore/${value.snapshot_id}`, { target: binding.target, expires_at_ms: now() + 60_000 });
        }
        return;
      }
      return await admission(`mc.${action.command}`, action, name);
    } catch (error) {
      const fallback = {
        unsupported_ui_capability: "This command is not supported by Magic Context.",
        ui_notice_unsupported: "Pi cannot display the result of this command.",
        scope_stale: "The current project or session changed. Please run the command again.",
      }[error.code] ?? "Magic Context could not complete this command. Please try again.";
      await show(name, error.message && error.message !== error.code ? error.message : fallback, {},
        { source: error.source ?? "relay", code: error.code ?? "provider_unavailable", reason: error.reason ?? error.message });
    }
  }
  return {
    register(host) {
      if (!enabled) return;
      pi = host;
      view = nativePresentation(pi, { mode, persistEntries, output });
      for (const name of COMMANDS) pi.registerCommand(name, { description: `MC UI: ${name} (default off)`,
        handler: (args, current) => command(name, args, current) });
      for (const event of ["session_start", "agent_end", "session_compact", "tool_execution_end", "message_end"]) {
        pi.on(event, (_event, current) => {
          observeContext(current);
          if (!enabled) return;
          // Do not await background UI work here: Pi's context/before_provider_request fences
          // must remain free to admit a model step while a read or subscription is waiting.
          void bind(current).then(() => { startStream(); return read("sidebar", false); }).catch(() => {
            stale = true; view.footer(current, "mc: unknown · unavailable");
          });
        });
      }
      pi.on("session_shutdown", (_event, current) => { stopped = true; invalidate(); view.footer(current, null); });
    },
    consume: enqueue,
    close: async () => { stopped = true; streamController?.abort(); await streamTask; },
  };
}
