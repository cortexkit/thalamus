import { createHash } from "node:crypto";
import { basename, isAbsolute } from "node:path";
import { pathToFileURL } from "node:url";
import { failure } from "./transport.mjs";
import { bridgeTransport } from "./mc-relay.mjs";
import { createJournalOwner } from "./journal.mjs";

// Outer bound on one Magic Context pass. Magic Context's own budgets are shorter (5 s for an
// ordinary step, 30 s for bootstrap or rebuild); this only catches a pass that never settles.
export const STEP_WATCHDOG_MS = 30_000;
export const ADAPTER_METHODS = Object.freeze(["run", "isFallbackAdmissible", "completeRequest", "receipt", "dispose"]);
// Assistant stop reasons that end a provider response normally. Pi's AI layer turns a failed
// HTTP exchange or broken stream into `error`, and a cancelled one into `aborted`.
const CLEAN_STOPS = new Set(["stop", "toolUse", "length"]);

export function mcFailureCode(error, otherwise = "magic_context_step_failed") {
  return typeof error?.code === "string" && /^[A-Za-z0-9_-]{1,96}$/.test(error.code) ? error.code : otherwise;
}

// The module's relay transport, with each call also cancelled when Pi aborts the model step
// that is waiting for it. Magic Context's own signal still applies; either one cancels.
export function stepTransport(inner, currentSignal) {
  return {
    request(method, body, options = {}) {
      const signals = [options.signal, currentSignal()].filter((signal) => signal instanceof AbortSignal);
      return inner.request(method, body, { ...options, signal: signals.length > 1 ? AbortSignal.any(signals) : signals[0] });
    },
  };
}

// Loads Magic Context's Pi adapter from the pinned host-runner export named by the module's
// binding, the same way the OpenCode 1 plugin loads its adapter: an absolute path to the
// staged build, never a copy. Every adapter call to Magic Context goes through `transport`,
// the module's relay; the connection file is passed only because the constructor requires an
// absolute path, and Magic Context opens it only when no transport is injected.
// `allowMigration` is never passed, so an unmigrated store is refused before any relay call.
export async function loadPinnedPiAdapter(binding, { settings, journal, currentSignal = () => undefined, load = (url) => import(url) } = {}) {
  for (const path of [binding?.host_runner, binding?.project_root, binding?.storage_dir, binding?.config_path, binding?.subc?.connection_file]) {
    if (typeof path !== "string" || !isAbsolute(path)) throw failure("magic_context_invalid_path");
  }
  if (!["host-runner.js", "host-runner.mjs"].includes(basename(binding.host_runner))) throw failure("magic_context_invalid_export");
  const mc = await load(pathToFileURL(binding.host_runner).href);
  if (typeof mc?.createPiBridgeAdapter !== "function") throw failure("magic_context_adapter_seams_unavailable");
  const adapter = await mc.createPiBridgeAdapter({
    projectRoot: binding.project_root,
    connectionFile: binding.subc.connection_file,
    storageDir: binding.storage_dir,
    configPath: binding.config_path,
    transport: stepTransport(bridgeTransport(settings, binding), currentSignal),
    reloadSession: (sessionId) => journal.reload(sessionId),
  });
  for (const method of ADAPTER_METHODS) {
    if (typeof adapter?.[method] !== "function") {
      await adapter?.dispose?.();
      throw failure("magic_context_invalid_adapter");
    }
  }
  return adapter;
}

const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);

// Binds each message of Pi's `context` event to its real journal entry, following Pi 1.1.0's
// projection of the selected branch (`buildSessionProjection` in session-manager.ts): a
// `message` entry contributes its message unchanged, a `custom_message` entry a generated
// `custom` message and a `branch_summary` entry a generated `branchSummary` message; system
// messages are not in the event. Compaction and context-edit entries rewrite that projection,
// so a branch holding one is refused rather than guessed at. Any message that does not line up
// with its entry refuses the step: Magic Context must never see an anonymous message.
export function bindEntries(sessionManager, messages) {
  const branch = sessionManager.getBranch();
  if (!Array.isArray(branch) || !Array.isArray(messages)) throw failure("magic_context_unbound_message");
  if (branch.some((entry) => entry?.type === "compaction" || entry?.type === "context_edit")) {
    throw failure("magic_context_journal_unsupported");
  }
  const entries = [];
  let index = 0;
  const next = () => {
    if (index >= messages.length) throw failure("magic_context_unbound_message");
    return messages[index++];
  };
  for (const entry of branch) {
    if (typeof entry?.id !== "string" || !entry.id) throw failure("magic_context_unbound_message");
    const link = { type: entry.type, id: entry.id, parentId: entry.parentId ?? null };
    if (entry.type === "message") {
      if (entry.message?.role === "system") continue;
      const message = next();
      if (!same(entry.message, message)) throw failure("magic_context_unbound_message");
      entries.push(entry);
    } else if (entry.type === "custom_message") {
      const message = next();
      // The timestamp is not compared: a steered custom message keeps the sender's numeric time
      // while its entry records when it was written, as an ISO string.
      if (message?.role !== "custom" || message.customType !== entry.customType || !same(message.content, entry.content ?? []) ||
        message.display !== entry.display || !same(message.details, entry.details)) {
        throw failure("magic_context_unbound_message");
      }
      entries.push({ ...link, message });
    } else if (entry.type === "branch_summary" && entry.summary) {
      const message = next();
      if (message?.role !== "branchSummary" || message.summary !== entry.summary || message.fromId !== entry.fromId) {
        throw failure("magic_context_unbound_message");
      }
      entries.push({ ...link, message });
    }
  }
  if (index !== messages.length) throw failure("magic_context_unbound_message");
  return entries;
}

// One consistent snapshot of what this request carries besides the conversation.
export function hostSnapshot(ctx, pi) {
  const model = ctx?.model;
  const window = model?.contextWindow;
  const output = model?.maxTokens;
  if (typeof model?.provider !== "string" || !model.provider || typeof model.id !== "string" || !model.id ||
    !Number.isSafeInteger(window) || !Number.isSafeInteger(output) || output < 0 || window - output <= 0) {
    throw failure("magic_context_host_facts_unavailable");
  }
  const system = ctx.getSystemPrompt?.();
  const active = pi?.getActiveTools?.();
  const all = pi?.getAllTools?.();
  if (typeof system !== "string" || !Array.isArray(active) || !Array.isArray(all)) {
    throw failure("magic_context_host_facts_unavailable");
  }
  const byName = new Map(all.map((tool) => [tool?.name, tool]));
  const tools = active.map((name) => {
    const tool = byName.get(name);
    if (!tool || typeof tool.description !== "string" || !tool.parameters) throw failure("magic_context_host_facts_unavailable");
    return { name, description: tool.description, parameters: tool.parameters };
  });
  return {
    model: { provider: model.provider, id: model.id, ...(typeof model.api === "string" ? { api: model.api } : {}) },
    contextWindow: window - output,
    system,
    tools,
  };
}

// The fallback check needs a fingerprint of the request's system/tool envelope and an upper
// bound on its size. UTF-8 bytes bound the token count from above, so a fit proven with them
// is never optimistic.
function fallbackInputs(entries, host) {
  const envelope = JSON.stringify([host.model, host.system, host.tools]);
  return {
    messages: entries,
    model: `${host.model.provider}/${host.model.id}`,
    envelope: createHash("sha256").update(envelope).digest("hex"),
    contextWindow: host.contextWindow,
    systemPromptTokens: Buffer.byteLength(host.system, "utf8"),
    toolDefinitionTokens: Buffer.byteLength(JSON.stringify(host.tools), "utf8"),
  };
}

function viewMessages(view) {
  if (!Array.isArray(view) || !view.length) throw failure("magic_context_invalid_view");
  return view.map((entry) => {
    const message = entry?.message;
    if (!message || typeof message !== "object" || typeof message.role !== "string") throw failure("magic_context_invalid_view");
    return message;
  });
}

function interrupted(signal) {
  if (signal?.aborted) return Promise.reject(failure("aborted"));
  return new Promise((_, reject) => signal?.addEventListener("abort", () => reject(failure("aborted")), { once: true }));
}

/**
 * Magic Context's Pi lane for one bridged session. `transform` runs Magic Context's pass for one
 * model step and resolves to the messages Pi sends. A relay failure (unavailable, deadline,
 * cancel), a pass Pi aborted and Magic Context's own fail-closed refusal all reject, and the
 * caller aborts the step; any other pass failure may still send the raw history, but only when
 * Magic Context admits that fallback. `complete` reports a cleanly finished provider response
 * so Magic Context can record the request as delivered.
 */
export function piMagicContextLane(adapter, journal, { pi, report = () => {} } = {}) {
  for (const method of ADAPTER_METHODS) {
    if (typeof adapter?.[method] !== "function") throw failure("magic_context_invalid_adapter");
  }
  let busy = false;
  let signal;
  // The request ID of the receipt published for the step now waiting on its response.
  let pending = null;
  return {
    currentSignal: () => signal,
    async transform({ session, messages, ctx }) {
      if (busy) throw failure("magic_context_step_in_flight");
      busy = true;
      pending = null;
      signal = ctx?.signal;
      let timer;
      try {
        journal.attach(ctx?.sessionManager);
        const entries = bindEntries(ctx.sessionManager, messages);
        const host = hostSnapshot(ctx, pi);
        const stop = Promise.race([
          interrupted(signal),
          new Promise((_, reject) => { timer = setTimeout(() => reject(failure("deadline")), STEP_WATCHDOG_MS); }),
        ]);
        stop.catch(() => {});
        try {
          const view = await Promise.race([
            Promise.resolve().then(() => adapter.run({ sessionId: session, kind: "model", messages: entries, host })),
            stop,
          ]);
          const result = viewMessages(view?.messages);
          if (typeof view?.receipt?.request_id === "string") pending = view.receipt.request_id;
          return { messages: result, kind: typeof view?.kind === "string" ? view.kind : "unknown" };
        } catch (error) {
          // A failed relay, a deadline, a cancel or Magic Context's explicit refusal never
          // authorizes a second-chance send.
          if (error?.source === "relay" || error?.code === "EMERGENCY_FAIL_CLOSED" || error?.code === "aborted" || error?.code === "deadline") {
            throw error;
          }
          const fallback = adapter.isFallbackAdmissible(session, fallbackInputs(entries, host));
          if (fallback?.admissible !== true) {
            const refused = failure("magic_context_fallback_refused");
            refused.lastFailure = mcFailureCode(error);
            throw refused;
          }
          return { messages: viewMessages(fallback.view), kind: "fallback", lastFailure: mcFailureCode(error) };
        }
      } finally {
        clearTimeout(timer);
        signal = undefined;
        busy = false;
      }
    },
    // Called with each assistant message Pi finishes. Only a response that ended with a normal
    // stop reason counts as delivered; an errored or aborted one leaves the receipt pending.
    complete(session, message) {
      if (message?.role !== "assistant" || pending === null) return;
      const requestId = pending;
      pending = null;
      if (!CLEAN_STOPS.has(message.stopReason) || message.errorMessage) return;
      try {
        adapter.completeRequest(session, requestId, { status: 200, cleanEnd: true });
      } catch (error) {
        report(mcFailureCode(error, "magic_context_complete_failed"));
      }
    },
    async dispose() {
      try {
        await adapter.dispose();
      } finally {
        journal.release();
      }
    },
  };
}

/**
 * The `loadMagicContext` seam of the bridge: one journal owner, one pinned adapter and one lane
 * per admitted session. A second owner for the same session is refused, which also refuses a
 * second adapter for it.
 */
export function magicContextLoader({ settings, pi, report, load } = {}) {
  return async (binding) => {
    const journal = createJournalOwner(binding?.session);
    let lane;
    const holder = { currentSignal: () => lane?.currentSignal() };
    try {
      const adapter = await loadPinnedPiAdapter(binding, { settings, journal, currentSignal: () => holder.currentSignal(), load });
      lane = piMagicContextLane(adapter, journal, { pi, report });
      return lane;
    } catch (error) {
      journal.release();
      throw error;
    }
  };
}
