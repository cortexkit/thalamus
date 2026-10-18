import { createHash } from "node:crypto";
import { basename, isAbsolute } from "node:path";
import { pathToFileURL } from "node:url";
import { failure } from "./transport.mjs";
import { bridgeTransport } from "./mc-relay.mjs";
import { createJournalOwner } from "./journal.mjs";
import { providerResponseFact } from "./mc-host-facts.mjs";
import { advanceMarker } from "./mc-marker.mjs";
import { requestMaterial } from "./mc-material.mjs";

// Outer bound on one Magic Context pass. Magic Context's own budgets are shorter (5 s for an
// ordinary step, 30 s for bootstrap or rebuild); this only catches a pass that never settles.
export const STEP_WATCHDOG_MS = 30_000;
export const ADAPTER_METHODS = Object.freeze(["systemPrompt", "checkSystemPrompt", "clearSystemPrompt", "run", "isFallbackAdmissible", "completeRequest", "receipt", "onSessionDeleted", "dispose"]);
// Assistant stop reasons that end a provider response normally. Pi's AI layer turns a failed
// HTTP exchange or broken stream into `error`, and a cancelled one into `aborted`.
const CLEAN_STOPS = new Set(["stop", "toolUse", "length"]);
// Only fixed MC refusal reasons are copied into the host diagnostic; response text is never logged.
const SYSTEM_PROMPT_REFUSALS = new Set([
  "system_prompt_missing",
  "system_prompt_modified",
  "system_prompt_duplicated",
  "system_prompt_unmanaged_alongside",
]);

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

// Pi 1.3.0's compaction-aware entry list for the selected branch (`buildContextEntries`,
// dist/core/session-manager.js:201-229): with a compaction on the branch, the newest one comes
// first, then the entries before it from its `firstKeptEntryId` on (system messages left out),
// then every entry after it. Older summarized entries are not in the model context.
function contextEntries(branch) {
  let cut = -1;
  for (let i = 0; i < branch.length; i++) if (branch[i]?.type === "compaction") cut = i;
  if (cut < 0) return branch;
  const compaction = branch[cut];
  const first = branch.slice(0, cut).findIndex((entry) => entry?.id === compaction.firstKeptEntryId);
  const kept = first < 0 ? [] : branch.slice(first, cut).filter((entry) => !(entry?.type === "message" && entry.message?.role === "system"));
  return [compaction, ...kept, ...branch.slice(cut + 1)];
}

// Binds each message of Pi's `context` event to its real journal entry, following Pi 1.3.0's
// projection of the selected branch (`buildSessionProjection`, session-manager.js:256-280): a
// `message` entry contributes its message unchanged, a `custom_message` entry a generated
// `custom` message, a `branch_summary` entry a generated `branchSummary` message and the
// newest compaction a generated `compactionSummary` message, while an older compaction kept
// inside the retained range contributes nothing; system messages are not in the event. A
// compaction binds as an entry of type `compaction`, which Magic Context reads as Pi's native
// marker rather than as conversation. Context-edit entries rewrite message content, so a
// branch holding one is refused rather than guessed at. Any message that does not line up with
// its entry refuses the step: Magic Context must never see an anonymous message.
export function bindEntries(sessionManager, messages) {
  const branch = sessionManager.getBranch();
  if (!Array.isArray(branch) || !Array.isArray(messages)) throw failure("magic_context_unbound_message");
  if (branch.some((entry) => entry?.type === "context_edit")) {
    throw failure("magic_context_journal_unsupported");
  }
  const entries = [];
  let index = 0;
  const next = () => {
    if (index >= messages.length) throw failure("magic_context_unbound_message");
    return messages[index++];
  };
  for (const [position, entry] of contextEntries(branch).entries()) {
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
    } else if (entry.type === "compaction" && position === 0) {
      // The summary message Pi generates for it (createCompactionSummaryMessage,
      // dist/core/messages.js:48-55); its timestamp is derived from the entry's, so it is not
      // compared.
      const message = next();
      if (message?.role !== "compactionSummary" || message.summary !== entry.summary || message.tokensBefore !== entry.tokensBefore) {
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
 * Magic Context admits that fallback.
 *
 * Before a run, `prepareSystemPrompt` installs MC's receipt-free guidance. Each dispatch must
 * check the actual provider bytes, never the cached expected prompt. After a pass publishes a
 * request, `dispatched` asks Magic Context to move Pi's native compaction
 * boundary with the body's system and tool material. `complete` sees the assistant message Pi
 * finishes for it: a cleanly finished response is recorded as delivered, the provider's
 * outcome and meters are reported as a host fact, and a successful response's meters are bound
 * to the exact messages served. None of that can fail or delay the turn: a missing value means
 * the fact or the marker is skipped, and a failed call is only reported.
 */
export function piMagicContextLane(adapter, journal, { pi, report = () => {}, now = Date.now } = {}) {
  for (const method of ADAPTER_METHODS) {
    if (typeof adapter?.[method] !== "function") throw failure("magic_context_invalid_adapter");
  }
  let busy = false;
  let signal;
  // The request the latest pass published and that is still waiting for its response: its
  // receipt, the host snapshot and fit inputs of its step and the messages Magic Context served.
  let published = null;
  // Magic Context's adapter refuses a call for a session while another is running
  // (bridge-adapter-pi.ts:86-89), so every adapter call after the first pass runs in this
  // queue, one at a time and in the order the events arrived. An operation queued while the
  // queue is empty starts at once, so a synchronous call still completes inside its event.
  let tail = Promise.resolve();
  let queued = 0;
  function serial(operation, code) {
    const run = () => {
      try {
        return Promise.resolve(operation());
      } catch (error) {
        return Promise.reject(error);
      }
    };
    const result = queued === 0 ? run() : tail.then(run);
    queued++;
    tail = result.then(() => {}, (error) => { if (code) report(mcFailureCode(error, code)); }).finally(() => { queued--; });
    return result;
  }
  const can = (method) => typeof adapter[method] === "function";
  return {
    currentSignal: () => signal,
    prepareSystemPrompt(sessionId, event, ctx) {
      return serial(async () => {
        let prepared;
        try {
          prepared = await adapter.systemPrompt({
            sessionId,
            systemPrompt: event.systemPrompt,
            systemPromptOptions: event.systemPromptOptions,
            model: { provider: ctx.model?.provider, id: ctx.model?.id },
            ...(event.systemPromptOptions?.sections ? { renderSystemPrompt: () => event.systemPrompt } : {}),
          });
        } catch {
          throw failure("system_prompt_prepare_failed");
        }
        if (typeof prepared?.systemPrompt !== "string" || typeof prepared.force !== "boolean") {
          throw failure("magic_context_invalid_system_prompt");
        }
        if (prepared.force) return { systemPrompt: prepared.systemPrompt };
      });
    },
    checkSystemPrompt(sessionId, payload, ctx) {
      const material = requestMaterial(ctx?.model?.api, payload);
      // Preserve the provider's ordered text blocks: joining would invent bytes the provider never sent.
      if (!material || !Array.isArray(material.system) || material.system.length === 0) {
        throw failure("system_prompt_unavailable");
      }
      return serial(async () => {
        let checked;
        try {
          checked = await adapter.checkSystemPrompt({ sessionId, systemBlocks: material.system });
        } catch {
          throw failure("system_prompt_check_failed");
        }
        if (checked?.managed !== true || checked.reason !== undefined) {
          const code = SYSTEM_PROMPT_REFUSALS.has(checked?.reason) ? checked.reason : "system_prompt_not_prepared";
          throw failure(code);
        }
      });
    },
    clearSystemPrompt(sessionId) {
      published = null;
      return serial(() => adapter.clearSystemPrompt(sessionId));
    },
    // Resolves once every queued adapter call has settled.
    drain: () => tail,
    onSessionDeleted(sessionId) {
      published = null;
      return serial(() => adapter.onSessionDeleted(sessionId));
    },
    async transform({ session, messages, ctx }) {
      if (busy) throw failure("magic_context_step_in_flight");
      busy = true;
      published = null;
      signal = ctx?.signal;
      let timer;
      try {
        journal.attach(ctx?.sessionManager);
        const entries = bindEntries(ctx.sessionManager, messages);
        const host = hostSnapshot(ctx, pi);
        const inputs = fallbackInputs(entries, host);
        const stop = Promise.race([
          interrupted(signal),
          new Promise((_, reject) => { timer = setTimeout(() => reject(failure("deadline")), STEP_WATCHDOG_MS); }),
        ]);
        stop.catch(() => {});
        try {
          // Queued behind the facts of the previous response, which Magic Context takes first.
          const view = await Promise.race([
            serial(() => adapter.run({ sessionId: session, kind: "model", messages: entries, host })),
            stop,
          ]);
          const result = viewMessages(view?.messages);
          const receipt = view?.receipt;
          if (typeof receipt?.request_id === "string") {
            published = { session, receipt, host, inputs, served: view.messages, dispatched: false };
          }
          return { messages: result, kind: typeof view?.kind === "string" ? view.kind : "unknown" };
        } catch (error) {
          // A failed relay, a deadline, a cancel or Magic Context's explicit refusal never
          // authorizes a second-chance send.
          if (error?.source === "relay" || error?.code === "EMERGENCY_FAIL_CLOSED" || error?.code === "aborted" || error?.code === "deadline") {
            throw error;
          }
          const fallback = adapter.isFallbackAdmissible(session, inputs);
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
    // Called from `before_provider_request` once the module allowed the send, with the body Pi
    // sends for the published request. Returns nothing; the body is never changed.
    dispatched(session, payload, ctx) {
      const step = published;
      if (!step || step.dispatched || step.session !== session) return;
      step.dispatched = true;
      const material = requestMaterial(ctx?.model?.api ?? step.host.model.api, payload);
      step.material = material;
      if (can("advanceNativeMarker")) {
        const inputs = { ...step.inputs, ...(material ? { material } : {}) };
        // The marker may append only while this request is still the one in flight: once Pi
        // has finished its response, the next step's context can be built from the journal,
        // and an entry appended after that would not match the messages that step carries.
        serial(() => advanceMarker(adapter, session, step.receipt, inputs, () => published === step), "magic_context_marker_failed");
      }
    },
    // Called with each assistant message Pi finishes. Only a response that ended with a normal
    // stop reason counts as delivered; an errored or aborted one leaves the receipt pending.
    complete(session, message) {
      if (message?.role !== "assistant" || published === null) return;
      const step = published;
      published = null;
      const clean = CLEAN_STOPS.has(message.stopReason) && !message.errorMessage;
      if (clean) {
        serial(() => adapter.completeRequest(session, step.receipt.request_id, { status: 200, cleanEnd: true }), "magic_context_complete_failed");
      }
      const fact = providerResponseFact(step, message, { observedAt: now() });
      if (fact && can("recordHostFact")) serial(() => adapter.recordHostFact(fact), "magic_context_host_fact_failed");
      // Different messages or system/tool bytes can have a different token cost, so fallback
      // admission may reuse these meters only for the exact messages and envelope they measured
      // (MC 41a427a7d87aa2a846863ac9bb8a802dd2e787e9 fallback-admissibility.ts:39-66).
      const usage = fact?.outcome === "success" ? fact.usage : undefined;
      if (clean && usage && can("recordProviderUsage")) {
        serial(() => adapter.recordProviderUsage(session, {
          messages: step.served, inputTokens: usage.input + usage.cacheRead + usage.cacheWrite,
          model: step.inputs.model, envelope: step.inputs.envelope,
          ...(step.material ? { material: step.material, outcome: "success" } : {}),
        }), "magic_context_usage_failed");
      }
    },
    async dispose() {
      try {
        await tail;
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
