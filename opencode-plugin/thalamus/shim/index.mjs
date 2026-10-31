// The plugin side of the OpenCode runner. The bridge supplies the window transport
// (`connect`) for every runner-managed session: finished messages go to the module
// in batches off the model step, and each step renders the cached window.
import { failure, within } from "../transport.mjs";
import { shimEnvelope, shimExchange } from "./transport.mjs";
import { shimEnvelope as windowEnvelope } from "./neutral/transport.mjs";
import { stockTitleSystem } from "../opencode-title.mjs";
import { createWindow } from "./window.mjs";
import { createPersistence } from "./persist.mjs";
import { createRides } from "./rides.mjs";
import { createEvents } from "./events.mjs";
import { stampRender } from "./queue.mjs";

/**
 * The compaction key on the first message of the window OpenCode gave the hook, or
 * null when it has none. OpenCode starts the window at its newest in-effect
 * compaction marker, so for a moved session this is the key its move wrote.
 */
export function windowMarker(messages) {
  if (!Array.isArray(messages)) return undefined;
  for (const part of messages[0]?.parts ?? []) {
    if (part?.type === "compaction" && part.cortexkit && typeof part.cortexkit === "object") return part.cortexkit;
  }
  return null;
}

export const SYSTEM = "/bridge/v3/shim/system";
// How long one model step may wait on the module before it is refused.
export const STEP_BUDGET_MS = 30_000;
// The module may hold a step at the context ceiling while its compaction provider
// builds a smaller view; the open names the budget that covers that hold. Never more
// than this: the ceiling wait is at most 300 s, plus a ride and the step itself.
export const MAX_STEP_BUDGET_MS = 340_000;
// How long a step waits for its batch to be stored and the view it must carry to be
// rendered, when the open said the view is pending. Matches the bound the runner sends
// Setup for a due view.
const VIEW_PENDING_WAIT_MS = 30_000;
// Every shim refusal carries this one reason; the cause stays in `detail`.
export const REFUSAL_REASON = "runner_view_unavailable";
const MARKER = "THALAMUS_MODEL_SEND_REFUSED";
// The error text of a tool call blocked before execution because the run reached its
// step limit: the call's never-executed result. The module's runner reads it back from
// the host's tool part (NOT_EXECUTED in crates/thalamus-harness-module/src/runner/run_params.rs).
export const NOT_EXECUTED = "THALAMUS_TOOL_NOT_EXECUTED";
// llm-runner 9.4: once a step's first submit_result call is counted, every call that
// reaches the gate after it in that step gets the never-executed result with this
// reason, and the run's next model step is refused, so the run ends after that step.
const SUBMIT_RESULT_TOOL = "submit_result";
const SKIPPED_AFTER_SUBMIT = "skipped_after_submit";
// The model's context window and output limit as OpenCode resolved them, for the
// module's ceiling; absent when OpenCode did not say.
const limitsOf = (model) => {
  const context = model?.limit?.context, output = model?.limit?.output;
  const limits = {};
  if (Number.isSafeInteger(context) && context > 0) limits.context = context;
  if (Number.isSafeInteger(output) && output > 0) limits.output = output;
  return limits;
};
const modelKey = (model) => typeof model?.providerID === "string" && typeof model?.id === "string"
  ? JSON.stringify([model.providerID, model.id]) : undefined;

// Every part OpenCode stores has an id. A part without one was added for this step
// alone by a plugin that runs before the bridge (a head's auth plugin marks reasoning
// effort changes this way, and refuses the request if they are missing). Such parts
// are not history: they stay out of the window, its digests and its tag numbers, and
// go back onto their own message, unchanged and in order, once the step is rendered.
export function takeTransientParts(messages) {
  const transient = new Map();
  for (let index = 0; index < messages.length; index++) {
    const message = messages[index];
    const mid = message?.info?.id;
    if (typeof mid !== "string" || !Array.isArray(message.parts)) continue;
    const extra = message.parts.filter((part) => part && typeof part === "object" && part.id === undefined);
    if (!extra.length) continue;
    transient.set(mid, extra);
    // A copy, so the host's own message object is never changed.
    messages[index] = { ...message, parts: message.parts.filter((part) => !extra.includes(part)) };
  }
  return transient;
}

export function restoreTransientParts(messages, transient) {
  if (!transient.size) return;
  for (let index = 0; index < messages.length; index++) {
    const extra = transient.get(messages[index]?.info?.id);
    // A copy again: rendered prefix messages are cached across steps.
    if (extra) messages[index] = { ...messages[index], parts: [...messages[index].parts, ...extra] };
  }
}
// OpenCode 1.18.35 lists a session's messages by creation time, then by id
// (`session/message-v2.ts`), and the model reads them in that order. Messages
// queued from events arrive in event order instead: a steer sent while a tool call
// is held is announced before the assistant holding that call finishes. The module
// gives ordinals in the order a batch lists messages, so event-queued messages are
// listed in the host's order.
const createdOf = (entry) => entry.message?.info?.time?.created ?? 0;
const hostOrder = (a, b) => createdOf(a) - createdOf(b) || (a.mid < b.mid ? -1 : a.mid > b.mid ? 1 : 0);

// Pairs each system-prompt array OpenCode hands the system hook with the one
// history transform (`messages.transform`) of the same model request, whichever
// of the two hooks OpenCode calls first; builds differ in that order. Per
// session it keeps only the newest user message's id and agent for that
// pairing, never a copy of the conversation history.
function systemTracker() {
  const sessions = new Map();
  const stateOf = (id) => {
    if (!sessions.has(id)) sessions.set(id, { pending: new Set(), pass: null, title: null });
    return sessions.get(id);
  };
  const add = (set, request) => { if (set.size < 2) set.add(request); };
  return {
    system(id, output, model) {
      const state = stateOf(id);
      if (stockTitleSystem(output?.system)) {
        state.title = { output, system: output.system, text: output.system[0], model: modelKey(model) };
        return;
      }
      if (state.pass?.consumed) state.pass = null;
      const request = { output, system: output?.system, model: modelKey(model), limits: limitsOf(model), manage: true, ready: !!state.pass };
      add(state.pass?.systems ?? state.pending, request);
      return request;
    },
    consumeTitle(input) {
      const state = sessions.get(input?.sessionID);
      const title = state?.title;
      // Title and conversation preparation can overlap. The agent/model only
      // correlate this call with the content-bound token; names never grant it.
      if (!title || input?.agent !== "title") return false;
      state.title = null;
      return typeof title.model === "string" && title.model === modelKey(input.model) &&
        title.output.system === title.system && Array.isArray(title.system) && title.system.length === 1 &&
        title.system[0] === title.text && stockTitleSystem(title.system) && state.pending.size === 0 &&
        !(state.pass?.agent === "title" && state.pass.systems.size > 0);
    },
    rotate(id) {
      const state = stateOf(id);
      const pass = { systems: state.pending, consumed: false };
      state.pending = new Set();
      state.pass = pass;
      return pass;
    },
    claim(_id, pass, messages) {
      // OpenCode's tail is the current user or an assistant linked to that user.
      // The link avoids scanning the session's history again just to bind params.
      const tail = messages?.at(-1)?.info;
      pass.agent = tail?.agent;
      pass.userID = tail?.role === "user" ? tail.id : tail?.role === "assistant" ? tail.parentID : undefined;
    },
    deferred(id, pass) {
      if (sessions.get(id)?.pass !== pass || pass.systems.size !== 1) return;
      return [...pass.systems][0];
    },
    managed(id, request) {
      if (sessions.get(id)?.pass?.systems.has(request)) request.managed = [...request.system];
    },
    failed(id, pass) { if (sessions.get(id)?.pass === pass) sessions.get(id).pass = null; },
    rejectedSystem(id, request) {
      const state = sessions.get(id);
      if (state?.pass?.systems.has(request)) state.pass = null;
      state?.pending.delete(request);
    },
    request(input) {
      const pass = sessions.get(input?.sessionID)?.pass;
      const request = pass?.systems.size === 1 ? [...pass.systems][0] : undefined;
      if (pass) pass.consumed = true;
      const managed = typeof request?.model === "string" && request.model === modelKey(input.model) &&
        request.output?.system === request.system && typeof pass?.agent === "string" && pass.agent === input.agent &&
        typeof pass.userID === "string" && pass.userID === input.message?.id && Array.isArray(request?.managed) &&
        Array.isArray(request.system) && request.system.length === request.managed.length &&
        request.system.every((text, index) => text === request.managed[index]);
      return { managed, system: request?.system };
    },
    forget(id) { sessions.delete(id); },
  };
}

// The run limits a step reply carries: the output cap for this step's model request,
// and whether this is the run's last allowed step. Absent means no limits. The module
// always sends both members on open, as `max_output_tokens: null` when there is no cap
// and `final_step: false` when the step isn't the last, so null and false are valid.
function runLimitsOf(value) {
  if (value === undefined) return null;
  if (!value || typeof value !== "object" || Array.isArray(value)) throw failure("invalid_reply");
  const cap = value.max_output_tokens ?? undefined;
  const last = value.final_step;
  const max = value.max_steps ?? undefined;
  if (cap !== undefined && (!Number.isSafeInteger(cap) || cap <= 0)) throw failure("invalid_reply");
  if (last !== undefined && typeof last !== "boolean") throw failure("invalid_reply");
  if (max !== undefined && (!Number.isSafeInteger(max) || max <= 0)) throw failure("invalid_reply");
  const completed = value.completed_steps ?? 0;
  const through = value.completed_through_ordinal ?? null;
  if (!Number.isSafeInteger(completed) || completed < 0 || (through !== null && (!Number.isSafeInteger(through) || through < 0))) throw failure("invalid_reply");
  return { maxOutputTokens: cap, finalStep: last === true, maxSteps: max, run: value.run_id, startMid: value.start_mid ?? null, completed, through };
}

// A private local convention, not authentication: the complete native id remains
// the ordering prefix; `_thalamus_v1_s` starts a run and `_thalamus_v1_j` joins it.
// A client allowed to choose ids could forge this. Module-launched hosts are sealed.
export function nativeRunKind(mid) {
  const match = /^msg_[0-9a-f]{12}[0-9A-Za-z]{14}_thalamus_v1_([sj])$/.exec(mid ?? "");
  return match ? (match[1] === "s" ? "start" : "join") : null;
}

function stepBudget(state, frame) {
  const limits = state.limits;
  if (state.nativeRunIds) {
    if (state.counterAnchor === undefined) {
      state.counterAnchor = limits?.startMid ?? null;
      state.nativeUnlimited = state.serverUnlimited || !state.counterAnchor;
      state.sentSteps = 0;
    }
    let candidate = null;
    for (const mid of frame.users) {
      const kind = nativeRunKind(mid);
      if (kind !== "join") candidate = { mid, kind };
    }
    if (candidate && candidate.mid !== state.counterAnchor) {
      state.counterAnchor = candidate.mid;
      state.nativeUnlimited = candidate.kind !== "start";
      state.sentSteps = 0;
    }
    if (state.nativeUnlimited) { state.stepFinal = false; state.recoverBudget = false; return; }
    const checkpoint = limits?.startMid === state.counterAnchor;
    if (state.recoverBudget && limits?.maxSteps !== undefined) {
      const from = frame.input.findIndex((message) => message?.info?.id === state.counterAnchor);
      const through = checkpoint ? limits.through : null;
      let completed = checkpoint ? limits.completed : 0;
      for (let index = from < 0 ? 0 : from + 1; index < frame.input.length; index++) {
        const info = frame.input[index]?.info;
        if (info?.role !== "assistant" || info.summary === true || info.error != null || typeof info.time?.completed !== "number" || frame.hidden(info.id)) continue;
        const ordinal = frame.ordinalOf(info.id);
        if (through === null || ordinal === undefined || ordinal > through) completed++;
      }
      state.sentSteps = Math.max(state.sentSteps, completed);
    } else if (checkpoint) state.sentSteps = Math.max(state.sentSteps, limits.completed);
    state.recoverBudget = false;
  } else if (limits?.maxSteps !== undefined && limits.run) {
    if (state.stepRun !== limits.run) { state.stepRun = limits.run; state.sentSteps = limits.completed; }
    state.sentSteps = Math.max(state.sentSteps, limits.completed);
  }
  if (limits?.maxSteps !== undefined && (state.nativeRunIds || limits.run)) {
    if (state.sentSteps >= limits.maxSteps) throw failure("max_steps");
    state.sentSteps++;
    state.stepFinal = state.sentSteps >= limits.maxSteps;
  } else state.stepFinal = limits?.finalStep === true;
}

// The runner reserves ids for the prompts it hands the host: `_thalamus_v1_s` and
// `_thalamus_v1_j` after OpenCode's own id.
const RUNNER_INPUT_MARK = "_thalamus_v1_";
// How long a typed message may wait for its pre_user hooks before it is stored as typed.
export const PRE_USER_DEADLINE_MS = 3_000;

export function createShim({ now = () => performance.now(), budgetMs = STEP_BUDGET_MS, report = () => {},
  connect, numberParts, cleanModelText, exposeModelText, cost, postEvents, stateDirectory, persistence = createPersistence } = {}) {
  if (typeof connect !== "function") throw new TypeError("createShim needs the window transport (connect)");
  // Per session: the window, its connection and the tail of its serialized steps.
  const sessions = new Map();
  // Tools the runner itself defines on this host, from the native-tool catalog.
  const runnerTools = new Set();
  const material = systemTracker();
  const composed = new WeakMap();
  const rides = createRides({ now, cost });

  function synchronizeRemoval(state) {
    if (state.removalSync || state.deleted) return;
    const epoch = state.removalEpoch;
    state.removalSync = state.connection.synchronize().then(() => {
      if (!state.deleted && epoch === state.removalEpoch) state.window.resynced();
    }).catch((error) => {
      report({ code: "THALAMUS_REMOVAL_SYNC_FAILED", reason: error.code ?? "unreachable" });
    }).finally(() => {
      state.removalSync = null;
      if (epoch !== state.removalEpoch) synchronizeRemoval(state);
    });
  }

  function systemRefusal() {
    report({ code: "THALAMUS_SHIM_REFUSED", reason: "runner_system_unavailable" });
    const error = failure(MARKER);
    error.reason = "runner_system_unavailable";
    return error;
  }

  async function compose(settings, sessionID, request, inHook = false) {
    try {
      const { model, system } = request;
      const state = sessions.get(sessionID);
      if (state) state.contextWindow = request.limits?.context;
      if (!Array.isArray(system) || !system.every((s) => typeof s === "string") ||
          typeof model !== "string") throw failure("invalid_system");
      const body = { ...shimEnvelope(sessionID), model, host_system: system.join("\n\n"), limits: request.limits ?? {} };
      if (inHook) cost?.awaitedInHook?.increment();
      const reply = await shimExchange(settings, SYSTEM, body, JSON.stringify(body), now() + budgetMs, now);
      if (typeof reply.system !== "string") throw failure("invalid_reply");
      // OpenCode copies the system strings into the provider request before it
      // calls `chat.params`, so the composed prompt must be in place by then.
      // Replace the contents of the array OpenCode passed in (never swap in a
      // new array), with the module's whole composition as its single entry.
      system.splice(0, system.length, reply.system);
      composed.set(system, reply.system);
      if (request.ready) material.managed(sessionID, request);
    } catch {
      material.rejectedSystem(sessionID, request);
      throw systemRefusal();
    }
  }

  // The never-executed result of a call blocked before it ran, naming why. OpenCode
  // stores the error text on the call's tool part, where the module reads it back.
  function notExecuted(reason) {
    const error = new Error(`${NOT_EXECUTED}: ${reason}`);
    error.code = NOT_EXECUTED;
    error.reason = reason;
    return error;
  }

  function refuse(cause) {
    const error = failure(MARKER);
    error.retryable = true;
    error.reason = REFUSAL_REASON;
    error.detail = typeof cause?.code === "string" ? cause.code : "threw";
    report({ code: "THALAMUS_SHIM_REFUSED", reason: REFUSAL_REASON, detail: error.detail });
    return error;
  }

  async function windowRun(settings, sessionID, messages, state, refusal) {
    try {
      if (!state.connection) {
        const directory = stateDirectory ?? settings?.stateDirectory;
        state.persistence = directory ? persistence(directory, sessionID) : null;
        const saved = await state.persistence?.load();
        const controls = [];
        state.pendingMessages ??= new Map();
        state.newEvents ??= new Map();
        state.queuedEvents = new Set();
        state.durableReceipts = [];
        state.durableSteers = [];
        state.durableNativeStages = new Set();
        state.durableWithdrawals = new Set();
        state.enqueue = (batch = {}, refusal = null, step = false) => {
          if (!state.window) return;
          const durable = new Set(state.durableReceipts.map((receipt) => receipt.id));
          const durableSteers = new Set(state.durableSteers.map((receipt) => receipt.id));
          const uncommittedNative = new Set(state.window.steerReceipts.filter((receipt) => !durableSteers.has(receipt.id)).map((receipt) => receipt.mid));
          const native = new Set(state.window.stagedSteers.map((steer) => steer.id));
          const withdrawingNative = new Set(state.window.nativeWithdrawals.map((withdrawal) => withdrawal.id));
          const staged = state.window.staged.filter((id) => !native.has(id) || state.durableNativeStages.has(id));
          const withdrawn = state.window.withdrawn.filter((id) => !withdrawingNative.has(id) || state.durableWithdrawals.has(id));
          const evidence = (steps) => steps.map((step) => stampRender(step, { ...step,
            staged: (step.staged ?? []).filter((id) => !native.has(id) || state.durableNativeStages.has(id)),
            steers: (step.steers ?? []).filter((id) => durableSteers.has(id)),
            landings: (step.landings ?? []).filter((receipt) => durable.has(receipt.id)) }));
          const control = { included_through_mid: null, staged,
            steers: [...durableSteers], landings: state.durableReceipts, withdrawn, passed: state.window.passed };
          const extra = staged.length || durableSteers.size || state.durableReceipts.length || withdrawn.length || control.passed.length ? [control] : [];
          const live = () => state.live ? [{ mid: state.live.info.id, live: true, message: state.live, tags: [] }] : [];
          const replay = () => {
            const input = state.window.replay();
            const messages = new Map(input.messages.map((m) => [m.mid, m]));
            const queued = !state.captureFirst || state.reported ? [...state.pendingMessages.values()].filter((message) => !messages.has(message.mid)).sort(hostOrder) : [];
            for (const message of queued) messages.set(message.mid, message);
            return { lineage: state.window.lineage,
              messages: [...messages.values()].filter((message) => !uncommittedNative.has(message.mid)).concat(live()),
              steps: [...evidence(input.steps), ...extra], ...(refusal ? { refusal } : {}) };
          };
          const messages = [...(batch.messages ?? [])];
          // Enqueue only newly finished events. The asynchronous retry drain can
          // inspect unacknowledged entries without making each event scan them.
          // Ordinals follow OpenCode's order, and an event names one message without the
          // host messages before it. A head carries on history OpenCode held before the
          // module served it, so until a step's batch has reported OpenCode's array from
          // this process, event-learned messages wait and that batch carries them, in order
          // behind everything before them. `reported` is set only by the step's own enqueue:
          // the hook awaits rides, cuts and landing saves between capturing the array and
          // enqueuing its batch, and an event enqueued in that gap must still wait.
          if (step) state.reported = true;
          const fresh = [];
          if (!state.captureFirst || state.reported) {
            for (const [mid, entry] of state.newEvents) {
              cost?.eventCandidates?.increment();
              if (!state.queuedEvents.has(mid)) { fresh.push(entry); state.queuedEvents.add(mid); }
            }
            state.newEvents.clear();
          }
          for (const entry of fresh.sort(hostOrder)) messages.push(entry);
          state.connection.enqueue({ lineage: state.window.lineage, messages: messages.filter((message) => !uncommittedNative.has(message.mid)).concat(live()),
            steps: [...evidence(batch.steps ?? []), ...extra], ...(refusal ? { refusal } : {}), replay });
        };
        const push = (change) => {
          if (state.deleted) return;
            try {
              if (Number.isSafeInteger(change.seq)) {
                if (state.controlSeq !== undefined && change.seq < state.controlSeq) return;
                state.controlSeq = change.seq;
              }
              rides.observe(sessionID, change);
             if (Object.hasOwn(change, "limits")) state.limits = runLimitsOf(change.limits);
              if (Object.hasOwn(change, "refusal")) state.refusal = change.refusal;
              if (Object.hasOwn(change, "ceiling")) state.ceiling = change.ceiling;
               if (Object.hasOwn(change, "step_budget_ms")) state.stepBudget = change.step_budget_ms;
               if (Object.hasOwn(change, "cut_ready")) state.cutReady = change.cut_ready === true;
              if (Object.hasOwn(change, "native_run_ids")) state.nativeRunIds = change.native_run_ids === true;
              if (Object.hasOwn(change, "capture_first")) state.captureFirst = change.capture_first === true;
              if (Object.hasOwn(change, "view_pending")) state.viewPending = change.view_pending === true;
              if (Object.hasOwn(change, "native_unlimited")) state.serverUnlimited = change.native_unlimited === true;
             if (change.reason === "message_too_large") state.refusal = { reason: change.reason };
            if (change.reopen) { state.reopen = true; return; }
            if (state.window) {
              if (change.lineage && change.lineage !== state.window.lineage) {
                state.pendingMessages.clear(); state.newEvents.clear(); state.queuedEvents.clear(); state.live = null; state.observed = null;
              }
              state.window.push(change, { stage: false });
              const retained = new Set(state.window.receipts.map((receipt) => receipt.id));
              state.durableReceipts = state.durableReceipts.filter((receipt) => retained.has(receipt.id));
              const retainedSteers = new Set(state.window.steerReceipts.map((receipt) => receipt.id));
              state.durableSteers = state.durableSteers.filter((receipt) => retainedSteers.has(receipt.id));
            }
            else controls.push(change);
            if (state.window && (Array.isArray(change.pending_landings) || Array.isArray(change.pending_steers) || Array.isArray(change.withdrawals))) {
              const incoming = state.window.desiredLandings;
              const fingerprint = JSON.stringify([incoming.map((landing) => landing.id), state.window.stagedSteers, state.window.nativeWithdrawals]);
              if (state.persistence && fingerprint !== state.stageFingerprint) {
                state.stageFingerprint = fingerprint;
                const nativeIds = state.window.stagedSteers.map((steer) => steer.id);
                const withdrawals = state.window.nativeWithdrawals.map((withdrawal) => withdrawal.id);
                state.stageSaving = state.persistence.save(state.window.snapshot()).then(() => {
                  state.window.activateLandings(incoming);
                  state.durableNativeStages = new Set(nativeIds);
                  state.durableWithdrawals = new Set(withdrawals);
                  state.enqueue();
                }).catch((error) => { state.error = error; });
              } else if (!state.persistence && (incoming.length || state.window.stagedSteers.length || state.window.nativeWithdrawals.length)) throw failure("landing_state_unavailable");
              else state.enqueue();
            }
          } catch (error) { state.error = error; }
        };
        state.push = push;
        state.connection = connect(settings, sessionID, { push, acknowledge: (reply) => {
          try {
            for (const assigned of [...(reply.assigned ?? []), ...(reply.acknowledged_proofs ?? []).map((proof) => proof.entry).filter(Boolean)]) { state.pendingMessages.delete(assigned.mid); state.queuedEvents.delete(assigned.mid); }
            state.window?.acknowledge(reply);
            if (Number.isSafeInteger(reply.seq)) state.controlSeq = Math.max(state.controlSeq ?? 0, reply.seq);
            if (reply.acknowledged_proofs?.length || reply.acknowledged_withdrawals?.length) {
              const retained = new Set(state.window.receipts.map((receipt) => receipt.id));
              state.durableReceipts = state.durableReceipts.filter((receipt) => retained.has(receipt.id));
              const steers = new Set(state.window.steerReceipts.map((receipt) => receipt.id));
              state.durableSteers = state.durableSteers.filter((receipt) => steers.has(receipt.id));
              for (const id of [...(reply.acknowledged_proofs ?? []).map((proof) => proof.id), ...(reply.acknowledged_withdrawals ?? [])]) {
                state.durableNativeStages.delete(id); state.durableWithdrawals.delete(id);
              }
              // Retire proof metadata without losing edits already sent to the
              // model. This off-hook sidecar remains authoritative after a crash.
              state.ackSaving = state.persistence?.saveLanding(state.window.landingState).catch((error) => { state.error = error; });
            }
          } catch (error) { state.error = error; }
         }, cost });
        const initialize = (initial) => {
            state.controlSeq = Math.max(state.controlSeq ?? 0, initial.seq ?? 0);
            if (initial.limits != null && state.limits === null) state.limits = runLimitsOf(initial.limits);
            state.nativeRunIds ??= initial.native_run_ids === true;
            state.serverUnlimited ??= initial.native_unlimited === true;
            state.captureFirst = initial.capture_first === true;
            state.reported = false;
            state.recoverBudget = true;
            state.durableReceipts = [...(initial.landing_receipts ?? [])];
            state.durableSteers = [...(initial.steer_receipts ?? [])];
            state.durableNativeStages = new Set((initial.staged_steers ?? []).map((steer) => steer.id));
           state.window = createWindow({ initial, numberParts, cleanModelText, exposeModelText, cost,
            persist: (value) => {
              // Control changes are saved asynchronously; a save failure refuses
              // the next send rather than silently losing the restart view.
              void state.persistence?.save(value).catch((error) => { state.error = error; });
             }, resync: (value) => state.connection.resync(value), synchronize: typeof state.connection.synchronize === "function" ? () => {
               cost?.awaitedInHook?.increment();
               return within(state.connection.synchronize(), now() + budgetMs, now);
             } : undefined,
          });
        };
        if (saved) initialize(saved);
        state.markerSent = Array.isArray(messages);
        state.opening = Promise.resolve(state.connection.open(windowMarker(messages))).then((reply) => {
          if (state.deleted) return;
          if (!state.window) initialize(reply);
          push({ ...reply, capture_steps: reply.capture_steps === true });
          for (const change of controls.splice(0)) push(change);
          if (!saved && state.persistence) return state.stageSaving ?? state.persistence.save(state.window.snapshot());
        }).catch((error) => { state.error = error; });
        // The first step waits for the initial open reply, once per plugin process,
        // saved view or not: it carries the runner's digests of what the model saw of
        // each window message, which the first step compares with OpenCode's current
        // copies before any model call. It also brings the limits and
        // the diagnostic capture key a saved view may lack.
        await state.opening;
      }
      // An open from the chat hook had no window to name its marker. The first transform
      // sends it with a second open, before any model step: a head's Setup waits for it.
      if (Array.isArray(messages) && !state.markerSent) {
        state.markerSent = true;
        await state.opening;
        await state.connection.open(windowMarker(messages), true).then((reply) => { state.viewPending = reply.view_pending === true; state.window.push(reply); });
      }
      if (state.reopen) {
        state.reopen = false;
        await state.connection.open().then((reply) => { state.viewPending = reply.view_pending === true; state.window.push(reply); });
      }
       if (state.error) throw state.error;
        if (!state.window) throw failure("invalid_reply");
        if (messages === null) { state.enqueue(); return; }
         if (state.refusal) throw failure(state.refusal.reason);
         const transient = takeTransientParts(messages);
         // Diagnostic builds distinguish the host's actual hook input from the
         // window after a ride or native-cut installation changes this array.
         const nativeMids = state.window.captureSteps ? messages.map((message) => message?.info?.id ?? null) : null;
         if (!refusal) await state.window.before(messages, (model) => rides.before({ settings, sessionID, model, push: (change) => state.window.push(change) }));
          let cutDeclined = false;
          if (!refusal && state.cutReady && state.connection.pendingRenders) {
            // An older render is not durable yet: decline without waiting. This
            // step renders the old line, whose report stales the preparation;
            // after prompt acknowledgement the next preparation can cut.
            cutDeclined = true;
          } else if (!refusal && state.cutReady) {
           cost?.awaitedInHook?.increment();
           const begun = performance.now();
           const cut = await state.connection.cut();
            report({ code: "THALAMUS_CUT_WAIT", ms: performance.now() - begun, activated: !!cut.lineage, ...(cut.reason ? { reason: cut.reason } : {}) });
           if (cut.lineage) {
             // The reply carries the new line's whole state. Install it before the cut
             // messages, as the watch would: the watch reports the same state separately
             // and can arrive after this step renders.
             const { native_pair: _pair, ...change } = cut;
             state.push(change);
             if (state.error) throw state.error;
             state.window.installCut(messages, cut);
           }
         }
         let batch = refusal ? { lineage: state.window.lineage, messages: [], steps: [], refusal } : state.window.step(messages, (frame) => stepBudget(state, frame));
         restoreTransientParts(messages, transient);
          if (nativeMids) for (const step of batch.steps ?? []) if (step.model_input) step.model_input.native_mids = nativeMids;
         if (cutDeclined) for (const step of batch.steps ?? []) step.cut_declined = true;
        if (batch.landing_changed) {
          // A landing changes replayed history. Persist that view before returning
          // the request, so a restart cannot deliver both sides of a dedupe swap.
          if (!state.persistence) throw failure("landing_state_unavailable");
          await state.persistence.saveLanding(state.window.landingState);
          state.durableReceipts = [...state.window.receipts];
          state.durableSteers = [...state.window.steerReceipts];
        }
        state.enqueue(batch, refusal, !refusal);
        if (!refusal && state.viewPending) {
          // A head moved in with its history already written holds none of it in the
          // runner's store until this step's batch reports OpenCode's array, so the view
          // its Setup named can't be rendered yet: its edits name messages not stored.
          // The open said so (`view_pending`). Send this step's batch, open again, and
          // render the view now, so the unreduced window never reaches the model.
          cost?.awaitedInHook?.increment();
          await within(state.connection.synchronize(), now() + VIEW_PENDING_WAIT_MS, now);
          if (state.error) throw state.error;
          if (state.viewPending) throw failure("view_due_unapplied");
          batch = state.window.refresh(messages);
          state.enqueue(batch);
        }
        const policy = state.ceiling?.policy ?? state.ceiling;
        if (!refusal && policy && Number.isFinite(state.contextWindow) && batch.estimate >= state.contextWindow * policy.at_share) {
          cost?.awaitedInHook?.increment();
          const reply = await state.connection.hold(batch.estimate, Math.min(MAX_STEP_BUDGET_MS, state.stepBudget ?? STEP_BUDGET_MS));
          if (reply.ceiling || reply.accepted === false) throw failure(reply.reason ?? "context_ceiling");
          if (reply.view) {
            state.window.push({ view: reply.view });
            // The held request has not gone out. Render its new view now; it is
            // an exceptional ceiling boundary, not a steady-state prefix render.
            // A ceiling refresh renders again even without new messages; retain
            // that render's confirmation instead of reducing it to a replay.
            state.enqueue(state.window.refresh(messages));
          }
        }
       if (refusal) throw failure(refusal.detail);
    } catch (cause) { throw refuse(refusal ? failure(refusal.detail) : cause); }
  }

  return {
    // OpenCode's model id is unique only within the assistant message. The durable
    // tool part id names the call even when a provider reuses its model id later.
    callKey(sessionID, callID) {
      const parts = sessions.get(sessionID)?.observed?.parts ?? [];
      const matches = parts.filter((part) => part.type === "tool" && part.callID === callID);
      if (matches.length !== 1 || typeof matches[0].id !== "string" || !/^[\x21-\x7e]{1,256}$/.test(matches[0].id)) {
        throw failure("tool_part_not_found");
      }
      return matches[0].id;
    },
    message(settings, input, output) {
      const sessionID = input?.sessionID;
      const info = output?.message;
      if (typeof sessionID !== "string" || info?.role !== "user" || !Array.isArray(output?.parts)) return;
      let state = sessions.get(sessionID);
      if (!state) {
        state = { view: null, limits: null, tail: Promise.resolve() };
        sessions.set(sessionID, state);
      }
      state.pendingMessages ??= new Map();
      state.newEvents ??= new Map();
      state.users ??= new Map();
      // OpenCode announces user info before saving its parts. The chat hook names
      // the complete part set, so noReply inputs can finish without a model step
      // and without freezing a partial user message after its first part event.
      state.users.set(info.id, { info, expected: new Set(output.parts.map((part) => part.id)), parts: new Map(), announced: false });
      if (connect) {
        const opened = state.tail.then(() => windowRun(settings, sessionID, null, state, null));
        state.tail = opened.catch((error) => { state.error = error; });
      }
    },
    // A message the person typed into the host passes the session's pre_user hooks
    // before OpenCode stores it, so OpenCode's own store holds the result and the hooks
    // run once. The runner's own prompts carry an id it reserved and passed them
    // already. Block n is the n-th text part the person wrote; other parts are left as
    // they are. Any failure leaves the message as typed, except a hook planned
    // `refuse`, which refuses the message.
    async preUser(settings, input, output) {
      const info = output?.message;
      if (typeof input?.sessionID !== "string" || info?.role !== "user" || !Array.isArray(output?.parts)) return;
      if (typeof info.id === "string" && info.id.includes(RUNNER_INPUT_MARK)) return;
      const parts = output.parts.filter((part) => part?.type === "text" && !part.synthetic && !part.ignored && typeof part.text === "string");
      if (!parts.length) return;
      const request = { ...windowEnvelope(input.sessionID), blocks: parts.map((part) => part.text), deadline_ms: PRE_USER_DEADLINE_MS };
      let reply;
      try {
        reply = await shimExchange(settings, "/bridge/v4/shim/pre_user", request, JSON.stringify(request), now() + PRE_USER_DEADLINE_MS + 1_000, now);
      } catch {
        return;
      }
      if (reply?.refused === "pre_user_unavailable") throw failure("pre_user_unavailable");
      const blocks = reply?.blocks;
      if (!Array.isArray(blocks) || blocks.length !== parts.length || !blocks.every((block) => typeof block === "string")) return;
      parts.forEach((part, index) => { part.text = blocks[index]; });
    },
    cacheParams: (input, output) => rides.params(input, output),
    // The system hook can precede /bridge/v2/admit's reply. Retain its system
    // array without changing it until messages.transform confirms runner ownership.
    capture(input, output) { material.system(input?.sessionID, output, input?.model); },
    async system(settings, input, output) {
      const request = material.system(input?.sessionID, output, input?.model);
      if (!request?.manage) return;
      await compose(settings, input.sessionID, request);
    },
    params(input, output) {
      if (material.consumeTitle(input)) return;
      const request = material.request(input);
      if (!request?.managed || request.system.length !== 1 ||
          !composed.has(request.system) || request.system[0] !== composed.get(request.system)) throw systemRefusal();
      // The session's output cap, never above what OpenCode itself set (the model's
      // own maximum), so a model with a lower maximum is never asked for more.
      const session = sessions.get(input?.sessionID);
      const cap = session?.nativeUnlimited ? undefined : session?.limits?.maxOutputTokens;
      if (cap !== undefined && output && typeof output === "object") {
        const own = output.maxOutputTokens;
        output.maxOutputTokens = Number.isSafeInteger(own) && own > 0 ? Math.min(cap, own) : cap;
      }
      return true;
    },
    // The runner defines `name` on this host (its own submit_result).
    runnerTool(name) { runnerTools.add(name); },
    // A tool call refused before it executes, with the never-executed result: every
    // call after the step's counted submit_result, and every call of the run's last
    // allowed step except a submit_result, which ends the run as submit_result always
    // does (llm-runner 9.4: neither is max_steps).
    toolRefusal(sessionID, tool) {
      const state = sessions.get(sessionID);
      if (state?.submitted) return notExecuted(SKIPPED_AFTER_SUBMIT);
      if (state && tool === SUBMIT_RESULT_TOOL && runnerTools.has(SUBMIT_RESULT_TOOL)) {
        state.submitted = true;
        return null;
      }
      if ((state?.connection ? state.stepFinal : state?.limits?.finalStep) !== true) return null;
      return notExecuted("max_steps");
    },
    // Rewrites `messages` (the host's array) in place for this model step, or throws
    // the model-send refusal.
    step(settings, sessionID, messages, refusal = null) {
      const taken = material.rotate(sessionID);
      material.claim(sessionID, taken, messages);
      let state = sessions.get(sessionID);
      if (!state) {
        state = { view: null, limits: null, tail: Promise.resolve() };
        sessions.set(sessionID, state);
      }
      const result = state.tail.then(async () => {
        // The previous step counted a submit_result: that step ended the run, and the
        // module ends it once the host reports the step finished. Its next model step
        // is refused; a newer run's own prompt starts afresh.
        if (state.submitted) {
          const last = messages.at(-1)?.info;
          if (last?.role === "assistant" || nativeRunKind(last?.id) === "join") throw refuse(failure("submitted"));
          state.submitted = false;
        }
        await windowRun(settings, sessionID, messages, state, refusal);
        const request = material.deferred(sessionID, taken);
        if (request) {
          if (!composed.has(request.system)) await compose(settings, sessionID, request, true);
          material.managed(sessionID, request);
        }
      }).catch((error) => { material.failed(sessionID, taken); throw error; });
      state.tail = result.catch(() => {});
      return result;
    },
    // Deletion releases the connection, cached render and durable restart view.
    forget(sessionID) {
      const state = sessions.get(sessionID);
      if (state) {
        state.deleted = true;
        state.window?.dispose();
        state.connection?.close();
        state.events?.close();
        void state.persistence?.remove().catch((error) => report({ code: "THALAMUS_SHIM_PERSIST_FAILED", detail: error.code }));
      }
      sessions.delete(sessionID);
      rides.forget(sessionID);
      material.forget(sessionID);
    },
    // Idle is not a transcript boundary: the next turn reuses its rendered
    // prefix. Deletion alone releases the window and its persisted view.
    event(event, sessionID, managed = true) {
      const type = event?.type;
      if (type === "session.deleted") this.forget(sessionID);
      if (type === "message.removed" || type === "message.part.removed") {
        // OpenCode v1.18.35 dispatches event hooks with void, not await:
        // https://github.com/anomalyco/opencode/blob/v1.18.35/packages/opencode/src/plugin/index.ts
        // Keep repair on the ordered window queue, outside this event callback.
        const state = sessions.get(sessionID);
        const mid = event?.properties?.messageID;
        const relevant = typeof mid === "string" && (state?.window?.remove(mid) || state?.pendingMessages?.has(mid) || state?.observed?.info?.id === mid || state?.lastObservedMid === mid || state?.users?.has(mid));
        if (managed && state?.window && relevant && state.connection?.synchronize) {
          state.removalEpoch = (state.removalEpoch ?? 0) + 1;
          state.connection.resync({ lineage: state.window.lineage, reason: "native_removed", native: true, messages: [] });
          synchronizeRemoval(state);
        }
        if (type === "message.removed" && state?.lastObservedMid === mid) state.lastObservedMid = null;
      }
      const info = event?.properties?.info;
      const part = event?.properties?.part;
      let state = sessions.get(sessionID);
      if (!state && type === "message.updated" && info?.role === "assistant") {
        // The assistant's first info event precedes the transform, whose input
        // contains only older history. Keep that one active message for tool events.
        state = { view: null, limits: null, tail: Promise.resolve() };
        sessions.set(sessionID, state);
      }
      if (!state || state.deleted) return;
      const user = state.users?.get(info?.id ?? part?.messageID);
      if (user) {
        if (type === "message.updated" && info?.role === "user") { user.info = info; user.announced = true; }
        if (type === "message.part.updated" && user.expected.has(part?.id)) user.parts.set(part.id, part);
        if (user.announced && user.parts.size === user.expected.size) {
          state.users.delete(user.info.id);
          state.pendingMessages.set(user.info.id, { mid: user.info.id,
            message: { info: user.info, parts: [...user.expected].map((id) => user.parts.get(id)) }, tags: [] });
          state.newEvents.set(user.info.id, state.pendingMessages.get(user.info.id));
          state.enqueue?.();
        }
      }
      if (managed && postEvents && ["message.updated", "message.part.updated", "message.part.delta"].includes(type)) {
        state.events ??= createEvents({ cost, post: (body) => postEvents(sessionID, body), recover: () => {
          if (state.observed && typeof state.observed.info.time?.completed !== "number") {
            state.live = { info: state.observed.info, parts: state.observed.parts.map((part) => ({ ...part })), _live_source: state.events.source() };
          }
          state.enqueue?.();
          if (!state.observed) return [];
          return [{ type: "message.updated", properties: { info: state.observed.info } },
            ...state.observed.parts.filter((part) => ["text", "reasoning"].includes(part.type)).map((part) => ({ type: "message.part.updated", properties: { part: { ...part } } }))];
        } });
        state.events.push(event);
      }
      if (type === "message.updated" && info?.role === "assistant") {
        // A terminal answer may never enter a transform array. Keep only its ID
        // across a lineage reopen so its later deletion still repairs history.
        state.lastObservedMid = info.id;
        if (state.observed?.info.id !== info.id) { state.observed = { info, parts: [] }; state.live = null; }
        else state.observed.info = info;
        if ((typeof info.time?.completed === "number" || info.error) && state.window) {
          state.live = null;
          // The final answer never reaches another transform. Request an exact
          // host read, since event delivery can race the last tool-part update.
          const final = { mid: info.id, point_read: true, message: { info, parts: [] }, tags: [], tag_rendered: state.window.renderTags };
          const queueFinal = () => {
            if (state.deleted) return;
            state.pendingMessages.set(info.id, final);
            state.newEvents.set(info.id, final);
            state.enqueue();
          };
          // The module ends a message's live display once it stores the message, and
          // drops live text that arrives after that. A short last answer's text can
          // still be in the event queue's batching delay, so flush those events
          // first. After one second the answer is queued anyway, even if they have
          // not been posted: its text then reaches readers from the transcript.
          if (state.events) void state.events.flush().then(queueFinal);
          else queueFinal();
        }
      } else if (type === "message.part.updated" && state.observed?.info.id === part?.messageID) {
        const at = state.observed.parts.findIndex((p) => p.id === part.id);
        if (at < 0) state.observed.parts.push(part);
        else state.observed.parts[at] = part;
        if (part.type === "tool" && part.state?.status !== "pending") {
          state.live = { info: state.observed.info, parts: state.observed.parts.filter((p) => p.type === "tool").map((p) => ({ id: p.id, type: p.type, callID: p.callID, tool: p.tool, state: p.state })) };
          state.enqueue?.();
        }
      } else if (type === "message.part.delta" && state.observed?.info.id === event?.properties?.messageID) {
        const props = event.properties;
        const part = state.observed.parts.find((p) => p.id === props.partID);
        if (part && typeof part[props.field] === "string") part[props.field] += props.delta;
      }
    },
    toolDenied(input) {
      const state = sessions.get(input?.sessionID);
      if (state?.observed) state.events?.push({ type: "tool.denied", properties: { messageID: state.observed.info.id, callID: input.callID } });
    },
    // Whether the session's newest tool gate record lets it run a real tool now. Only
    // the open window connection holds a record; none is ever restored from disk.
    toolGate(sessionID) {
      const state = sessions.get(sessionID);
      return !!state && !state.deleted && state.connection?.toolGate?.(sessionID) === true;
    },
    cached: (sessionID) => sessions.get(sessionID)?.window?.view ?? sessions.get(sessionID)?.view ?? null,
    settled: async (sessionID) => {
      const state = sessions.get(sessionID);
      await state?.opening;
      await state?.stageSaving;
      await state?.ackSaving;
      await state?.persistence?.flush();
      if (state?.error) throw state.error;
    },
  };
}
