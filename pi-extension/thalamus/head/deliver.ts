import { createWindow, counted, registerWindow } from "./window.ts";
import type { Handoff, Head, WindowOptions } from "./window.ts";
import type { HeadSession } from "./bootstrap.ts";
import type { EntryReader } from "./step.ts";
import type { AnyHook, ExtensionAPI, ExtensionContext, SessionManager } from "../host.ts";
import type { DeliveryRequest, LandedBody, Push, WindowState } from "../wire.ts";

// One delivery the module offered, and how far it has come: offered, being claimed,
// handed to Pi, stored (walked), counted into a model request (included), its landing
// reported (confirmed), or taken back (withdrawn, cleared).
type Offer = {
  push: Push & { request: DeliveryRequest };
  status: "offered" | "claiming" | "handed" | "withdrawn" | "cleared" | "walked" | "included" | "confirmed";
  anchor?: string | null;
  entry?: string;
  through?: string | null;
};
// Claims a delivery at the module, which answers whether this claim won (`handed`) or a
// withdrawal did (`withdrawn`).
export type Claim = (claim: { id: string; request: DeliveryRequest }) => Promise<string | undefined>;
export type DeliveryOptions = {
  pi: Pick<ExtensionAPI, "sendMessage" | "sendUserMessage">;
  handoff: Claim;
  confirmPush: (landed: LandedBody) => Promise<unknown>;
  onError?: (error: unknown) => void;
};
// The parts of an extension context the deliveries read.
type DeliveryContext = Pick<ExtensionContext, "isIdle" | "sessionManager">;
// The parts of a session manager the deliveries read.
type LeafReader = EntryReader & Pick<SessionManager, "getLeafEntry">;

// The module arbitrates withdrawals before Pi sees a message. A handed claim
// must never be retried as another Pi send, even if the subsequent send throws.
// handoff({id, request}) commits the module's atomic winner and returns "handed"
// or "withdrawn" (possibly asynchronously); it is not a landing confirmation.
// confirmPush({id, entry_id, step: {included_through_mid}}) publishes step landing
// evidence, and may retry. Stopping Pi's turn is the module's, over Pi's RPC pipe.
export function createDeliveries({ pi, handoff, confirmPush, onError = () => {} }: DeliveryOptions) {
  const offers = new Map<string, Offer>();
  const pending: Offer[] = [];
  const landed: Offer[] = [];
  const matched = new Set<string>();
  let ctx: DeliveryContext | undefined;
  let running: boolean | undefined;
  let idleStart: Offer | undefined;
  let closed = false;
  let work: Promise<void> = Promise.resolve();

  function schedule() {
    work = work.then(pump).catch(onError);
    return work;
  }

  async function pump() {
    if (closed || !ctx) return;
    for (const item of offers.values()) {
      // sendUserMessage returns before async input hooks enqueue the message.
      // Keep at most one unwalked send so a later send's input hooks cannot overtake it.
      if (closed || idleStart || pending.length) break;
      if (item.status !== "offered") continue;
      const { id, request } = item.push;
      // Only the steer FIFO is used during a run. A queued next-turn send stays
      // withdrawable at the module until settled, then starts its own idle run.
      if (running && request.class !== "steer") continue;
      // A steer never starts a run: it waits for one. If the run it was meant for ended,
      // the module takes it back and the offer is withdrawn.
      if (!running && request.class === "steer") continue;
      const mode = running ? { deliverAs: "steer" as const } : undefined;
      item.status = "claiming";
      let winner;
      try { winner = await handoff({ id, request }); }
      catch (error) { item.status = "offered"; throw error; }
      if (winner === "withdrawn") { item.status = "withdrawn"; continue; }
      if (winner !== "handed") throw new Error("invalid_handoff_decision");
      item.status = "handed";
      if (closed) return;
      item.anchor = countedLeaf(ctx!.sessionManager);
      pending.push(item);
      if (!running) idleStart = item;
      running = true;
      // Pi's extension API returns void, not a promise for completion of a run.
      // Catch asynchronous failures too, without waiting inside a Pi hook.
      try {
        // Text rendered from a plan template is stored as Pi's own extension message,
        // named by the template, which Pi sends to the model as user text.
        // Pi declares both sends as returning nothing; a promise from one is caught all the same.
        const sent = (request.template
          ? pi.sendMessage({ customType: templateType(request.template), content: request.text, display: true },
            mode ?? { triggerTurn: true })
          : mode ? pi.sendUserMessage(request.text, mode) : pi.sendUserMessage(request.text)) as unknown as Promise<unknown> | undefined;
        if (sent?.then) sent.catch(onError);
      } catch (error) { onError(error); }
    }
    for (const item of landed) {
      if (closed) return;
      if (item.status !== "included") continue;
      await confirmPush({ id: item.push.id, entry_id: item.entry!,
        step: { included_through_mid: item.through as string | null } });
      item.status = "confirmed";
    }
    while (landed[0]?.status === "confirmed") landed.shift();
  }

  return {
    // A watch row is a full snapshot. Losing an unclaimed offer is a withdrawal;
    // an in-flight claim is resolved only by the module's atomic decision.
    watch(state: WindowState, context: DeliveryContext) {
      ctx = context;
      running ??= !ctx.isIdle();
      // Deliveries a stop cleared from Pi's queue were handed and never stored: Pi won't
      // store them, and the module records them as not delivered. Nothing waits on them.
      for (const id of state.cleared ?? []) {
        const index = pending.findIndex((item) => item.push.id === id);
        if (index === -1) continue;
        const [item] = pending.splice(index, 1);
        item.status = "cleared";
        if (idleStart === item) idleStart = undefined;
      }
      const pushes = state.pushes ?? [];
      const ids = new Set(pushes.map((push) => push.id));
      for (const item of offers.values()) {
        if (item.status === "offered" && !ids.has(item.push.id)) item.status = "withdrawn";
      }
      for (const push of pushes) {
        if (offers.has(push.id)) continue;
        // Only deliveries are offered here. A stop an older module left in the row is
        // not for this extension: the module stops Pi's turns itself.
        if (push.kind !== "deliver") continue;
        if (push.request?.delivery_id !== push.id ||
            !["steer", "queue"].includes(push.request.class) || typeof push.request.text !== "string" ||
            (push.request.template !== undefined && (typeof push.request.template !== "string" || !push.request.template))) {
          throw new Error("invalid_delivery_push");
        }
        offers.set(push.id, { push: push as Offer["push"], status: "offered" });
      }
      return schedule();
    },
    started(context: DeliveryContext) { ctx = context; running = true; },
    settled(context: DeliveryContext) { ctx = context; running = false; return schedule(); },
    walk({ entries, reason }: Handoff, manager: LeafReader, step: boolean) {
      // Window results are persisted Pi entries, in branch order. Never key this
      // matcher by text: two identical prompts are two distinct FIFO slots.
      // Pi 1.4.0's pi-agent-core/dist/agent.js:66-81 drains FIFO prefixes;
      // dist/agent-loop.js:121-125 emits each selected message in order.
      // pi-coding-agent/dist/core/agent-session.js:751-770 then journals each
      // user message after its message_end handlers, before the context walk.
      const positions = new Map(entries.map((entry, index) => [entry.id, index]));
      for (const [index, entry] of entries.entries()) {
        if (matched.has(entry.id) || !pending.length) continue;
        const item = pending[0];
        // A template send lands as its extension message, any other as a user message.
        const template = item.push.request.template;
        const lands = template
          ? entry.type === "custom_message" && entry.customType === templateType(template)
          : (entry as { message?: { role?: string } }).message?.role === "user";
        if (!lands) continue;
        if ((positions.get(item.anchor as string) ?? -1) >= index) continue;
        pending.shift();
        matched.add(entry.id);
        item.entry = entry.id;
        item.status = "walked";
        landed.push(item);
      }
      if (step) {
        const through = countedLeaf(manager);
        for (const item of landed) {
          if (item.status !== "walked") continue;
          if (reason && !positions.has(item.entry!)) continue;
          item.through = through;
          item.status = "included";
          if (idleStart === item) idleStart = undefined;
        }
      }
      schedule();
    },
    flush: () => work,
    close() { closed = true; },
  };
}

// The custom message type a template send is stored under.
function templateType(template: string) {
  return `cortexkit:${template}`;
}

function countedLeaf(manager: LeafReader) {
  let entry = manager.getLeafEntry();
  while (entry && !counted(entry)) entry = manager.getEntry(entry.parentId!);
  return entry?.id ?? null;
}

// Reuse the window's persisted-entry walk and shared queue, including replay and
// backpressure. The callbacks translate landing evidence to the module protocol.
export function createDeliveryWindow({ pi, handoff, confirmPush, onError, ...options }: DeliveryOptions & WindowOptions) {
  const window = createWindow(options);
  const deliveries = createDeliveries({ pi, handoff, confirmPush, onError });
  const close = window.queue.close;
  window.queue.close = () => { deliveries.close(); close(); };
  return {
    ...window,
    deliveries,
    context(event: unknown, manager: LeafReader) {
      const result = window.context(event, manager);
      deliveries.walk(result, manager, true);
      return result;
    },
    turnEnd(event: unknown, manager: LeafReader) {
      const result = window.turnEnd(event, manager);
      deliveries.walk(result, manager, false);
      return result;
    },
  };
}

// subscribe({sessionID, connection, initial}, receive) installs the session's
// watch listener and returns an unsubscribe function. Production composition
// supplies that listener and the three module callbacks to create().
export type DeliveryWindow = ReturnType<typeof createDeliveryWindow>;

export function registerDeliveries(pi: ExtensionAPI, { head, create, subscribe, onError = () => {} }: {
  head: Head;
  create: (session: HeadSession & { pi: ExtensionAPI; sessionID: string }) => DeliveryWindow;
  subscribe: (session: HeadSession & { sessionID: string }, receive: (state: WindowState) => Promise<void>) => () => void;
  onError?: (error: unknown) => void;
}) {
  const sessions = new Map<string, { connection: HeadSession["connection"]; window: DeliveryWindow; ctx: ExtensionContext }>();
  let context: ExtensionContext;
  function active(ctx: ExtensionContext) {
    const sessionID = ctx.sessionManager.getSessionId();
    const session = head.session(sessionID);
    const old = sessions.get(sessionID);
    if (old && old.connection !== session?.connection) {
      old.window.queue.close();
      sessions.delete(sessionID);
    }
    if (!session) return undefined;
    if (!sessions.has(sessionID)) {
      const window = create({ pi, sessionID, ...session });
      const record = { connection: session.connection, window, ctx };
      sessions.set(sessionID, record);
      const receive = (state: WindowState) => window.deliveries.watch(state, record.ctx).catch(onError);
      const unsubscribe = subscribe({ sessionID, ...session }, receive);
      const close = window.queue.close;
      let closed = false;
      window.queue.close = () => {
        if (closed) return;
        closed = true;
        unsubscribe();
        close();
      };
      receive(session.initial);
    }
    const record = sessions.get(sessionID)!;
    record.ctx = ctx;
    return record.window;
  }
  // A session's window and watch are made when it attaches (`attached`, which compose.ts
  // calls once per attach), or else at the first of these hooks that finds it attached.
  for (const name of ["context", "turn_end", "agent_start", "message_start", "message_end", "session_tree"]) {
    (pi.on as AnyHook)(name, (_event, ctx) => { context = ctx; active(ctx); });
  }
  const windows = registerWindow(pi, { head, create: () => active(context), onError });
  pi.on("agent_start", (_event, ctx) => active(ctx)?.deliveries.started(ctx));
  pi.on("agent_settled", (_event, ctx) => { active(ctx)?.deliveries.settled(ctx).catch(onError); });
  pi.on("session_shutdown", (_event, ctx) => { sessions.delete(ctx.sessionManager.getSessionId()); });
  return { ...windows, attached(ctx: ExtensionContext) { context = ctx; active(ctx); } };
}
