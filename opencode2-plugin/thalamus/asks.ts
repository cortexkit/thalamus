// Whether a model request has anything to ask the module for.
//
// The plugin asks the module before every model request. Most of those questions change
// nothing: a request that follows a tool result appends to the one before it, and the
// plugin holds that one. What such a request can still need, the module says ahead
// (the module's `runner::step_asks`): each answered step says what the plugin can check
// by itself until the next one (`Surface.asks`), and each settled tool call's answer
// says when something waits that only a step's answer delivers (`step_asks`).
//
// This keeps, per session, what the module said, and decides for a request whether it
// has to ask. The plugin acts on the decision only when the module's last answer said so
// (`act`, the host's `unasked_steps` setting): a request with nothing to ask for then
// goes out without asking. Otherwise it asks every time, and reports for each request
// what it would have done and what the answer held that it would have missed.
import type { Message } from "./render.ts";

// What an answered step said about the requests after it (`Surface.asks`).
// `set_up`: the step sent the session's compaction provider a Setup, which a module
// instance does at the first step it answers for a session. `act`: a request with
// nothing to ask for is to go out without asking.
export type AsksAnswer = { every_step?: boolean; room_bytes?: number; rode?: string[]; set_up?: boolean; act?: boolean };

// Why a request must ask, or undefined when it has nothing to ask for.
export type MustAsk =
  | "no_facts" | "nothing_to_join" | "run_start" | "model" | "limit" | "room"
  | `waits:${string}`;

// What an answered step holds that the plugin would use again for the requests after it
// that do not ask: each member as JSON text, by name.
export type Facts = Record<string, string>;

// The members of a step's answer that say something about the run or the session
// rather than about this one request: a request that does not ask keeps the last ones.
export function factsOf(surface: {
  generation?: unknown; view_version?: unknown; render_epoch?: unknown; ride_plan?: unknown; limits?: unknown;
  turn_notes?: unknown; plan_notes?: unknown; cache?: unknown; store_epoch?: unknown; report?: { run_id?: unknown };
}): Facts {
  const members = {
    generation: surface.generation, view_version: surface.view_version, render_epoch: surface.render_epoch,
    ride_plan: surface.ride_plan, limits: surface.limits, turn_notes: surface.turn_notes,
    plan_notes: surface.plan_notes, cache: surface.cache, store_epoch: surface.store_epoch, run: surface.report?.run_id,
  };
  return Object.fromEntries(Object.entries(members).map(([name, value]) => [name, JSON.stringify(value) ?? "-"]));
}

type Session = {
  // The model the last asked request went to.
  model: string;
  facts: Facts;
  everyStep: boolean;
  // Bytes the request may grow before it must ask again, when its size is checked.
  room: number | undefined;
  // Bytes appended by requests that did not have to ask since the last one that did.
  grown: number;
  // What the last settled tool calls said waits, if anything.
  waits: string | undefined;
  // Whether the last asked step's answer said to act on the decision.
  act: boolean;
  // The module, admitting the last prompt, said the run it starts has nothing to ask for
  // at its first request. Used up by the next request.
  runStart: boolean;
};

// Whether `tail`, the messages a request appends, is a reply and the results of its tool
// calls: the request then follows a tool result. A run's first request ends with the
// prompt, and a reply OpenCode continues by itself with a message it writes.
export function followsToolResult(tail: readonly Message[]) {
  return tail.length > 0 && tail.at(-1)!.role === "tool" && tail.every((message) => message.role === "assistant" || message.role === "tool");
}

export function createAsks() {
  const sessions = new Map<string, Session>();
  return {
    // Why the request appending `tail` to the session's last one must ask, with how many
    // bytes it appends. `joinable` says whether the request can be built from the last one
    // at all, and `model` names the provider and model the request goes to.
    decide(session: string, tail: readonly Message[], joinable: boolean, model: string): { must: MustAsk | undefined; bytes: number } {
      const bytes = tail.length === 0 ? 0 : Buffer.byteLength(JSON.stringify(tail));
      const state = sessions.get(session);
      const must: MustAsk | undefined = !state ? "no_facts"
        : state.waits !== undefined ? `waits:${state.waits}`
        : !joinable ? "nothing_to_join"
        : !followsToolResult(tail) && !state.runStart ? "run_start"
        : state.model !== model ? "model"
        : state.everyStep ? "limit"
        : state.room !== undefined && state.grown + bytes >= state.room ? "room"
        : undefined;
      return { must, bytes };
    },
    // Whether a request of the session with nothing to ask for goes out without asking.
    acts(session: string) {
      return sessions.get(session)?.act === true;
    },
    // The names of the members of `facts`, a step's answer to a request that had nothing
    // to ask for, that differ from the ones the session keeps. Each difference is named
    // once: the kept ones then follow the answer.
    changed(session: string, facts: Facts): string[] {
      const state = sessions.get(session);
      if (!state) return [];
      const names = Object.keys(facts).filter((name) => facts[name] !== state.facts[name]);
      state.facts = facts;
      return names;
    },
    // A request went out to `model`. One that had to ask starts again from the module's
    // answer and its `facts`; one that did not keeps what it had, and has grown. An answer
    // that says nothing about asking leaves the session asking every time.
    sent(session: string, decided: { must: MustAsk | undefined; bytes: number }, answer: AsksAnswer | undefined, model: string, facts: Facts) {
      const state = sessions.get(session);
      if (decided.must === undefined && state) {
        state.grown += decided.bytes;
        state.runStart = false;
        return;
      }
      if (!answer) {
        sessions.delete(session);
        return;
      }
      sessions.set(session, {
        model,
        facts,
        everyStep: answer.every_step === true,
        room: Number.isSafeInteger(answer.room_bytes) ? answer.room_bytes : undefined,
        grown: 0,
        waits: undefined,
        act: answer.act === true,
        runStart: false,
      });
    },
    // A tool call of the session settled, and its answer said what waits, if anything.
    // A call whose answer never came says nothing, which is taken as something waiting.
    toolSettled(session: string, waits: string | undefined) {
      const state = sessions.get(session);
      if (state && waits !== undefined) state.waits = waits;
    },
    // A prompt of the session was admitted, and the module's answer said whether the
    // first request of the run it starts has anything to ask for (`run_start.asks`: a
    // reason, or null for none). An answer that says nothing leaves that request asking.
    admitted(session: string, answer: { asks?: unknown } | undefined) {
      const state = sessions.get(session);
      if (!state) return;
      if (typeof answer?.asks === "string") state.waits = `run:${answer.asks}`;
      state.runStart = answer !== undefined && answer !== null && answer.asks === null;
    },
    forget(session: string) {
      sessions.delete(session);
    },
  };
}

export type Asks = ReturnType<typeof createAsks>;
