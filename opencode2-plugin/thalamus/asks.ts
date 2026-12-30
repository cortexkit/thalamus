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
// has to ask. A request with nothing to ask for goes out without asking once the module
// has answered the session at least once (`act`).
import type { Message } from "./render.ts";

// What an answered step said about the requests after it (`Surface.asks`).
// `set_up`: the step sent the session's compaction provider a Setup, which a module
// instance does at the first step it answers for a session. `act`: a request with
// nothing to ask for is to go out without asking.
export type AsksAnswer = { every_step?: boolean; room_bytes?: number; rode?: string[]; set_up?: boolean; act?: boolean };

// Why a request must ask, or undefined when it has nothing to ask for.
export type MustAsk =
  | "no_facts" | "nothing_to_join" | "run_start" | "model" | "limit" | "room" | "unanswered_call"
  | `waits:${string}`;

type Session = {
  // The model the last asked request went to.
  model: string;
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
  // The calls whose tool answers came since the last request went out.
  answered: Set<string>;
};

// Whether `tail`, the messages a request appends, is a reply and the results of its tool
// calls: the request then follows a tool result. A run's first request ends with the
// prompt, and a reply OpenCode continues by itself with a message it writes.
export function followsToolResult(tail: readonly Message[]) {
  return tail.length > 0 && tail.at(-1)!.role === "tool" && tail.every((message) => message.role === "assistant" || message.role === "tool");
}

// Whether `tail` carries the result of a call the module never answered: OpenCode wrote
// that result itself. It does so for a call whose arguments a reply cut off at its output
// limit (it never runs one). The module counts such replies in a row and ends the run at
// the third (runner contract §14.7), which it can only do when the request asks.
function carriesUnanswered(tail: readonly Message[], answered: ReadonlySet<string>) {
  return tail.some((message) => message.role === "tool" && Array.isArray(message.content)
    && message.content.some((part) => part.type === "tool-result" && !answered.has(part.id)));
}

// `hostTools` says that the host runs tools of its own, whose results the module never
// answers and needn't count.
export function createAsks({ hostTools = false }: { hostTools?: boolean } = {}) {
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
        : !hostTools && followsToolResult(tail) && carriesUnanswered(tail, state.answered) ? "unanswered_call"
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
    // A request went out to `model`. One that had to ask starts again from the module's
    // answer; one that did not keeps what it had, and has grown. An answer that says
    // nothing about asking leaves the session asking every time.
    sent(session: string, decided: { must: MustAsk | undefined; bytes: number }, answer: AsksAnswer | undefined, model: string) {
      const state = sessions.get(session);
      if (decided.must === undefined && state) {
        state.grown += decided.bytes;
        state.runStart = false;
        state.answered.clear();
        return;
      }
      if (!answer) {
        sessions.delete(session);
        return;
      }
      sessions.set(session, {
        model,
        everyStep: answer.every_step === true,
        room: Number.isSafeInteger(answer.room_bytes) ? answer.room_bytes : undefined,
        grown: 0,
        waits: undefined,
        act: answer.act === true,
        runStart: false,
        answered: new Set(),
      });
    },
    // A tool call of the session settled, and its answer said what waits, if anything.
    // A call whose answer never came says nothing, which is taken as something waiting.
    toolSettled(session: string, waits: string | undefined, call?: string) {
      const state = sessions.get(session);
      if (state && call !== undefined) state.answered.add(call);
      if (state && waits !== undefined) state.waits = waits;
    },
    // A prompt of the session was admitted, and the module's answer said whether the
    // first request of the run it starts has anything to ask for (`run_start.asks`: a
    // reason, or null for none). An answer that says nothing leaves that request asking.
    // `changed`: why the kept request no longer leads the run's first request (its plan
    // generation or its tools aren't the run's), so that request asks: with the reason
    // the admission names, or else as `run:<changed>`.
    admitted(session: string, answer: { asks?: unknown } | undefined, changed?: string) {
      const state = sessions.get(session);
      if (!state) return;
      if (typeof answer?.asks === "string") state.waits = `run:${answer.asks}`;
      else if (changed !== undefined) state.waits = `run:${changed}`;
      state.runStart = changed === undefined && answer !== undefined && answer !== null && answer.asks === null;
    },
    forget(session: string) {
      sessions.delete(session);
    },
  };
}
