// Whether a model request has anything to ask the module for.
//
// The extension asks the module before every model request. Most of those questions
// change nothing: a request that follows a tool result appends to the one before it, and
// the extension holds that one (head/stitch.ts). What such a request can still need, the
// module says ahead (the module's `runner::step_asks`): each answered step says what the
// extension can check by itself until the next one (`StepAnswer.asks`), each settled tool
// call's answer says when something waits that only a step's answer delivers
// (`ToolReply.step_asks`), and each run's surface says whether the run's first request
// has anything to ask for (`SurfaceAnswer.run_start`).
//
// This keeps, per session, what the module said, and decides for a request whether it
// has to ask. While the module's answers say to act on it (`act`, the host's
// `unasked_steps` setting), a request with nothing to ask for goes out without asking,
// joined from the last one (head/step.ts), and is reported afterwards. Otherwise the
// extension still asks every time: it reports for each request what it would have done
// and what the answer held that it would have missed, and the module logs that (`step
// asked`). It is the same rule as the OpenCode 2 plugin's (asks.ts there), with Pi's
// message roles.
import type { StepAsks } from "../wire.ts";

// Why a request must ask, or undefined when it has nothing to ask for.
export type MustAsk =
  | "no_facts" | "nothing_to_join" | "run_start" | "model" | "limit" | "room"
  | `waits:${string}`;

// What an answered step holds that the extension would use again for the requests after
// it that do not ask: each member as JSON text, by name.
export type Facts = Record<string, string>;

// The members of a step's answer that say something about the run or the session rather
// than about this one request: a request that does not ask keeps the last ones.
export function factsOf(answer: {
  generation?: unknown; view_version?: unknown; render_epoch?: unknown; ride_plan?: unknown;
  turn_notes?: unknown; store_epoch?: unknown; report?: { run_id?: unknown };
} | undefined): Facts {
  const members = {
    generation: answer?.generation, view_version: answer?.view_version, render_epoch: answer?.render_epoch,
    ride_plan: answer?.ride_plan, turn_notes: answer?.turn_notes, store_epoch: answer?.store_epoch,
    run: answer?.report?.run_id,
  };
  return Object.fromEntries(Object.entries(members).map(([name, value]) => [name, JSON.stringify(value) ?? "-"]));
}

// Whether `tail`, what the entries a request appends hold (a message entry's message, or
// the entry itself), is a reply and the results of its tool calls: the request then
// follows a tool result. A run's first request ends with the prompt, a message that joins
// a run is a user message, and the module's own entries (a custom message, a summary) are
// neither.
export function followsToolResult(tail: readonly unknown[]) {
  const role = (item: unknown) => (item as { role?: unknown } | null | undefined)?.role;
  return tail.length > 0 && role(tail.at(-1)) === "toolResult"
    && tail.every((item) => role(item) === "assistant" || role(item) === "toolResult");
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
  // Whether the run's start said its first request has nothing to ask for. Used up by
  // the next request.
  runStart: boolean;
  // Whether the last answer said to act on the decision (`act`).
  act: boolean;
};

export function createAsks() {
  const sessions = new Map<string, Session>();
  return {
    // Why the request appending `tail` to the session's last one must ask, with how many
    // bytes it appends. `joinable` says whether the request can be built from the last
    // one at all, and `model` names the model the request goes to.
    decide(session: string, tail: readonly unknown[], joinable: boolean, model: string): { must: MustAsk | undefined; bytes: number } {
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
    // answer (`asks` of a step's answer) and its `facts`; one that did not keeps what it
    // had, and has grown, as it would have without asking. An answer that says nothing
    // about asking leaves the session asking every time.
    sent(session: string, decided: { must: MustAsk | undefined; bytes: number }, answer: StepAsks | undefined, model: string, facts: Facts) {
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
        runStart: false,
        act: answer.act === true,
      });
    },
    // Whether a request of the session with nothing to ask for goes out without asking:
    // the last answer said so.
    acts(session: string) {
      return sessions.get(session)?.act === true;
    },
    // A tool call of the session settled, and its answer said what waits, if anything.
    // A call whose answer never came says nothing, which is taken as something waiting.
    toolSettled(session: string, waits: string | undefined) {
      const state = sessions.get(session);
      if (state && waits !== undefined) state.waits = waits;
    },
    // A run of the session started, and the module's surface for it said whether its
    // first request has anything to ask for (`run_start.asks`: a reason, or null for
    // none). An answer that says nothing leaves that request asking.
    runStarted(session: string, runStart: { asks?: unknown } | undefined) {
      const state = sessions.get(session);
      if (!state) return;
      if (typeof runStart?.asks === "string") state.waits = `run:${runStart.asks}`;
      state.runStart = runStart !== undefined && runStart !== null && runStart.asks === null;
    },
    forget(session: string) {
      sessions.delete(session);
    },
  };
}

export type Asks = ReturnType<typeof createAsks>;
