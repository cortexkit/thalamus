// Replaying step records (record.ts): each recorded model request is rendered again from
// what its render was handed, and the request it leaves is compared with the recorded one
// byte for byte. It is how a change to the render is shown to leave every request a
// session already sent as it was.
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { gunzipSync } from "node:zlib";
import type { HostContext, SessionContext } from "../host.ts";
import { requestText } from "../record.ts";
import type { StepRecord } from "../record.ts";
import type { ModuleCall, Ride } from "../wire.ts";
import { registryKey } from "../index.ts";
import { fake, offeredEvent } from "./fakes.ts";

// The hook under replay: what `createThalamus` returns, as far as a replay uses it.
// `toolAnswered` takes what a settled tool call's answer said, and `promptAdmitted` what
// a prompt's admission said about its run's first request. A replay runs no tool and
// admits no prompt, so it says there what the module would have said.
export type Rendering = {
  context(ctx: HostContext, event: SessionContext): Promise<unknown>;
  toolAnswered(session: string, call: string | undefined, reply: { step_asks?: string; rides?: Ride[] }): void;
  promptAdmitted(session: string, runStart: { asks: string | null }): void;
};
// Builds the hook for one session's replay around the stand-in module's `call`.
export type Make = (call: ModuleCall) => Rendering;

// One recorded session: its records in the order they were rendered.
export type RecordedSession = { name: string; records: StepRecord[] };

// The recorded sessions under `dir`. A session is either a folder of record files, as the
// plugin writes them (`<dir>/.../<session>/<n>-<at>.json`), or one packed file
// `<name>.jsonl.gz` holding a record per line.
export function recordedSessions(dir: string): RecordedSession[] {
  const sessions: RecordedSession[] = [];
  const walk = (folder: string, name: string) => {
    const entries = readdirSync(folder).sort();
    const records = entries.filter((entry) => entry.endsWith(".json"))
      .map((entry) => JSON.parse(readFileSync(join(folder, entry), "utf8")) as StepRecord);
    if (records.length) sessions.push({ name, records });
    for (const entry of entries) {
      const path = join(folder, entry);
      if (entry.endsWith(".jsonl.gz")) {
        const lines = gunzipSync(readFileSync(path)).toString("utf8").split("\n").filter((line) => line !== "");
        sessions.push({ name: join(name, entry.slice(0, -".jsonl.gz".length)), records: lines.map((line) => JSON.parse(line) as StepRecord) });
      } else if (statSync(path).isDirectory()) {
        walk(path, join(name, entry));
      }
    }
  };
  walk(dir, "");
  // In the order they were rendered. `n` starts again when the plugin is loaded again (a
  // server restart in the middle of a session), so the time comes first.
  for (const session of sessions) session.records.sort((a, b) => a.at_ms - b.at_ms || a.n - b.n);
  // A fork's child session is left out. Its request starts with the request the plugin
  // kept for another session, the fork's head (index.ts `forkBase`), so its record can't
  // be replayed by itself; the real-host fork tests compare a fork's request with its
  // head's.
  return sessions.filter((session) => !session.records.some((record) => (record.surface as { fork?: unknown } | undefined)?.fork));
}

// Where two texts first differ, with a little of each around it, for a failure's message.
export function firstDifference(expected: string, actual: string) {
  let at = 0;
  while (at < expected.length && at < actual.length && expected[at] === actual[at]) at++;
  const around = (text: string) => JSON.stringify(text.slice(Math.max(0, at - 80), at + 80));
  return `at character ${at} of ${expected.length} (rendered ${actual.length}): recorded ${around(expected)}, rendered ${around(actual)}`;
}

// What replaying one session found.
export type Replayed = {
  // Records whose replayed request equals the recorded one.
  same: number;
  // Records that differ, or whose render threw, each with why.
  different: { n: number; why: string }[];
  // The stand-in's count of what the hook asked for, by route, and of its reads of the
  // session's rows from the host.
  calls: Record<string, number>;
  host_reads: number;
  // What the hook reported about each request it rendered (`StepRenderedBody`), in order.
  reports: Record<string, unknown>[];
  // For each record, in order: how often its render read the session's rows from the
  // host, whether the stand-in module answered it short, how often it called the module
  // before it returned (by route), how long the hook held the request, and how many
  // messages the request left the hook with. (Past a compaction marker OpenCode hands
  // over only the messages after it, and the request still carries the kept ones.)
  renders: { host_reads: number; short: boolean; calls: Record<string, number>; hook_ms: number; cpu_ms?: number; messages: number }[];
};

// How the stand-in module answers a request that says what its plugin holds (`held`):
// not at all, so every request is rendered in full as the record's own answer says, or
// with the short answer the module gives.
export type ShortAnswers = "off" | "on";

// The module's answer to a request's `held`, from the full answer it recorded: the
// module's own rule (`opencode2::short_answer` in the module), written again here for
// the stand-in. The plan items after the message the plugin's kept request ends with,
// when the request renders under the same plan generation, view and epoch, none of
// those items is edited, and the plugin's counted numbers are the plan's. A session with
// no compaction plan is answered short under the same plan generation unless the signed
// floor leaves out a part of an appended message; a send riding an appended message's
// tool result goes with the short answer by its call (`rides`), the call read from the
// record's stored rows, where the part's id is its place in its message.
function heldAnswer(held: Record<string, unknown>, surface: Record<string, any>, record: StepRecord) {
  const differs = (why: string) => ({ same: false as const, why });
  const plan = surface.plan;
  if (!plan) {
    if (surface.install === true) return differs("plan_offered");
    if (held.generation == null || held.generation !== surface.generation) return differs("plan_changed");
    if (typeof held.through !== "string") return differs("through_not_planned");
    if (!Array.isArray(held.tail) || held.tail.some((message: any) => typeof message?.mid !== "string")) return differs("tail_edited");
    const appended = new Set((held.tail as { mid: string }[]).map((message) => message.mid));
    const ridePlan = surface.ride_plan ?? {};
    if (Object.keys(ridePlan.drop ?? {}).some((mid: string) => appended.has(mid))) return differs("tail_edited");
    const rows = Array.isArray(record.rows) ? record.rows as { id?: string; content?: { id?: string }[] }[] : [];
    const rides: Record<string, Ride[]> = {};
    for (const item of ridePlan.items ?? []) {
      if (!appended.has(item.mid)) continue;
      for (const part of item.parts ?? []) {
        if (!(part.rides ?? []).length) continue;
        const call = rows.find((row) => row.id === item.mid)?.content?.[Number(part.id)]?.id;
        if (typeof call !== "string") return differs("tail_edited");
        rides[call] = part.rides;
      }
    }
    return Object.keys(rides).length > 0 ? { same: true as const, tail: [], rides } : { same: true as const, tail: [] };
  }
  if (surface.install === true) return differs("plan_offered");
  if (held.generation == null || held.generation !== surface.generation) return differs("plan_changed");
  if (held.view === undefined || held.view !== (surface.view_version ?? null)) return differs("view_changed");
  if (held.epoch == null || held.epoch !== surface.render_epoch) return differs("epoch_changed");
  if ((held.signs === true) !== (plan.signs_above !== undefined)) return differs("epoch_changed");
  const at = plan.items.findIndex((item: any) => item.item === "entry" && item.mid === held.through);
  if (typeof held.through !== "string" || at < 0) return differs("through_not_planned");
  const tail: any[] = plan.items.slice(at + 1);
  const untouched = tail.every((item) => item.item === "entry" && !(item.mid in (plan.drop ?? {}))
    && item.parts.every((part: any) => (part.replace ?? []).length === 0));
  if (!untouched) return differs("tail_edited");
  const planned = tail.map((item) => ({ mid: item.mid, tags: item.parts.flatMap((part: any) => (part.tag == null ? [] : [part.tag])) }))
    .filter((message) => message.tags.length > 0);
  if (JSON.stringify(planned) !== JSON.stringify(held.tail) || held.next !== plan.last_tag + 1) return differs("numbers_differ");
  return { same: true as const, tail };
}

// What the module's answers to the tool calls that record `next`'s request follows would
// have said (the module's `runner::step_asks` and `Runner::answered_rides`, written again
// here for the stand-in): that the request must ask, or the sends delivered with each
// call's result, by call id.
//
// The request must ask when the module's answer to it differs from the last one in
// something a request that does not ask would use again, or when it delivers something
// only an answer carries: a plan change, or an edit or a drop among the new messages. A
// send that rides a new tool result needs no asking: the call's own answer carries it.
// `before` is the record before `next`, whose plan the new messages are appended to; the
// call a ride's tool part belongs to is read from `next`'s stored rows, where the part's
// id is its place in its message.
function toolAnswers(asked: Record<string, any> | undefined, before: Record<string, any>, record: StepRecord): "ask" | Map<string, Ride[]> {
  const next = record.surface as Record<string, any>;
  if (asked === undefined || next.fork || before.fork || next.install === true) return "ask";
  const facts = (surface: Record<string, any>) => JSON.stringify([surface.generation, surface.view_version, surface.render_epoch,
    surface.ride_plan, surface.limits, surface.turn_notes, surface.plan_notes, surface.cache, surface.store_epoch]);
  if (facts(asked) !== facts(next)) return "ask";
  // A session with no compaction plan: its rides-only plan is among the facts above, so a
  // send riding a new message has already made the request ask.
  if (next.plan === undefined && before.plan === undefined) return new Map();
  if (next.plan === undefined || before.plan === undefined) return "ask";
  const had: any[] = before.plan.items;
  const has: any[] = next.plan.items;
  if (has.length < had.length || had.some((item, index) => item.mid !== has[index].mid || item.item !== has[index].item)) return "ask";
  const rows = Array.isArray(record.rows) ? record.rows as { id?: string; content?: { id?: string }[] }[] : [];
  const rides = new Map<string, Ride[]>();
  for (const item of has.slice(had.length)) {
    if (item.item !== "entry" || item.mid in (next.plan.drop ?? {})) return "ask";
    for (const part of item.parts) {
      if ((part.replace ?? []).length > 0) return "ask";
      if (!(part.rides ?? []).length) continue;
      const call = rows.find((row) => row.id === item.mid)?.content?.[Number(part.id)]?.id;
      if (typeof call !== "string") return "ask";
      rides.set(call, part.rides);
    }
  }
  return rides;
}

// Render `session`'s records again in order through one hook and compare each with its
// recorded request. The stand-in module answers a step with the record's own answer and
// the host answers the record's own rows, so a render that asks for neither still gets
// the same request to work on.
// With `unasked`, the stand-in module also tells the hook to act on what it works out
// (`asks.act`): a request that has nothing to ask for, after a tool result or at a run's
// start, goes out without a call to the module. Before each record, the replay says what the module's
// answers to the tool calls would have said (`toolAnswers`).
export async function replay(session: RecordedSession, make: Make, short: ShortAnswers = "off", unasked = false): Promise<Replayed> {
  let current: StepRecord | undefined;
  const found: Replayed = { same: 0, different: [], calls: {}, host_reads: 0, reports: [], renders: [] };
  // While a render runs: its own tally. A report sent after the hook returned counts for
  // the replay, never for the render.
  let rendering: Replayed["renders"][number] | undefined;
  let lastAsked: Record<string, any> | undefined;
  const call = fake<ModuleCall>(async (path: string, body: Record<string, unknown>) => {
    found.calls[path] = (found.calls[path] ?? 0) + 1;
    if (rendering) rendering.calls[path] = (rendering.calls[path] ?? 0) + 1;
    if (path === "/oc2/step/rendered") found.reports.push(body);
    if (path === "/oc2/surface") {
      const recorded = current!.surface as Record<string, any>;
      lastAsked = recorded;
      // Every request of a run with a step or output limit asks; the room is never the
      // reason here.
      const surface = unasked && !recorded.fork
        ? { ...recorded, asks: { act: true, every_step: recorded.limits != null, room_bytes: Number.MAX_SAFE_INTEGER } }
        : recorded;
      if (short === "off" || body.step !== true || body.held == null || surface.fork) return surface;
      const held = heldAnswer(body.held as Record<string, unknown>, surface, current!);
      if (!held.same) return { ...surface, held };
      const { system_text: _text, tools: _tools, plan: _plan, ride_plan: _rides, ...rest } = surface;
      found.renders.at(-1)!.short = true;
      return { ...rest, held };
    }
    if (path === "/oc2/rows") return { row_texts: current!.below };
    return {};
  });
  const ctx = fake<HostContext>({
    session: {
      async context() {
        found.host_reads += 1;
        found.renders.at(-1)!.host_reads += 1;
        return current!.rows ?? [];
      },
    },
  });
  const hook = make(call);
  let before: StepRecord | undefined;
  for (const record of session.records) {
    if (unasked && before !== undefined) {
      const answers = toolAnswers(lastAsked, before.surface as Record<string, any>, record);
      if (answers === "ask") hook.toolAnswered(record.session, undefined, { step_asks: "replay" });
      else for (const [id, rides] of answers) hook.toolAnswered(record.session, id, { rides });
      // A request that ends with a prompt is its run's first: the prompt's admission said
      // whether it has anything to ask for.
      const handed = (JSON.parse(record.input) as { messages?: { role?: string }[] }).messages ?? [];
      if (handed.at(-1)?.role === "user") hook.promptAdmitted(record.session, { asks: answers === "ask" ? "replay" : null });
    }
    current = record;
    before = record;
    const render: Replayed["renders"][number] = { host_reads: 0, short: false, calls: {}, hook_ms: 0, messages: 0 };
    found.renders.push(render);
    const event = fake<SessionContext>(offeredEvent({ sessionID: record.session, ...JSON.parse(record.input) }));
    const offered = { ...(event.tools ?? {}) };
    rendering = render;
    // Sample outside the wall clock interval. Process CPU includes V8's helper
    // threads, so it can exceed elapsed time and is never a substitute for it.
    const cpu = unasked ? process.cpuUsage() : undefined;
    const began = performance.now();
    try {
      await hook.context(ctx, event);
    } catch (error) {
      rendering = undefined;
      found.different.push({ n: record.n, why: `the render threw ${(error as { code?: string })?.code ?? String(error)}` });
      continue;
    }
    render.hook_ms = performance.now() - began;
    if (cpu) {
      const { user, system } = process.cpuUsage(cpu);
      render.cpu_ms = (user + system) / 1000;
    }
    rendering = undefined;
    render.messages = Array.isArray(event.messages) ? event.messages.length : 0;
    // The hook sends its report after it has returned, and after comparing the request
    // with a joined one when it does that. The next render starts once the report is
    // sent, so each render's tally holds its own calls only.
    const reports = found.reports.length;
    for (let turn = 0; turn < 200 && found.reports.length === reports; turn++) {
      await new Promise((resolve) => setTimeout(resolve, 0));
    }
    const rendered = requestText(event);
    // OpenCode offers and dispatches a tool the hook returns only when it is OpenCode's
    // own copy of a registration (it matches by object identity before key).
    const foreign = Object.entries(event.tools ?? {}).find(([name, tool]) => offered[registryKey(name)] !== tool);
    if (foreign) found.different.push({ n: record.n, why: `tool ${foreign[0]} isn't OpenCode's copy of its registration` });
    else if (rendered === record.output) found.same += 1;
    else found.different.push({ n: record.n, why: firstDifference(record.output, rendered) });
  }
  return found;
}
