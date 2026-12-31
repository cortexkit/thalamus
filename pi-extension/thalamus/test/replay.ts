// Replays step records (head/record.ts): renders a recorded model request again from what
// the record kept, with nothing else to read.
import { gunzipSync } from "node:zlib";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { replayed } from "../head/record.ts";
import type { StepRecord } from "../head/record.ts";
import { createStep } from "../head/step.ts";
import type { Clean } from "../head/plan.ts";
import type { PiHelpers, StepOptions, Timing } from "../head/step.ts";
import { createAsks } from "../head/asks.ts";
import type { Joined } from "../head/stitch.ts";
import type { AgentMessage } from "../host.ts";
import type { StepRenderedBody } from "../wire.ts";
import { fake } from "./fakes.ts";

// One recorded session: its name and its records in the order they were written.
export type Recorded = { name: string; records: StepRecord[] };

// The sessions recorded under `dir`: each packed file (`<name>.jsonl.gz`, a record per
// line, as `step-records/README.md` describes), and each folder of single records
// (`<session>/<n>-<at>.json`, as the recorder writes them), at any depth.
export function recordedSessions(dir: string): Recorded[] {
  const found: Recorded[] = [];
  const records: StepRecord[] = [];
  for (const name of readdirSync(dir).sort()) {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) {
      found.push(...recordedSessions(path).map((session) => ({ ...session, name: `${name}/${session.name}` })));
    } else if (name.endsWith(".jsonl.gz")) {
      const lines = gunzipSync(readFileSync(path)).toString("utf8").split("\n").filter((line) => line !== "");
      found.push({ name: name.slice(0, -".jsonl.gz".length), records: lines.map((line) => JSON.parse(line) as StepRecord) });
    } else if (/^\d+-\d+\.json$/.test(name)) {
      records.push(JSON.parse(readFileSync(path, "utf8")) as StepRecord);
    }
  }
  if (records.length > 0) found.push({ name: ".", records });
  return found;
}

// The module's side of a replayed render: it answers the recorded answer and is never
// away. `asked` counts the requests it was asked about.
function recordedModule(record: StepRecord) {
  const module = {
    asked: 0,
    step: async () => { module.asked += 1; return record.answer; },
    stepRefused: async () => ({}),
    stepRendered: async () => ({}),
    available: async () => {},
    inOutage: () => false,
    outageRecovery: () => ({ count: 0, elapsedMs: 0 }),
  };
  return module;
}

// How the stand-in module answers a request that says what its extension holds (`held`):
// not at all (as a module built before short answers), with what the short answer would
// be beside the full one, or with the short answer itself.
// The module's answer to a request's `held`, from the full answer it recorded: the
// module's own rule (`opencode2::short_answer` in the module), written again here for
// the stand-in. The plan items after the entry the extension's kept request's plan
// listed last, when the request renders under the same plan generation, view and epoch,
// the plan reaches the newest entry the extension read, none of those items is edited,
// and the extension's counted numbers are the plan's.
export function heldAnswer(held: Record<string, unknown>, answer: Record<string, any>) {
  const differs = (why: string) => ({ same: false as const, why });
  const plan = answer.plan;
  if (!plan) return differs("no_plan");
  if (held.generation == null || held.generation !== answer.generation) return differs("plan_changed");
  if (held.view === undefined || held.view !== (answer.view_version ?? null)) return differs("view_changed");
  if (held.epoch == null || held.epoch !== answer.render_epoch) return differs("epoch_changed");
  if ((held.signs === true) !== (plan.signs_above !== undefined)) return differs("epoch_changed");
  const at = plan.items.findIndex((item: any) => item.item === "entry" && item.mid === held.through);
  if (typeof held.through !== "string" || at < 0) return differs("through_not_planned");
  if ("leaf" in held && held.leaf !== plan.through) return differs("leaf_unread");
  const tail: any[] = plan.items.slice(at + 1);
  const untouched = tail.every((item) => item.item === "entry" && !(item.mid in (plan.drop ?? {}))
    && item.parts.every((part: any) => (part.replace ?? []).length === 0));
  if (!untouched) return differs("tail_edited");
  const planned = tail.map((item) => ({ mid: item.mid, tags: item.parts.flatMap((part: any) => (part.tag == null ? [] : [part.tag])) }))
    .filter((message) => message.tags.length > 0);
  if (JSON.stringify(planned) !== JSON.stringify(held.tail) || held.next !== plan.last_tag + 1) return differs("numbers_differ");
  return { same: true as const, tail };
}

// The recorded `answer` as the stand-in module answers `body` under `short`.
export function answering(answer: unknown, body: { held?: unknown } | undefined) {
  if (body?.held == null || answer === null || typeof answer !== "object") return answer;
  const recorded = answer as Record<string, any>;
  const held = heldAnswer(body.held as Record<string, unknown>, recorded);
  if (!held.same) return { ...recorded, held };
  const { plan: _plan, ...rest } = recorded;
  return { ...rest, held };
}

// `record`'s request rendered again: the messages the renderer answers, as JSON text, or
// null when the request goes out as Pi built it. `clean` left out means the view
// library's own reply cleaning, as a running head uses.
export async function replay(record: StepRecord, helpers: PiHelpers, clean?: () => Promise<Clean>): Promise<string | null> {
  const step = createStep(fake<StepOptions>({ connection: recordedModule(record), helpers, ...(clean ? { clean } : {}) }));
  const messages = JSON.parse(record.input) as AgentMessage[] | null;
  const rendered = await step.render(messages === null ? {} : { messages }, replayed(record), {}, record.model);
  return rendered === undefined ? null : JSON.stringify(rendered);
}

// What the module would have said waits before a request whose recorded full answer is
// `answer`, the one before it being `before`, as a tool call's answer says it
// (`runner::step_asks`): `send` when a send rides an entry the last request's plan didn't
// list, `view` for another view, `plan` for another plan generation, else nothing.
function waitsBefore(before: Record<string, any> | undefined, answer: Record<string, any> | null): string | undefined {
  if (!before || !answer) return undefined;
  if ((answer.view_version ?? null) !== (before.view_version ?? null)) return "view";
  if ((answer.generation ?? null) !== (before.generation ?? null)) return "plan";
  const items: any[] = answer.plan?.items ?? answer.ride_plan?.items ?? [];
  const through = before.plan?.through;
  const at = items.findIndex((item) => item.item === "entry" && item.mid === through);
  const fresh = at < 0 ? items : items.slice(at + 1);
  return fresh.some((item) => item.item === "entry" && item.parts.some((part: any) => (part.rides ?? []).length > 0))
    ? "send" : undefined;
}

// A session's records rendered again in the order they were written, by one renderer, as
// a running head renders them: each request after the first can then be joined from the
// one before it (head/stitch.ts): the stand-in module answers what the extension holds by
// the module's rule (`answering`). With `unasked`, every answer also says to act on what the extension
// works out about asking (`asks.act`), so a request with nothing to ask for goes out
// without asking; the stand-in says nothing waits after a tool call, as the records hold
// no tool calls' answers. Answers each request's messages as JSON text (null for one that
// goes out as Pi built it), what the renderer reported about joining it (undefined for a
// request not rendered from a plan), which requests went out without asking, and how
// many the module was asked about.
export async function replaySession(records: readonly StepRecord[], helpers: PiHelpers, clean?: () => Promise<Clean>,
  unasked = false) {
  const ordered = [...records].sort((a, b) => a.at_ms - b.at_ms || a.n - b.n);
  let current = ordered[0]!;
  let reported: (report: StepRenderedBody) => void = () => {};
  let asked = 0;
  const module = {
    ...recordedModule(current),
    step: async (body?: { held?: unknown }) => {
      asked += 1;
      const answer = answering(current.answer, body);
      if (!unasked || answer === null || typeof answer !== "object") return answer;
      const recorded = answer as { asks?: Record<string, unknown> };
      return { ...recorded, asks: { ...(recorded.asks ?? {}), act: true } };
    },
    stepRendered: async (report: StepRenderedBody) => { reported(report); return {}; },
  };
  const asking = unasked ? { asks: createAsks(), session: "replayed" } : {};
  const step = createStep(fake<StepOptions>({ connection: module, helpers, ...(clean ? { clean } : {}), ...asking }));
  const outputs: (string | null)[] = [];
  const joined: (Joined | undefined)[] = [];
  const without: boolean[] = [];
  let before: Record<string, any> | undefined;
  for (const record of ordered) {
    current = record;
    // What the module would have said waits when the tool call before this request was
    // answered, from what the recorded answer holds that the last one didn't: a send that
    // landed on an entry the last request didn't hold, another view, another plan.
    if ("asks" in asking && asking.asks) {
      const waits = waitsBefore(before, record.answer as Record<string, any> | null);
      if (waits !== undefined) asking.asks.toolSettled(asking.session, waits);
    }
    before = (record.answer ?? undefined) as Record<string, any> | undefined;
    const messages = JSON.parse(record.input) as AgentMessage[] | null;
    const timing: Timing = {};
    const rendered = await step.render(messages === null ? {} : { messages }, replayed(record), timing, record.model);
    outputs.push(rendered === undefined ? null : JSON.stringify(rendered));
    without.push(timing.asked?.unasked_at_ms !== undefined);
    // The renderer compares and reports once the request has gone out, as it does live.
    const report = new Promise<StepRenderedBody>((resolve) => { reported = resolve; });
    step.rendered({ elapsed_ms: 0, wait_ms: 0, entries: 0, view_version: null, cached: false });
    joined.push((await report).joined);
  }
  return { records: ordered, outputs, joined, unasked: without, asked };
}
