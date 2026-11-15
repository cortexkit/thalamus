// Replays step records (head/record.ts): renders a recorded model request again from what
// the record kept, with nothing else to read.
import { gunzipSync } from "node:zlib";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { replayed } from "../head/record.ts";
import type { StepRecord } from "../head/record.ts";
import { createStep } from "../head/step.ts";
import type { Clean, PiHelpers, StepOptions } from "../head/step.ts";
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

// `record`'s request rendered again: the messages the renderer answers, as JSON text, or
// null when the request goes out as Pi built it. `clean` left out means the view
// library's own reply cleaning, as a running head uses.
export async function replay(record: StepRecord, helpers: PiHelpers, clean?: () => Promise<Clean>): Promise<string | null> {
  const step = createStep(fake<StepOptions>({ connection: recordedModule(record), helpers, ...(clean ? { clean } : {}) }));
  const messages = JSON.parse(record.input) as AgentMessage[] | null;
  const rendered = await step.render(messages === null ? {} : { messages }, replayed(record), {}, record.model);
  return rendered === undefined ? null : JSON.stringify(rendered);
}

// A session's records rendered again in the order they were written, by one renderer, as
// a running head renders them: each request after the first can then be joined from the
// one before it (head/stitch.ts). Answers each request's messages as JSON text (null for
// one that goes out as Pi built it) and what the renderer reported about joining it
// (undefined for a request not rendered from a plan).
export async function replaySession(records: readonly StepRecord[], helpers: PiHelpers, clean?: () => Promise<Clean>) {
  const ordered = [...records].sort((a, b) => a.at_ms - b.at_ms || a.n - b.n);
  let current = ordered[0]!;
  let reported: (report: StepRenderedBody) => void = () => {};
  const module = {
    ...recordedModule(current),
    step: async () => current.answer,
    stepRendered: async (report: StepRenderedBody) => { reported(report); return {}; },
  };
  const step = createStep(fake<StepOptions>({ connection: module, helpers, ...(clean ? { clean } : {}) }));
  const outputs: (string | null)[] = [];
  const joined: (Joined | undefined)[] = [];
  for (const record of ordered) {
    current = record;
    const messages = JSON.parse(record.input) as AgentMessage[] | null;
    const rendered = await step.render(messages === null ? {} : { messages }, replayed(record), {}, record.model);
    outputs.push(rendered === undefined ? null : JSON.stringify(rendered));
    // The renderer compares and reports once the request has gone out, as it does live.
    const report = new Promise<StepRenderedBody>((resolve) => { reported = resolve; });
    step.rendered({ elapsed_ms: 0, wait_ms: 0, entries: 0, view_version: null, cached: false });
    joined.push((await report).joined);
  }
  return { records: ordered, outputs, joined };
}
