// The same-bytes test: every recorded model request, rendered again, is the request that
// was recorded, byte for byte.
//
// The records under `step-records/` were written by the extension itself (head/record.ts)
// while the module's real-host tests drove a real Pi, one packed file per recorded
// session. `step-records/README.md` says what they hold and how to record them again.
// With `THALAMUS_STEP_RECORDS` naming a folder, its records are replayed too: recordings
// of live sessions hold conversations, so they stay on the machine that made them and
// are never committed.
//
// The replay uses Pi's own entry conversion and the view library's reply cleaning, as a
// running head does, so a change to either that changes a request's bytes fails here.
import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import type { PiHelpers } from "../head/step.ts";
import type { ToMessages } from "../head/plan.ts";
import { sessionEntryToContextMessages } from "./cost-helpers.ts";
import { fake } from "./fakes.ts";
import { recordedSessions, replay } from "./replay.ts";

const committed = join(import.meta.dirname, "step-records");
const local = process.env.THALAMUS_STEP_RECORDS;
const helpers: PiHelpers = { toMessages: fake<ToMessages>(sessionEntryToContextMessages) };

for (const [where, dir] of [["committed", committed], ["local", local]] as const) {
  if (dir === undefined || !existsSync(dir)) continue;
  const sessions = recordedSessions(dir);
  test(`${where} step records: ${sessions.length} sessions are there to replay`, () => {
    assert.ok(sessions.length > 0, `no step records under ${dir}`);
  });
  test(`${where} step records: a render of each recorded request is the recorded request`, async () => {
    // By what the module answered: a compaction plan, a plan of delivered messages and
    // dropped parts only, or neither (the request went out as Pi built it).
    const tally = { planned: 0, rides: 0, plain: 0 };
    const different: string[] = [];
    for (const session of sessions) {
      for (const record of session.records) {
        const answer = record.answer as { plan?: unknown; ride_plan?: unknown } | null;
        if (answer?.plan) tally.planned += 1;
        else if (record.output !== null) tally.rides += 1;
        else tally.plain += 1;
        let rendered: string | null;
        try {
          rendered = await replay(record, helpers);
        } catch (error) {
          different.push(`${session.name} #${record.n}: the render failed: ${(error as Error)?.message}`);
          continue;
        }
        if (rendered === record.output) continue;
        const at = rendered === null || record.output === null ? 0
          : [...rendered].findIndex((char, index) => char !== record.output![index]);
        different.push(`${session.name} #${record.n}: differs at character ${at}`);
      }
    }
    const total = tally.planned + tally.rides + tally.plain;
    assert.deepEqual(different.slice(0, 5), [], `${different.length} of ${total} recorded requests differ`);
    assert.ok(tally.planned > 0, "no recorded request was rendered from a compaction plan");
    console.log(`${where}: ${total} requests the same; ${tally.planned} from a compaction plan, ${tally.rides} from delivered messages or dropped parts only, ${tally.plain} as Pi built them`);
  });
}
