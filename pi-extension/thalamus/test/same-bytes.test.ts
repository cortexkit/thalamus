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
import { recordedSessions, replay, replaySession } from "./replay.ts";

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
  // Each session's requests, rendered in order by one renderer, are also joined from the
  // request before (head/stitch.ts): the messages sent then, as they were, plus the new
  // entries rendered from the module's plan items for them, which the stand-in module
  // answers by the module's rule (test/replay.ts `heldAnswer`). A request the module
  // answers as held must join to the full render's bytes, message for message.
  test(`${where} step records: a request joined from the one before it is the full render's bytes`, async () => {
    const outcomes = new Map<string, number>();
    const wrong: string[] = [];
    for (const session of sessions) {
      const found = await replaySession(session.records, helpers);
      found.joined.forEach((joined, index) => {
        const outcome = joined === undefined ? "not rendered from a plan"
          : "not" in joined ? `not joined: ${joined.not}${joined.error ? ` (${joined.error})` : ""}`
          : "differ" in joined && joined.differ ? `joined, differs in the ${joined.differ.in} part` : "joined, same bytes";
        outcomes.set(outcome, (outcomes.get(outcome) ?? 0) + 1);
        const failed = joined !== undefined && "not" in joined && joined.not === "failed";
        const differs = joined !== undefined && "differ" in joined && joined.differ !== undefined;
        if (failed || differs) wrong.push(`${session.name} #${found.records[index]!.n}: ${outcome}`);
      });
    }
    const tally = [...outcomes].sort((a, b) => b[1] - a[1]).map(([outcome, count]) => `${count} ${outcome}`).join("; ");
    assert.deepEqual(wrong.slice(0, 8), [], tally);
    assert.ok((outcomes.get("joined, same bytes") ?? 0) > 0, tally);
    console.log(`${where}, joined: ${tally}`);
  });
  // With short answers on, a request the module answers as held goes out joined, from an
  // answer without the plan: it must be the recorded request, byte for byte.
  test(`${where} step records: with short answers on, every request is the recorded request`, async () => {
    let short = 0;
    let total = 0;
    const different: string[] = [];
    for (const session of sessions) {
      const found = await replaySession(session.records, helpers, undefined, "on");
      found.outputs.forEach((output, index) => {
        total += 1;
        const joined = found.joined[index];
        if (joined !== undefined && "short" in joined) short += 1;
        if (output !== found.records[index]!.output) different.push(`${session.name} #${found.records[index]!.n}`);
      });
    }
    assert.deepEqual(different.slice(0, 5), [], `${different.length} of ${total} requests differ with short answers on`);
    assert.ok(short > 0, "no request went out joined from a short answer");
    console.log(`${where}, short answers on: ${total} requests the same, ${short} of them joined from a short answer`);
  });
  // With the module's answers saying to act on it, a request that has nothing to ask the
  // module for goes out without asking, joined from the one before it with the new
  // entries numbered by counting on: it must be the recorded request, byte for byte, and
  // the module must not have been asked about it.
  test(`${where} step records: a request that doesn't ask the module is the recorded request`, async () => {
    let without = 0;
    let short = 0;
    let total = 0;
    let asked = 0;
    const different: string[] = [];
    for (const session of sessions) {
      const found = await replaySession(session.records, helpers, undefined, "on", true);
      asked += found.asked;
      found.outputs.forEach((output, index) => {
        total += 1;
        if (found.unasked[index]) without += 1;
        const joined = found.joined[index];
        if (!found.unasked[index] && joined !== undefined && "short" in joined) short += 1;
        if (output !== found.records[index]!.output) {
          different.push(`${session.name} #${found.records[index]!.n}${found.unasked[index] ? " (unasked)" : ""}`);
        }
      });
    }
    assert.deepEqual(different.slice(0, 5), [], `${different.length} of ${total} requests differ`);
    assert.ok(without > 0, "no request went out without asking");
    assert.equal(asked, total - without, "a request that went out without asking asked the module");
    console.log(`${where}, unasked: ${total} requests the same, ${without} of them without asking the module, ${short} asked and joined from a short answer`);
  });
}
