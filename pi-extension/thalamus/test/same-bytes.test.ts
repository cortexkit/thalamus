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
  // entries numbered by counting on. The renderer reports how that compares with the
  // full render. A message already sent must never differ. The appended part may differ
  // only where the module's plan holds, for an entry the last request did not have, what
  // counting on can't know: a message delivered with a tool result (a ride), a field the
  // view replaces, or a part it drops.
  test(`${where} step records: a request joined from the one before it never changes a message already sent`, async () => {
    type Plan = { items: { item: string; mid?: string; parts?: { rides?: unknown[]; replace?: unknown[] }[] }[]; drop?: Record<string, string[]> };
    const planOf = (record: { answer: unknown }) => (record.answer as { plan?: Plan } | null)?.plan;
    const outcomes = new Map<string, number>();
    const wrong: string[] = [];
    for (const session of sessions) {
      const found = await replaySession(session.records, helpers);
      // Whether request `index`'s plan gives an entry the request before it did not have
      // a ride, a replaced field or a dropped part.
      const explained = (index: number) => {
        const plan = planOf(found.records[index]!);
        const before = new Set((index > 0 ? planOf(found.records[index - 1]!) : undefined)?.items.map((item) => item.mid));
        return (plan?.items ?? []).some((item) => item.item !== "insert" && !before.has(item.mid)
          && ((item.parts ?? []).some((part) => (part.rides?.length ?? 0) > 0 || (part.replace?.length ?? 0) > 0)
            || (plan?.drop?.[item.mid!]?.length ?? 0) > 0));
      };
      found.joined.forEach((joined, index) => {
        const outcome = joined === undefined ? "not rendered from a plan"
          : "not" in joined ? `not joined: ${joined.not}${joined.error ? ` (${joined.error})` : ""}`
          : joined.differ ? `joined, differs in the ${joined.differ.in} part` : "joined, same bytes";
        outcomes.set(outcome, (outcomes.get(outcome) ?? 0) + 1);
        const failed = joined !== undefined && "not" in joined && joined.not === "failed";
        const differs = joined !== undefined && !("not" in joined) ? joined.differ : undefined;
        const unexplained = differs !== undefined && (differs.in === "sent" || !explained(index));
        if (failed || unexplained) wrong.push(`${session.name} #${found.records[index]!.n}: ${outcome}`);
      });
    }
    const tally = [...outcomes].sort((a, b) => b[1] - a[1]).map(([outcome, count]) => `${count} ${outcome}`).join("; ");
    assert.deepEqual(wrong.slice(0, 8), [], tally);
    assert.ok((outcomes.get("joined, same bytes") ?? 0) > 0, tally);
    console.log(`${where}, joined: ${tally}`);
  });
}
