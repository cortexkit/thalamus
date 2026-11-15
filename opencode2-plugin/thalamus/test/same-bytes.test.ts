// The same-bytes test: every recorded model request, rendered again, is the request that
// was recorded, byte for byte.
//
// The records under `step-records/` were written by the plugin itself (record.ts) while
// the module's real-host tests drove a real OpenCode 2 server, one packed file per test:
// requests with and without a compaction view, below a compaction marker, with messages
// the module delivered after a tool result, with notes about a plan change, with parts a
// view dropped, and with images. `step-records/README.md` says how to record them again.
// A fork's own requests are not replayed here (replay.ts `recordedSessions` says why).
// With `THALAMUS_STEP_RECORDS` naming a folder, its records are replayed too: recordings
// of live sessions hold conversations, so they stay on the machine that made them and
// are never committed.
import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { createThalamus } from "../index.ts";
import { recordedSessions, replay } from "./replay.ts";
import type { Make } from "./replay.ts";

const committed = join(import.meta.dirname, "step-records");
const local = process.env.THALAMUS_STEP_RECORDS;

// Today's render: a hook with no state of its own beyond what every render keeps.
const fullRender: Make = (call) => createThalamus({ call });

for (const [where, dir] of [["committed", committed], ["local", local]] as const) {
  if (dir === undefined || !existsSync(dir)) continue;
  const sessions = recordedSessions(dir);
  test(`${where} step records: ${sessions.length} sessions are there to replay`, () => {
    assert.ok(sessions.length > 0, `no step records under ${dir}`);
  });
  test(`${where} step records: a full render of each recorded request is the recorded request`, async () => {
    let same = 0;
    const different: string[] = [];
    for (const session of sessions) {
      const found = await replay(session, fullRender);
      same += found.same;
      for (const { n, why } of found.different) different.push(`${session.name} #${n}: ${why}`);
    }
    assert.deepEqual(different.slice(0, 5), [], `${different.length} of ${same + different.length} recorded requests differ`);
    assert.ok(same > 0);
  });
  // Each session's requests, replayed in order, are also joined from the request before
  // (stitch.ts): what was sent then, plus the appended messages numbered by counting on.
  // The hook reports how that compares with the full render it sent. A joined request
  // must be the same bytes; one that can't be joined must say why.
  test(`${where} step records: a request joined from the one before it is the fully rendered request`, async () => {
    const outcomes = new Map<string, number>();
    const wrong: string[] = [];
    for (const session of sessions) {
      const found = await replay(session, fullRender);
      found.reports.forEach((report, index) => {
        const joined = report.joined as { not?: string; error?: string; tail?: number; differ?: { at: number; in: string }; earlier_changed?: true } | undefined;
        const outcome = joined === undefined ? "not reported"
          : joined.not !== undefined ? `not joined: ${joined.not}${joined.error ? ` (${joined.error})` : ""}`
          : joined.differ ? `joined, differs in the ${joined.differ.in} part`
          : joined.earlier_changed ? "joined, an earlier message had changed" : "joined, same bytes";
        outcomes.set(outcome, (outcomes.get(outcome) ?? 0) + 1);
        if (joined?.differ || joined?.earlier_changed || joined?.not === "failed") wrong.push(`${session.name} request ${index + 1}: ${outcome}${joined.differ ? ` at message ${joined.differ.at}` : ""}`);
      });
    }
    const tally = [...outcomes].sort((a, b) => b[1] - a[1]).map(([outcome, count]) => `${count} ${outcome}`).join("; ");
    assert.deepEqual(wrong.slice(0, 8), [], tally);
    assert.ok((outcomes.get("joined, same bytes") ?? 0) > 0, tally);
    console.log(`${where}: ${tally}`);
  });
  // The same, with the module saying beside each full answer what its short answer would
  // be: the appended messages are then finished from the module's items for them, as a
  // short answer's request is, and compared with the full render.
  test(`${where} step records: a request joined from the module's items for its new messages is the fully rendered request`, async () => {
    const outcomes = new Map<string, number>();
    const wrong: string[] = [];
    for (const session of sessions) {
      const found = await replay(session, fullRender, "beside");
      assert.deepEqual(found.different.slice(0, 3), [], session.name);
      found.reports.forEach((report, index) => {
        const joined = report.joined as { not?: string; differ?: { at: number; in: string }; earlier_changed?: true; head_changed?: true } | undefined;
        const outcome = joined === undefined ? "not reported" : joined.not !== undefined ? `not joined: ${joined.not}`
          : joined.differ ? `joined, differs in the ${joined.differ.in} part` : joined.earlier_changed ? "joined, an earlier message had changed"
          : joined.head_changed ? "joined, the system text or tools had changed" : "joined, same bytes";
        outcomes.set(outcome, (outcomes.get(outcome) ?? 0) + 1);
        if (joined?.differ || joined?.earlier_changed || joined?.head_changed || joined?.not === "failed") wrong.push(`${session.name} request ${index + 1}: ${outcome}`);
      });
    }
    const tally = [...outcomes].sort((a, b) => b[1] - a[1]).map(([outcome, count]) => `${count} ${outcome}`).join("; ");
    assert.deepEqual(wrong.slice(0, 8), [], tally);
    assert.ok((outcomes.get("joined, same bytes") ?? 0) > 0, tally);
    console.log(`${where}, module's items: ${tally}`);
  });
  // With short answers on, a request whose plugin holds the last one is answered without
  // system text, tools or plan, and goes out joined. Every request must still be the
  // recorded one, byte for byte, and one that went out joined must have read nothing
  // from OpenCode.
  test(`${where} step records: with short answers, every request is the recorded request and a joined one reads no rows`, async () => {
    let same = 0;
    let short = 0;
    const different: string[] = [];
    const read: string[] = [];
    for (const session of sessions) {
      const found = await replay(session, fullRender, "on");
      same += found.same;
      for (const { n, why } of found.different) different.push(`${session.name} #${n}: ${why}`);
      found.renders.forEach((render, index) => {
        if (!render.short) return;
        short += 1;
        if (render.host_reads > 0) read.push(`${session.name} request ${index + 1} read the session's rows ${render.host_reads} times`);
      });
    }
    assert.deepEqual(different.slice(0, 5), [], `${different.length} of ${same + different.length} recorded requests differ`);
    assert.deepEqual(read.slice(0, 5), []);
    assert.ok(short > 0, "no request was answered short");
    console.log(`${where}, short answers: ${short} of ${same} requests went out joined`);
  });
}
