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
  // A request whose plugin holds the last one is answered without system text, tools or
  // plan, and goes out joined from what was sent then plus the appended messages. The
  // records are full renders (a recorded session always renders in full, record.ts), so
  // every request, joined or not, must be the recorded one byte for byte, and one that
  // went out joined must have read nothing from OpenCode.
  test(`${where} step records: a joined request is the recorded full render and reads no rows`, async () => {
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
