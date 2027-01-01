// The guards on a model request that has nothing to ask the module for.
//
// Most model requests only append to the one before: the plugin holds that request and
// joins the new messages to it. With the module's leave (`asks.act`), such a request goes
// out without a call to the module. These tests replay every recorded request that way
// and hold each one that went out unasked to three things:
//
// - it is the recorded request, byte for byte;
// - while the hook held it, the plugin called nobody: not the module, and not OpenCode
//   for the session's rows;
// - the hook returned inside the time budget.
//
// The records are the same-bytes test's (`step-records/`, and a folder of live sessions'
// records named by `THALAMUS_STEP_RECORDS`). The replay stands in for the module: it
// says before each request what the module's answers to the tool calls would have said
// (`replay.ts`, `toolAnswers`), the sends delivered with a call's result among them, so
// a request that carries such a send goes out unasked too.
import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { createThalamus } from "../index.ts";
import { recordedSessions, replay } from "./replay.ts";
import type { Make } from "./replay.ts";

const committed = join(import.meta.dirname, "step-records");
const local = process.env.THALAMUS_STEP_RECORDS;
const hook: Make = (call) => createThalamus({ call });

// The most the hook may hold a request that has nothing to ask for, at the 99th
// percentile, in milliseconds.
const BUDGET_MS = 10;
// The first such request this process runs also compiles the hook's code paths for the
// first time, once per OpenCode server process. Under 100 requests the 99th percentile
// is simply the slowest request, so that one request is held to its own bound instead
// of deciding the budget for the rest, and it is reported.
const FIRST_BUDGET_MS = 25;
// A busy computer can take the process off its processor in the middle of any request. So a
// request over the budget is replayed, at most this often, and its fastest time counts: one
// that the hook itself makes slow is slow every time.
const REPLAYS = 3;

for (const [where, dir] of [["committed", committed], ["local", local]] as const) {
  if (dir === undefined || !existsSync(dir)) continue;
  const sessions = recordedSessions(dir);
  test(`${where} step records: a request with nothing to ask for is the recorded request, calls nobody and returns inside ${BUDGET_MS} ms`, async () => {
    let same = 0;
    let unasked = 0;
    const different: string[] = [];
    const called: string[] = [];
    const held: { ms: number; cpu: number | undefined; messages: number; session: number; index: number }[] = [];
    let first: number | undefined;
    let firstCpu: number | undefined;
    // The largest request that went out unasked, in messages, and the hook's time for
    // the largest ones: the budget is for a long session, not only for the short ones.
    let largest = 0;
    const LARGE = 1_000;
    for (const [at, session] of sessions.entries()) {
      const found = await replay(session, hook, "on", true);
      same += found.same;
      for (const { n, why } of found.different) different.push(`${session.name} #${n}: ${why}`);
      // The hook says in its report which requests it sent without asking, so a request
      // that calls the module after deciding not to ask is still held to calling nobody.
      assert.equal(found.reports.length, found.renders.length, `${session.name}: a report for each request`);
      found.renders.forEach((render, index) => {
        const asked = found.reports[index].asked as { unasked_at_ms?: number } | undefined;
        if (typeof asked?.unasked_at_ms !== "number") return;
        unasked += 1;
        largest = Math.max(largest, render.messages);
        if (first === undefined) {
          first = render.hook_ms;
          firstCpu = render.cpu_ms;
        } else {
          held.push({ ms: render.hook_ms, cpu: render.cpu_ms, messages: render.messages, session: at, index });
        }
        const routes = Object.entries(render.calls).map(([route, count]) => `${route} x${count}`);
        if (render.host_reads > 0) routes.push(`the session's rows x${render.host_reads}`);
        if (routes.length) called.push(`${session.name} request ${index + 1}: ${routes.join(", ")}`);
      });
    }
    assert.deepEqual(different.slice(0, 5), [], `${different.length} of ${same + different.length} recorded requests differ`);
    assert.deepEqual(called.slice(0, 5), [], `${called.length} of ${unasked} unasked requests called someone while the hook held them`);
    assert.ok(unasked > 0, "no request went out without asking");
    for (let again = 1; again < REPLAYS; again += 1) {
      const over = held.filter((request) => request.ms > BUDGET_MS);
      for (const session of new Set(over.map((request) => request.session))) {
        const { renders } = await replay(sessions[session], hook, "on", true);
        for (const request of over) {
          const render = renders[request.index];
          if (request.session !== session || render.hook_ms >= request.ms) continue;
          request.ms = render.hook_ms;
          request.cpu = render.cpu_ms;
        }
      }
    }
    held.sort((a, b) => a.ms - b.ms);
    const at = (share: number) => held.length ? held[Math.min(held.length - 1, Math.floor(held.length * share))].ms : 0;
    const slowestCpu = held.at(-1)?.cpu;
    const large = held.filter((request) => request.messages >= LARGE).map((request) => request.ms);
    const line = `${unasked} of ${same} requests went out without asking; the first took ${first!.toFixed(2)} ms; the rest: hook time median ${at(0.5).toFixed(2)} ms, p99 ${at(0.99).toFixed(2)} ms, longest ${(held.at(-1)?.ms ?? 0).toFixed(2)} ms`
      + `; largest request ${largest} messages, ${large.length} of ${LARGE} messages or more${large.length ? `, the slowest of those ${large.at(-1)!.toFixed(2)} ms` : ""}`
      + `; process CPU: first ${firstCpu?.toFixed(2) ?? "unknown"} ms, slowest later request ${slowestCpu?.toFixed(2) ?? "unknown"} ms`;
    // It can't be replayed, because the code is compiled by then. On a busy machine other processes
    // take part of its time, so it counts by what this process used when that is less.
    assert.ok(Math.min(first!, firstCpu ?? first!) <= FIRST_BUDGET_MS, line);
    assert.ok(at(0.99) <= BUDGET_MS, line);
    // The committed records hold a long session; a folder of local records need not.
    if (where === "committed") {
      assert.ok(large.length > 0, `no request of ${LARGE} messages or more went out unasked: ${line}`);
      assert.ok(large.at(-1)! <= BUDGET_MS, line);
    }
    console.log(`${where}, unasked: ${line}`);
  });
}
