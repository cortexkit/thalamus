#!/usr/bin/env node
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { once } from "node:events";
import { createRenderer } from "../../pi-extension/thalamus/head/render.mjs";
import { registerWindow, createWindow } from "../../pi-extension/thalamus/head/window.mjs";
import { createStepCost, assertStepCost } from "../../pi-extension/thalamus/head/cost.mjs";
import * as piHelpers from "../../pi-extension/thalamus/test/cost-helpers.mjs";
import { entry, entryId, ReadOnlySessionManager, seed, writer } from "./session.mjs";

const TEST = "runner::tests_pi_step_cost::pi_step_counters_do_not_depend_on_session_length";
const self = fileURLToPath(import.meta.url);
const root = fileURLToPath(new URL("../../", import.meta.url));
const option = (name, fallback) => {
  const index = process.argv.indexOf(name);
  return index < 0 ? fallback : process.argv[index + 1];
};
const median = (xs) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)];
const max = (xs) => Math.max(...xs);
const mib = (bytes) => (bytes / 1024 / 1024).toFixed(2);

function buildModule() {
  const built = spawnSync("cargo", ["test", "--release", "--locked", "-p", "thalamus-harness-module",
    "--features", "test-support", "--lib", "--no-run", "--message-format=json"],
  { cwd: root, encoding: "utf8", maxBuffer: 32 * 1024 * 1024 });
  process.stderr.write(built.stderr ?? "");
  assert.equal(built.status, 0, built.error?.message ?? "release build failed");
  const artifacts = built.stdout.split("\n").filter(Boolean).map((line) => JSON.parse(line));
  const binary = artifacts.findLast((row) => row.reason === "compiler-artifact" && row.target.name === "thalamus_harness_module" && row.executable)?.executable;
  assert.ok(binary, "missing release test executable");
  return binary;
}

function moduleDriver(binary) {
  const child = spawn(binary, ["--exact", TEST, "--nocapture"], { cwd: root,
    env: { ...process.env, THALAMUS_PI_COST_DRIVER: "1" }, stdio: ["pipe", "pipe", "inherit"] });
  let pending;
  let failure;
  const done = once(child, "exit");
  child.on("exit", (code, signal) => {
    failure = new Error(`module exited: code=${code} signal=${signal}`);
    pending?.reject(failure);
    pending = undefined;
  });
  createInterface({ input: child.stdout }).on("line", (line) => {
    const start = line.indexOf("PI_COST ");
    if (start < 0) return;
    const reply = JSON.parse(line.slice(start + 8));
    assert.ok(pending, "unsolicited module reply");
    pending.resolve(reply);
    pending = undefined;
  });
  const request = (value) => new Promise((resolve, reject) => {
    if (failure) return reject(failure);
    assert.equal(pending, undefined, "overlapping module requests");
    pending = { resolve, reject };
    child.stdin.write(JSON.stringify(value) + "\n");
  });
  return { pid: child.pid, request,
    async close() {
      child.stdin.end(JSON.stringify({ op: "quit" }) + "\n");
      const [code, signal] = await done;
      assert.equal(code, 0, `module signal ${signal}`);
    },
    kill: () => child.kill("SIGKILL") };
}

function rss(pid) {
  const status = readFileSync(`/proc/${pid}/status`, "utf8");
  return Number(/^VmRSS:\s+(\d+) kB$/m.exec(status)?.[1]) * 1024;
}

async function drain(queue) {
  let timeout;
  try {
    await Promise.race([queue.idle(), new Promise((_, reject) => {
      timeout = setTimeout(() => reject(new Error("module queue did not drain within 30s")), 30_000);
    })]);
  } finally { clearTimeout(timeout); }
}

async function runCase(count, binary) {
  assert.equal(process.platform, "linux", "the cost gate runs on Linux");
  assert.equal(typeof global.gc, "function", "run cases with --expose-gc");
  const scratch = resolve(root, "target/scratch");
  mkdirSync(scratch, { recursive: true });
  const dir = mkdtempSync(`${scratch}/pi-cost-`);
  const path = resolve(dir, "session.jsonl");
  seed(path, count);
  const manager = new ReadOnlySessionManager(path, count);
  const append = writer(path);
  const module = moduleDriver(binary);
  let window;
  let finished = false;
  try {
    const opened = await module.request({ op: "seed", path });
    const cost = createStepCost();
    const handlers = new Map();
    const pi = { on: (name, handler) => handlers.set(name, handler) };
    const session = { connection: {}, initial: opened };
    let attachment = true;
    let batchCounters = [];
    const client = cost.client({
      async batch(batch) {
        // The store is already seeded. Initial recovery therefore replays those
        // entries idempotently, rather than starting a new admission or lineage.
        if (batch.resync) {
          assert.ok(attachment, "unexpected resync during a steady-state step");
          batch = { ...batch, resync: undefined };
        }
        const reply = await module.request({ op: "batch", batch });
        batchCounters.push(reply.counters);
        return reply.ack;
      },
      async probe() { throw new Error("unexpected_retry"); },
      async chunk() { throw new Error("unexpected_chunk"); },
    });
    const registered = registerWindow(pi, { head: { session: () => session },
      create: () => createWindow({ client, initial: opened, renderer: createRenderer({
        entryToMessages: piHelpers.sessionEntryToContextMessages,
        project: cost.projection(piHelpers.buildSessionProjection), convertToLlm: piHelpers.convertToLlm }) }) });
    const ctx = { sessionManager: cost.manager(manager) };
    const first = handlers.get("context")({ messages: [] }, ctx);
    window = registered.window(manager.getSessionId());
    await drain(window.queue);
    attachment = false;
    const initialEntries = Array.from({ length: count > 1000 ? 1001 : 1000 }, (_, i) =>
      manager.getEntry(entryId((count > 1000 ? count - 1001 : 0) + i)));
    const projection = piHelpers.buildSessionProjection(initialEntries, manager.getLeafId(),
      new Map(initialEntries.map((row) => [row.id, row])));
    const baseline = projection.entries.flatMap(({ messages }) => messages);
    const initialWindow = baseline.length;
    assert.equal(first.messages.length, initialWindow);
    const measurements = [];
    for (let step = 0; step < 350; step++) {
      const delta = step % 3 + 1;
      for (let d = 0; d < delta; d++) {
        const row = entry(manager.count);
        append.append(row);
        manager.count++;
        baseline.push(...piHelpers.sessionEntryToContextMessages(row));
      }
      // Pi clones its provider window before invoking extensions. Keep that
      // elapsed time outside both our hook and completed-step measurements.
      const cloneStart = performance.now();
      const messages = structuredClone(baseline);
      const cloneMs = performance.now() - cloneStart;
      batchCounters = [];
      const start = performance.now();
      const measured = cost.hook(() => {
        if (process.env.THALAMUS_PI_COST_RED_GET_BRANCH === "1") ctx.sessionManager.getBranch();
        return handlers.get("context")({ messages }, ctx);
      });
      await drain(window.queue);
      const completedMs = performance.now() - start;
      assert.equal(batchCounters.length, 1, "one completed ingest per step");
      const counters = batchCounters[0];
      assertStepCost(measured.counters, delta, counters.store_rows_read);
      assert.equal(counters.store_rows_written, delta, "recorder must observe actual entry writes");
      assert.equal(counters.host_history_reads, 0);
      assert.equal(counters.shim_sync_calls, 0);
      assert.equal(measured.result.messages.length, baseline.length);
      if (step >= 50) {
        global.gc();
        measurements.push({ step: step - 50, delta, hookMs: measured.elapsedMs, completedMs, cloneMs,
          counters: measured.counters, rowsRead: counters.store_rows_read, rowsWritten: counters.store_rows_written,
          moduleRss: rss(module.pid), nodeHeap: process.memoryUsage().heapUsed });
      }
    }
    await module.close();
    finished = true;
    return { count, warmup: 50, steps: measurements.length, initialWindow,
      hookMedianMs: median(measurements.map((s) => s.hookMs)),
      completedMedianMs: median(measurements.map((s) => s.completedMs)),
      cloneMedianMs: median(measurements.map((s) => s.cloneMs)),
      moduleRss: max(measurements.map((s) => s.moduleRss)),
      nodeHeap: max(measurements.map((s) => s.nodeHeap)), measurements };
  } finally {
    window?.queue.close();
    if (!finished) module.kill();
    manager.close();
    append.close();
    rmSync(dir, { recursive: true, force: true });
  }
}

function report(a, b) {
  assert.equal(a.steps, 300);
  assert.equal(b.steps, 300);
  for (let i = 0; i < a.steps; i++) {
    assert.equal(a.measurements[i].delta, b.measurements[i].delta);
    assert.deepEqual(a.measurements[i].counters, b.measurements[i].counters);
    assert.equal(a.measurements[i].rowsRead, b.measurements[i].rowsRead);
  }
  const checks = {
    hookMedian: b.hookMedianMs <= 2 * a.hookMedianMs,
    completedMedian: b.completedMedianMs <= 2 * a.completedMedianMs,
    moduleRss: b.moduleRss <= 1.10 * a.moduleRss + 8 * 1024 * 1024,
    nodeHeap: b.nodeHeap <= 1.10 * a.nodeHeap + 8 * 1024 * 1024,
  };
  const rows = [
    ["Hook median (ms)", a.hookMedianMs.toFixed(4), b.hookMedianMs.toFixed(4), "B ≤ 2 × A"],
    ["Completed step median, excluding Pi clone (ms)", a.completedMedianMs.toFixed(4), b.completedMedianMs.toFixed(4), "B ≤ 2 × A"],
    ["Pi clone baseline median (ms)", a.cloneMedianMs.toFixed(4), b.cloneMedianMs.toFixed(4), "reported, not gated"],
    ["Module RSS maximum (MiB)", mib(a.moduleRss), mib(b.moduleRss), "B ≤ 1.10 × A + 8 MiB"],
    ["Node heap maximum, after GC (MiB)", mib(a.nodeHeap), mib(b.nodeHeap), "B ≤ 1.10 × A + 8 MiB"],
    ...[1, 2, 3].map((delta) => [ `getEntry / rows read, Δ=${delta}`,
      ...[a, b].map((c) => { const steps = c.measurements.filter((s) => s.delta === delta);
        return `${max(steps.map((s) => s.counters.getEntry))} / ${max(steps.map((s) => s.rowsRead))}`; }), "≤ Δ+1 / Δ+4; identical per step" ]),
    ["getBranch / buildSessionProjection / getEntries", "0 / 0 / 0", "0 / 0 / 0", "every step"],
    ["Serialized messages / module calls inside hook", "0 / 0", "0 / 0", "every step; no async hooks"],
  ];
  return { checks, markdown: "# Pi step cost gate\n\nLinux 4 vCPUs; release-built real module, pinned Pi helpers, fake ExtensionAPI and read-only JSONL manager. 50 warm-up + 300 measured steps each, Δ=1–3.\n\n"
    + "| Metric | A: 1,000, no cut | B: 150,000, cuts, W=1,000 | Gate |\n|---|---:|---:|---|\n"
    + rows.map((r) => `| ${r.join(" | ")} |`).join("\n") + `\n\nChecks: ${JSON.stringify(checks)}\n` };
}

const out = resolve(option("--out", ".cortexkit/internal-docs/investigations/pi-step-cost"));
mkdirSync(out, { recursive: true });
const binary = option("--module-bin") ?? buildModule();
if (process.argv.includes("--case")) {
  const count = Number(option("--case"));
  writeFileSync(resolve(out, `${count}.json`), JSON.stringify(await runCase(count, binary), null, 2) + "\n");
} else {
  for (const n of [1000, 150_000]) {
    const child = spawnSync(process.execPath, ["--expose-gc", self, "--case", String(n), "--module-bin", binary, "--out", out],
      { cwd: root, stdio: "inherit", timeout: 20 * 60 * 1000 });
    assert.equal(child.status, 0, `case N=${n} failed: ${child.error?.message ?? child.signal}`);
  }
  const [a, b] = [1000, 150_000].map((n) => JSON.parse(readFileSync(resolve(out, `${n}.json`), "utf8")));
  const result = report(a, b);
  writeFileSync(resolve(out, "report.md"), result.markdown);
  console.log(result.markdown);
  assert.ok(Object.values(result.checks).every(Boolean), "Pi cost gate failed; see report.md");
  console.log("PI_STEP_COST_OK");
}
