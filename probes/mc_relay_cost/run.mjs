import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { makePayload, SIZES } from "./payload.mjs";
import { CAP, DirectClient, httpExchange } from "./transport.mjs";
import { measurePair, validateCounts } from "./measurement.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const args = process.argv.slice(2);
function option(name, fallback) {
  const index = args.indexOf(`--${name}`);
  return index === -1 ? fallback : args[index + 1];
}
const smoke = args.includes("--smoke");
const runs = smoke ? 2 : Number(option("runs", 400));
const warmup = smoke ? 1 : Number(option("warmup", 50));
const cpuRuns = smoke ? 2 : Number(option("cpu-runs", 200));
validateCounts({ runs, warmup, cpuRuns, smoke });

const httpRoutes = { http_echo: "/echo", relay: "/transform", chained: "/chain" };
const comparisons = [
  { name: "mixed_transport", baseline: "direct", candidate: "relay" },
  { name: "http_echo_to_relay", baseline: "http_echo", candidate: "relay" },
  { name: "relay_to_chained", baseline: "relay", candidate: "chained" },
];

function version(command, args) {
  return execFileSync(command, args, { encoding: "utf8" }).trim();
}

async function startServer(socketPath) {
  const binary = option("server", path.join(here, "target/release/mc-relay-cost"));
  const child = spawn(binary, [socketPath], { stdio: ["ignore", "pipe", "pipe"] });
  let stderr = "";
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  const ready = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => { child.kill(); reject(new Error("Server startup timed out")); }, 20_000);
    let text = "";
    child.once("error", (error) => { clearTimeout(timer); reject(error); });
    child.once("exit", (code) => { clearTimeout(timer); reject(new Error(`Server exited ${code}: ${stderr}`)); });
    child.stdout.on("data", (chunk) => {
      text += chunk;
      if (text.includes("\n")) {
        clearTimeout(timer);
        try { resolve(JSON.parse(text.split("\n")[0])); }
        catch (error) { child.kill(); reject(error); }
      }
    });
  });
  return { child, ready, stderr: () => stderr };
}

async function stats(origin) {
  const response = await fetch(`${origin}/stats`, { signal: AbortSignal.timeout(15_000) });
  assert.equal(response.status, 200);
  return response.json();
}

async function trial(mode, payload, direct, origin) {
  const start = performance.now();
  const text = JSON.stringify(payload);
  if (Buffer.byteLength(text, "utf8") > CAP) throw new Error("Payload exceeds cap");
  const deadline = start + 15_000;
  const response = mode === "direct"
    ? await direct.exchange(text, payload.request_id, deadline)
    : await httpExchange(origin, text, payload.request_id, deadline, httpRoutes[mode]);
  const milliseconds = performance.now() - start;
  // Identity verification is outside the latency clock, and does not stringify the reply.
  assert.equal(response.text, text, "Echo did not preserve every byte");
  assert.equal(response.reply.messages.length, payload.messages.length);
  return milliseconds;
}

async function cpuBatch(mode, payload, direct, origin) {
  const before = await stats(origin);
  const nodeBefore = process.cpuUsage();
  for (let index = 0; index < cpuRuns; index++) await trial(mode, payload, direct, origin);
  const node = process.cpuUsage(nodeBefore);
  const after = await stats(origin);
  return {
    runs: cpuRuns,
    node_user_us_per_request: node.user / cpuRuns,
    node_system_us_per_request: node.system / cpuRuns,
    rust_user_us_per_request: (after.user_us - before.user_us) / cpuRuns,
    rust_system_us_per_request: (after.system_us - before.system_us) / cpuRuns,
  };
}

// macOS has a short AF_UNIX path limit; /tmp avoids its longer per-user temp path.
// mkdtemp creates a private directory; the payload and bearer token are synthetic.
const directory = await mkdtemp(path.join(process.platform === "darwin" ? "/tmp" : os.tmpdir(), "mc-relay-"));
const socketPath = path.join(directory, "echo.sock");
let server;
let direct;
try {
  server = await startServer(socketPath);
  direct = await DirectClient.connect(socketPath);
  const started = new Date().toISOString();
  const host = {
    platform: process.platform, release: os.release(), arch: process.arch,
    cpu: os.cpus()[0].model, logical_cpus: os.cpus().length, memory_bytes: os.totalmem(),
    node: process.version, cargo: version("cargo", ["--version"]), rustc: version("rustc", ["--version"]),
    uptime_before: version("uptime", []), loadavg_before: os.loadavg(),
  };
  const initialStats = await stats(server.ready.origin);
  const measurements = [];
  for (let sizeIndex = 0; sizeIndex < SIZES.length; sizeIndex++) {
    const size = SIZES[sizeIndex];
    const payload = makePayload(size.bytes);
    assert.equal(Buffer.byteLength(JSON.stringify(payload)), size.bytes);
    const loadavgBefore = os.loadavg();
    const paired = {};
    for (const { name, baseline, candidate } of comparisons) {
      const before = os.loadavg();
      paired[name] = {
        ...await measurePair({ baseline, candidate, runs, warmup,
          trial: (arm) => trial(arm, payload, direct, server.ready.origin) }),
        loadavg_before: before, loadavg_after: os.loadavg(),
      };
      const result = paired[name];
      console.log(`${size.label} ${name}: ${baseline} ${result.baseline.p50_ms.toFixed(3)}/${result.baseline.p99_ms.toFixed(3)} ms, ${candidate} ${result.candidate.p50_ms.toFixed(3)}/${result.candidate.p99_ms.toFixed(3)} ms, paired added ${result.paired_added.p50_ms.toFixed(3)}/${result.paired_added.p99_ms.toFixed(3)} ms (p50/p99)`);
    }
    const cpu = {};
    const arms = ["direct", "relay", "http_echo", "chained"];
    const cpuOrder = sizeIndex % 2 === 0 ? arms : arms.toReversed();
    for (const mode of cpuOrder) cpu[mode] = await cpuBatch(mode, payload, direct, server.ready.origin);
    const mixed = paired.mixed_transport;
    const measurement = {
      ...size, messages: payload.messages.length, warmup_per_path: warmup, runs_per_path: runs,
      comparison: "mixed_transport",
      direct: mixed.baseline, relay: mixed.candidate, paired_added: mixed.paired_added,
      marginal_quantile_difference: mixed.marginal_quantile_difference,
      comparisons: {
        http_echo_to_relay: paired.http_echo_to_relay,
        relay_to_chained: paired.relay_to_chained,
      },
      cpu, loadavg_before: loadavgBefore, loadavg_after: os.loadavg(),
      samples: {
        direct_ms: mixed.samples.baseline_ms, relay_ms: mixed.samples.candidate_ms,
        added_ms: mixed.samples.added_ms,
      },
    };
    measurements.push(measurement);
  }
  const finalStats = await stats(server.ready.origin);
  const expectedPerPath = SIZES.length * (warmup + runs + cpuRuns);
  const expectedRelay = SIZES.length * (3 * (warmup + runs) + cpuRuns);
  assert.equal(finalStats.relay_requests, expectedRelay);
  assert.equal(finalStats.chained_requests, expectedPerPath);
  assert.equal(finalStats.second_relay_requests, expectedPerPath);
  assert.equal(finalStats.http_echo_requests, expectedPerPath);
  assert.equal(finalStats.echo_requests, 2 * expectedPerPath + expectedRelay);
  const report = {
    started, finished: new Date().toISOString(), smoke, host,
    uptime_after: version("uptime", []), loadavg_after: os.loadavg(),
    config: { runs, warmup, cpu_runs: cpuRuns, comparisons,
      paired_order: "adjacent pairs alternating baseline/candidate then candidate/baseline for each comparison",
      rust_worker_threads: 2 },
    initial_server_stats: initialStats, final_server_stats: finalStats, measurements,
  };
  if (!smoke || args.includes("--output")) {
    const output = path.resolve(option("output", path.join(here, "results-controlled.json")));
    await writeFile(output, `${JSON.stringify(report, null, 2)}\n`);
    console.log(`Raw results: ${output}`);
  }
  console.log(`Verified ${expectedPerPath} direct + ${expectedRelay} relay + ${expectedPerPath} HTTP echo + ${expectedPerPath} chained byte-identical exchanges; HTTP TCP connections accepted: ${finalStats.http_connections}`);
} finally {
  direct?.close();
  if (server) {
    const exited = once(server.child, "exit");
    server.child.kill("SIGTERM");
    await exited;
    if (server.stderr()) console.error(server.stderr());
  }
  await rm(path.dirname(socketPath), { recursive: true, force: true });
}
