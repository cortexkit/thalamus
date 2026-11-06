import test from "node:test";
import assert from "node:assert/strict";
import { closeSync, fstatSync, mkdtempSync, openSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { registerLifecycle, LIFECYCLE_PROTOCOL } from "../lifecycle.ts";
import { takeLaunchSettings } from "../launch.ts";
import type { ExtensionAPI } from "../host.ts";
import type { LaunchSettings } from "../launch.ts";
import { fake } from "./fakes.ts";
import type { Observed } from "./fakes.ts";

// Pi's settings as a test writes them, any field of which a test may change.
type Settings = Record<string, unknown>;
type Hook = (event?: unknown, ctx?: unknown) => unknown;

const safe = (): Settings => ({ compaction: { enabled: false }, retry: { enabled: false }, cacheWarming: "off", steeringMode: "all" });
// Launch settings with only the fields the lifecycle reads.
const settings = fake<LaunchSettings>({ version: "1.3.0", lifecycle: { generation: "7", agentDir: "/private/agent" } });
function fixture({ effective = safe(), global = safe(), trusted = false }: { effective?: Settings; global?: Settings; trusted?: boolean } = {}) {
  const hooks = new Map<string, Hook>();
  const notices: Observed[] = [];
  let aborts = 0;
  const pi = fake<ExtensionAPI>({ on: (name: string, fn: Hook) => hooks.set(name, fn), getSettings: () => effective });
  const ctx = { abort: () => { aborts++; }, isProjectTrusted: () => trusted,
    sessionManager: { getSessionId: () => "native-bound" }, ui: { notify: (message: string) => notices.push(JSON.parse(message)) } };
  registerLifecycle(pi, settings, { readGlobal: () => global });
  return { hooks, notices, ctx, aborts: () => aborts };
}

test("managed lifecycle proves its version generation capabilities and effective settings", () => {
  const f = fixture();
  f.hooks.get("session_start")!({}, f.ctx);
  assert.deepEqual(f.notices, [{ type: "thalamus_lifecycle", protocol: LIFECYCLE_PROTOCOL, version: "1",
    pi_version: "1.3.0", generation: "7", session_id: "native-bound",
    capabilities: { settings_assertion: true, no_turns: true, token_fd_closed: true },
    effective_settings: safe(), global_settings: safe(), project_trusted: false }]);
  assert.equal(f.aborts(), 0);
});

test("managed lifecycle refuses every effective or global settings drift and project trust", () => {
  for (const [key, value] of [["compaction", { enabled: true }], ["retry", { enabled: true }], ["cacheWarming", "streaming"], ["steeringMode", "one-at-a-time"]] as [string, unknown][]) {
    for (const scope of ["effective", "global"]) {
      const config = safe(); config[key] = value;
      const f = fixture({ [scope]: config });
      f.hooks.get("session_start")!({}, f.ctx);
      assert.equal(f.notices[0].failure, "settings_drift", `${scope}.${key} admitted`);
      assert.equal(f.aborts(), 1);
      assert.equal(f.notices[0].capabilities, undefined);
    }
  }
  const f = fixture({ trusted: true });
  f.hooks.get("session_start")!({}, f.ctx);
  assert.equal(f.notices[0].failure, "settings_drift");
});

test("managed lifecycle never authorizes model or tool traffic even when Pi swallows exceptions", () => {
  const f = fixture();
  f.hooks.get("session_start")!({}, f.ctx);
  let requests = 0;
  // The host continues after exceptions just as Pi does. Only abort can stop dispatch.
  for (const hook of ["before_agent_start", "context_with_system", "before_provider_request"]) {
    const before = f.aborts();
    try { f.hooks.get(hook)!({}, f.ctx); } catch { /* Host catches extension exceptions. */ }
    if (f.aborts() === before) requests++;
  }
  assert.equal(requests, 0, "lifecycle-only hooks permitted provider traffic");
  assert.deepEqual(f.hooks.get("tool_call")!({}, f.ctx), { block: true, reason: "managed_turns_disabled", terminate: true });
  assert.equal(f.aborts(), 4);
});

test("managed lifecycle vetoes native compaction warming and uncoordinated branches", () => {
  const f = fixture();
  assert.deepEqual(f.hooks.get("cache_warming_decision")!(), { action: "stop" });
  for (const hook of ["session_before_compact", "session_before_switch", "session_before_fork", "session_before_tree"]) {
    assert.deepEqual(f.hooks.get(hook)!(), { cancel: true });
  }
});

test("managed launch scrubs lifecycle variables and closes the real token descriptor before handshake", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "pi-lifecycle-token-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, "bearer");
  writeFileSync(path, "private-bearer\n");
  const fd = openSync(path, "r");
  t.after(() => { try { closeSync(fd); } catch { /* Already closed by launch consumption. */ } });
  const env = { THALAMUS_PI_VERSION: "1.3.0", THALAMUS_PI_LIFECYCLE_GENERATION: "7", PI_CODING_AGENT_DIR: dir,
    THALAMUS_BRIDGE_URL: "http://127.0.0.1:9", THALAMUS_BRIDGE_TOKEN_FD: String(fd) };
  const taken = takeLaunchSettings(env);
  assert.equal(taken.settings!.token, "private-bearer");
  assert.deepEqual(taken.settings!.lifecycle, { generation: "7", agentDir: dir });
  assert.deepEqual(env, { PI_CODING_AGENT_DIR: dir }, "launch variables survived token consumption");
  assert.throws(() => fstatSync(fd), { code: "EBADF" }, "token descriptor remained open");
});
