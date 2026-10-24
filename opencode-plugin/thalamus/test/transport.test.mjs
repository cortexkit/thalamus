import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import http from "node:http";
import test from "node:test";
import { exchange, MAX_TOKEN_BYTES, settingsFromEnv } from "../transport.mjs";

const TRANSPORT = new URL("../transport.mjs", import.meta.url).href;
const BASE = { THALAMUS_BRIDGE_URL: "http://127.0.0.1:12345", THALAMUS_OPENCODE_VERSION: "2.0.26" };

// Runs `script` in a fresh Node process whose descriptor 3 is a pipe holding `token`, the way
// the host hands the token to OpenCode, and returns what the script printed as JSON.
function withTokenPipe(token, script) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
      stdio: ["ignore", "pipe", "inherit", "pipe"],
      env: { PATH: process.env.PATH, TRANSPORT },
    });
    let output = "";
    child.stdout.on("data", (chunk) => { output += chunk; });
    child.on("error", reject);
    child.on("close", (code) => {
      if (code !== 0) reject(new Error(`child exited ${code}: ${output}`));
      else resolve(JSON.parse(output));
    });
    child.stdio[3].end(token);
  });
}

const READ_TWICE = `
import { fstatSync } from "node:fs";
const { settingsFromEnv } = await import(process.env.TRANSPORT);
// A second copy of the module, as a plugin reload would load, must reuse the first read.
const again = await import(process.env.TRANSPORT + "?reloaded");
const env = { THALAMUS_BRIDGE_URL: "http://127.0.0.1:12345", THALAMUS_OPENCODE_VERSION: "2.0.26",
  THALAMUS_BRIDGE_TOKEN_FD: "3" };
const first = settingsFromEnv(env).token;
const second = again.settingsFromEnv(env).token;
let closed = false;
try { fstatSync(3); } catch (error) { closed = error.code === "EBADF"; }
console.log(JSON.stringify({ first, second, closed }));
`;

test("token is read once from the inherited descriptor, which is then closed", async () => {
  const result = await withTokenPipe("pipe-token-0123", READ_TWICE);
  assert.deepEqual(result, { first: "pipe-token-0123", second: "pipe-token-0123", closed: true });
});

const ENV_AND_PIPE = `
import { fstatSync } from "node:fs";
const { settingsFromEnv } = await import(process.env.TRANSPORT);
let code = null;
try {
  settingsFromEnv({ THALAMUS_BRIDGE_URL: "http://127.0.0.1:12345", THALAMUS_OPENCODE_VERSION: "2.0.26",
    THALAMUS_BRIDGE_TOKEN_FD: "3", THALAMUS_BRIDGE_TOKEN: "environment-token" });
} catch (error) { code = error.code; }
let closed = false;
try { fstatSync(3); } catch (error) { closed = error.code === "EBADF"; }
console.log(JSON.stringify({ code, closed }));
`;

test("a token in the environment refuses even beside a descriptor, which is still closed", async () => {
  assert.deepEqual(await withTokenPipe("pipe-token-0123", ENV_AND_PIPE), { code: "bridge_token_in_environment", closed: true });
});

test("a launch with the token only in the environment refuses", () => {
  assert.throws(
    () => settingsFromEnv({ ...BASE, THALAMUS_BRIDGE_TOKEN: "environment-token" }),
    { code: "bridge_token_in_environment" },
    "a launch with the token only in the environment must refuse",
  );
});

for (const value of ["", "bad token"]) {
  test(`an environment token ${JSON.stringify(value)} refuses with the leak code`, () => {
    assert.throws(() => settingsFromEnv({ ...BASE, THALAMUS_BRIDGE_TOKEN: value }), { code: "bridge_token_in_environment" });
  });
}

test("a launch without a token descriptor refuses", () => {
  assert.throws(() => settingsFromEnv(BASE), { code: "invalid_launch_settings" });
});

const REFUSAL = `
const { settingsFromEnv } = await import(process.env.TRANSPORT);
let code = null;
try { settingsFromEnv({ THALAMUS_BRIDGE_URL: "http://127.0.0.1:12345", THALAMUS_OPENCODE_VERSION: "2.0.26", THALAMUS_BRIDGE_TOKEN_FD: "3" }); }
catch (error) { code = error.code; }
console.log(JSON.stringify({ code }));
`;

for (const [label, token] of [
  ["empty", ""],
  ["whitespace", "bad token"],
  ["trailing newline", "token\n"],
  ["oversized", "x".repeat(MAX_TOKEN_BYTES + 1)],
]) {
  test(`a ${label} token from the descriptor is refused`, async () => {
    assert.deepEqual(await withTokenPipe(token, REFUSAL), { code: "invalid_launch_settings" });
  });
}

for (const fd of ["", "0", "2", "-3", "3.0", "1234567890", " 3"]) {
  test(`descriptor ${JSON.stringify(fd)} is refused without reading`, () => {
    let read = false;
    assert.throws(
      () => settingsFromEnv({ ...BASE, THALAMUS_BRIDGE_TOKEN_FD: fd }, { readToken: () => { read = true; return "x"; } }),
      { code: "invalid_launch_settings" },
    );
    assert.equal(read, false);
  });
}

test("a descriptor that cannot be read is refused", () => {
  assert.throws(
    () => settingsFromEnv({ ...BASE, THALAMUS_BRIDGE_TOKEN_FD: "3" }, { readToken: () => null }),
    { code: "invalid_launch_settings" },
  );
});

test("launch settings carry the private shim state directory and refuse a relative one", () => {
  const env = { ...BASE, THALAMUS_BRIDGE_TOKEN_FD: "3", THALAMUS_BRIDGE_STATE_DIRECTORY: "/private/launch/state/thalamus/shim" };
  const options = { readToken: () => "pipe-token" };
  assert.equal(settingsFromEnv(env, options).stateDirectory, env.THALAMUS_BRIDGE_STATE_DIRECTORY);
  assert.throws(() => settingsFromEnv({ ...env, THALAMUS_BRIDGE_STATE_DIRECTORY: ".state" }, options), {code:"invalid_launch_settings"});
});

test("a deadline whose timer fires before the clock reaches it is still a deadline", async (t) => {
  // A module that accepts the request and never answers.
  const server = http.createServer(() => {});
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => {
    server.closeAllConnections();
    server.close(resolve);
  }));
  const settings = { origin: `http://127.0.0.1:${server.address().port}`, token: "token" };
  // `exchange` reads the clock once to arm its abort timer at 200 ms. `within` reads it again,
  // sees 150 and arms the shorter 50 ms timer, which fires while the clock still reads below
  // the deadline, as a timer firing early on a loaded host does.
  const readings = [0, 150];
  const now = () => (readings.length > 1 ? readings.shift() : readings[0]);
  await assert.rejects(
    exchange(settings, "/bridge/v2/admit", { request_id: "r" }, 200, now),
    (error) => error.code === "deadline",
  );
});
