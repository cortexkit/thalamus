import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import net from "node:net";
import { test } from "node:test";
import launchBoundary from "./launch.mjs";

test("authenticated bridge consumes private fd and gates every request hook", async () => {
  const read = fs.readFileSync;
  const close = fs.closeSync;
  const connect = net.createConnection;
  const priorFd = process.env.THALAMUS_OMP_TOKEN_FD;
  const priorBridge = process.env.THALAMUS_OMP_BRIDGE;
  const priorModel = process.env.THALAMUS_OMP_MODEL_BASE_URL;
  let closed = false;
  let handshake;
  try {
    process.env.THALAMUS_OMP_TOKEN_FD = "42";
    process.env.THALAMUS_OMP_BRIDGE = "/private/bridge.sock";
    process.env.THALAMUS_OMP_MODEL_BASE_URL = "http://127.0.0.1:1234/v1";
    fs.readFileSync = (fd, encoding) => {
      assert.equal(fd, 42);
      assert.equal(encoding, "utf8");
      return "private-pipe-secret";
    };
    fs.closeSync = (fd) => { assert.equal(fd, 42); closed = true; };
    net.createConnection = (path) => {
      assert.equal(path, "/private/bridge.sock");
      const socket = new EventEmitter();
      socket.write = (bytes) => {
        handshake = JSON.parse(bytes);
        queueMicrotask(() => socket.emit("data", Buffer.from('{"ready":true}\n')));
      };
      socket.end = () => {};
      socket.destroy = (error) => socket.emit("error", error);
      queueMicrotask(() => socket.emit("connect"));
      return socket;
    };
    const hooks = new Map();
    let active = ["bash", "mcp_bad"];
    const pi = {
      on: (name, callback) => hooks.set(name, callback),
      setActiveTools: async (tools) => { active = tools; },
      getActiveTools: () => active,
    };
    launchBoundary(pi);
    assert.ok(closed);
    assert.equal(process.env.THALAMUS_OMP_TOKEN_FD, undefined);
    assert.ok(!Object.values(process.env).includes("private-pipe-secret"));
    let aborted = 0;
    const ctx = { model: { api: "openai-completions", provider: "thalamus", id: "fixture",
      baseUrl: "http://127.0.0.1:1234/v1" }, abort: () => { aborted += 1; } };
    const fences = ["before_agent_start", "context", "before_provider_request"];
    for (const hook of fences) hooks.get(hook)({}, ctx);
    assert.equal(aborted, 3);
    await hooks.get("session_start")({}, ctx);
    assert.deepEqual(handshake, { token: "private-pipe-secret", omp: "omp/18.11.1", tools: [], pid: process.pid });
    for (const hook of fences) hooks.get(hook)({}, ctx);
    assert.equal(aborted, 3);
    active = ["unexpected-native-tool"];
    for (const hook of fences) hooks.get(hook)({}, ctx);
    assert.equal(aborted, 6);
    active = [];
    ctx.model.api = "openai-responses";
    for (const hook of fences) hooks.get(hook)({}, ctx);
    assert.equal(aborted, 9);
    assert.equal(hooks.get("tool_call")().block, true);
    assert.deepEqual(hooks.get("session_before_compact")(), { cancel: true });
  } finally {
    fs.readFileSync = read;
    fs.closeSync = close;
    net.createConnection = connect;
    if (priorFd === undefined) delete process.env.THALAMUS_OMP_TOKEN_FD;
    else process.env.THALAMUS_OMP_TOKEN_FD = priorFd;
    if (priorBridge === undefined) delete process.env.THALAMUS_OMP_BRIDGE;
    else process.env.THALAMUS_OMP_BRIDGE = priorBridge;
    if (priorModel === undefined) delete process.env.THALAMUS_OMP_MODEL_BASE_URL;
    else process.env.THALAMUS_OMP_MODEL_BASE_URL = priorModel;
  }
});
