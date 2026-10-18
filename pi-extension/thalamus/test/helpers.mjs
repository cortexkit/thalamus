import { createServer } from "node:http";
import { once } from "node:events";
import { MAX_BYTES } from "../transport.mjs";

export const TOKEN = "private-test-token";
export const SESSION = "thalamus-test-session";

export async function httpServer(handler) {
  const server = createServer((request, response) => {
    void (async () => {
      const chunks = [];
      for await (const chunk of request) chunks.push(chunk);
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "null");
      await handler(request, response, body);
    })().catch((error) => {
      if (!response.headersSent) response.writeHead(500);
      response.end(JSON.stringify({ error: error.message }));
    });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = server.address().port;
  if (port === 9999) {
    server.close();
    throw new Error("Refusing reserved operator port");
  }
  let closed = false;
  return {
    server, url: `http://127.0.0.1:${port}`, port,
    async close() {
      if (closed) return;
      closed = true;
      const done = once(server, "close");
      server.close();
      server.closeAllConnections();
      await done;
    },
  };
}

export function json(response, body, status = 200) {
  response.writeHead(status, { "Content-Type": "application/json" });
  response.end(JSON.stringify(body));
}

// A stand-in for the harness module's bridge server. Every request is recorded; `decide` may
// override the reply fields, answer the response itself (returning null), or never answer.
export async function fakeModule(decide = () => ({})) {
  const requests = [];
  const service = await httpServer(async (request, response, body) => {
    requests.push({ path: request.url, headers: request.headers, body });
    const override = await decide(request, response, body);
    if (override === null || response.writableEnded || response.destroyed) return;
    let defaults;
    if (request.url === "/bridge/v2/observe") defaults = { accepted: true };
    else if (request.url === "/bridge/v2/notice") {
      defaults = { decision: "allow", notice: { delivery_id: body.delivery_id, content: `NOTICE_BYTES ${body.delivery_id}` } };
    } else defaults = { decision: "allow", magic_context: null };
    json(response, { protocol_version: 2, request_id: body.request_id, ...defaults, ...override });
  });
  return {
    ...service, requests,
    hooks: (name) => requests.filter((r) => r.path === "/bridge/v2/hook" && (!name || r.body.hook === name)),
    paths: (path) => requests.filter((r) => r.path === path),
  };
}

export function settingsFor(url) {
  return { origin: url, token: TOKEN, version: "1.3.0" };
}

// Every way a module reply can fail, applied by the fake module to one targeted request.
// "extension_exception" is not a module reply: the fake host makes the bridge's own code throw.
export const FAILURES = Object.freeze([
  "module_closed", "connection_dropped", "timeout", "partial_body", "deny", "unknown_decision",
  "malformed", "wrong_request_id", "oversized", "http_error", "redirect", "extension_exception",
]);

export function failingReply(mode, response, body, module) {
  switch (mode) {
    case "connection_dropped":
      response.socket.destroy();
      return null;
    case "timeout":
      return null;
    case "partial_body":
      response.writeHead(200, { "Content-Type": "application/json" });
      response.write('{"protocol_version":2,');
      return null;
    case "deny":
      return { decision: "deny", reason: "fake module refusal" };
    case "unknown_decision":
      return { decision: "maybe" };
    case "malformed":
      response.writeHead(200, { "Content-Type": "application/json" });
      response.end("not JSON");
      return null;
    case "wrong_request_id":
      return { request_id: "wrong" };
    case "oversized":
      json(response, { protocol_version: 2, request_id: body.request_id, decision: "allow", padding: "x".repeat(MAX_BYTES) });
      return null;
    case "http_error":
      json(response, { protocol_version: 2, request_id: body.request_id, decision: "allow" }, 500);
      return null;
    case "redirect":
      response.writeHead(307, { Location: module.url + "/redirected" });
      response.end();
      return null;
    default:
      return {};
  }
}

// A stand-in for Pi 1.3.0's extension runner, reduced to the semantics the bridge relies on and
// that probes/pi measured on the real host:
// - a `context` or `before_provider_request` handler that throws is reported and the request is
//   sent anyway (fail open); only `ctx.abort()` stops it;
// - after an abort in `context`, no provider request is built;
// - a `before_provider_request` result other than undefined replaces the payload;
// - a `tool_call` result with `block: true` stops the tool (a throw blocks too, per Pi's docs);
// - `session_before_compact` returning `{cancel: true}` cancels compaction;
// - a command handler's exception becomes an `extension_error` event.
// `sessionManager`, `model`, `systemPrompt` and `tools` stand in for the richer host state the
// Magic Context lane reads; the defaults are what the bridge's own fences need.
export function fakePi({ sessionId = SESSION, leafId = "a1b2c3d4", throwIn = null, sessionManager, model: hostModel, systemPrompt = "SYSTEM", tools = [], sendSystem = false } = {}) {
  const handlers = new Map();
  const commands = new Map();
  const sent = [];
  const errors = [];
  const aborts = [];
  const executed = [];
  const providerRequests = [];
  const model = hostModel ?? { provider: "probe", api: "openai-completions", id: "probe" };
  let currentSession = sessionId;
  let currentController = null;

  function ctx(kind, controller) {
    return {
      sessionManager: sessionManager ?? {
        getSessionId() {
          if (throwIn === kind) throw new TypeError("sabotaged host state");
          return currentSession;
        },
        getLeafId: () => leafId,
      },
      getSystemPrompt: () => systemPrompt,
      get model() { return model; },
      get signal() { return controller?.signal; },
      abort() { aborts.push(kind); controller?.abort(); },
      isIdle: () => true,
    };
  }

  async function run(kind, event, context) {
    let result;
    for (const handler of handlers.get(kind) ?? []) {
      try {
        const value = await handler(event, context);
        if (value !== undefined) result = value;
      } catch (error) {
        errors.push({ event: kind, error: error?.message });
      }
    }
    return result;
  }

  return {
    api: {
      on(name, handler) {
        if (!handlers.has(name)) handlers.set(name, []);
        handlers.get(name).push(handler);
      },
      registerCommand(name, options) { commands.set(name, options); },
      sendMessage(message, options) { sent.push({ message: structuredClone(message), options: structuredClone(options) }); },
      getActiveTools: () => tools.map((tool) => tool.name),
      getAllTools: () => structuredClone(tools),
    },
    handlers, commands, sent, errors, aborts, executed, providerRequests,
    setSession(id) { currentSession = id; },
    // Aborts the model step in progress, as Pi does when its run is interrupted.
    abortStep() { currentController?.abort(); },
    // A new agent run prepares its prompt before the first model step. Tool-loop steps use
    // prepare:false. Each step runs `context`, then `before_provider_request`, then the send.
    // `fences` limits which of the two handlers run, to prove each fence on its own; with
    // `dispatch: false` the step stops before the provider request, as if the host lost it.
    async step(messages = [{ role: "user", content: "PRIVATE_HISTORY", timestamp: 1 }], { fences = ["context", "before_provider_request"], dispatch = true, prepare = true, promptEvent, laterSystem } = {}) {
      const controller = new AbortController();
      currentController = controller;
      if (prepare) {
        const event = promptEvent ?? { systemPrompt };
        const result = await run("before_agent_start", event, ctx("before_agent_start", controller));
        systemPrompt = result?.systemPrompt ?? event.systemPrompt;
        if (controller.signal.aborted) return { sent: false, stoppedAt: "before_agent_start" };
      }
      let current = structuredClone(messages);
      if (fences.includes("context")) {
        const context = ctx("context", controller);
        for (const handler of handlers.get("context") ?? []) {
          try {
            const value = await handler({ type: "context", messages: current.slice() }, context);
            if (value?.messages) current = value.messages;
          } catch (error) {
            errors.push({ event: "context", error: error?.message });
          }
        }
        if (controller.signal.aborted) return { sent: false, stoppedAt: "context" };
      }
      if (!dispatch) return { sent: false, stoppedAt: null };
      let payload = { model: "probe", messages: sendSystem ? [{ role: "system", content: laterSystem ?? systemPrompt }, ...current] : current };
      if (fences.includes("before_provider_request")) {
        const context = ctx("before_provider_request", controller);
        for (const handler of handlers.get("before_provider_request") ?? []) {
          try {
            const value = await handler({ type: "before_provider_request", payload }, context);
            if (value !== undefined) payload = value;
          } catch (error) {
            errors.push({ event: "before_provider_request", error: error?.message });
          }
        }
        if (controller.signal.aborted) return { sent: false, stoppedAt: "before_provider_request" };
      }
      providerRequests.push(payload);
      return { sent: true, payload };
    },
    async toolCall(event = { type: "tool_call", toolName: "bash", toolCallId: "call_test", input: { command: "printf PRIVATE_ARGS" } }) {
      const context = ctx("tool_call");
      for (const handler of handlers.get("tool_call") ?? []) {
        try {
          const value = await handler(event, context);
          if (value?.block) return { executed: false, reason: value.reason };
        } catch (error) {
          return { executed: false, threw: error?.message };
        }
      }
      executed.push(structuredClone(event));
      return { executed: true };
    },
    async emit(name, event = {}) {
      return run(name, { type: name, ...event }, ctx(name));
    },
    async compact() {
      const result = await run("session_before_compact", { type: "session_before_compact", reason: "manual" }, ctx("session_before_compact"));
      return { cancelled: result?.cancel === true };
    },
    async command(name, args) {
      const command = commands.get(name);
      if (!command) return false;
      try {
        await command.handler(args, ctx("command"));
      } catch (error) {
        errors.push({ event: "command", error: error?.message });
      }
      return true;
    },
  };
}
