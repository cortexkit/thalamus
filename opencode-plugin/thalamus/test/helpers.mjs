import { createServer } from "node:http";
import { once } from "node:events";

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
  return {
    server, url: `http://127.0.0.1:${port}`, port,
    async close() {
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

export async function fakeModule(decide = () => ({})) {
  const requests = [];
  const service = await httpServer(async (request, response, body) => {
    requests.push({ path: request.url, headers: request.headers, body });
    const override = await decide(request, response, body);
    if (override === null || response.writableEnded) return;
    json(response, {
      protocol_version: 2, request_id: body.request_id,
      ...(request.url === "/bridge/v2/observe" ? { accepted: true } : { decision: "allow" }),
      ...override,
    });
  });
  return { ...service, requests };
}

// Production reads the bridge token once from a pipe the host passes as an inherited
// descriptor. Tests seed that per-process read (transport.mjs's shared cache) for a descriptor
// number nothing here opens, so the bridge gets its token without a real pipe.
const TEST_TOKEN_FD = 999999;
(globalThis[Symbol.for("thalamus.bridge.inheritedToken")] ??= new Map()).set(TEST_TOKEN_FD, "private-test-token");

export function envFor(url) {
  return { THALAMUS_BRIDGE_URL: url, THALAMUS_BRIDGE_TOKEN_FD: String(TEST_TOKEN_FD), THALAMUS_OPENCODE_VERSION: "1.18.35" };
}

export function history(sessionID = "ses_test") {
  return { messages: [{ info: { sessionID, id: "msg_test" }, parts: [{ type: "text", text: "PRIVATE_HISTORY" }] }] };
}

export function tool(sessionID = "ses_test") {
  return [{ sessionID, tool: "bash", callID: "call_test" }, { args: { command: "printf PRIVATE_ARGS" } }];
}

// OpenCode saves and announces the assistant's tool part before its execute hook.
export function observeCall(bridge, input, partID = typeof input.callID === "string" && /^[\x21-\x7e]{1,200}$/.test(input.callID) ? `prt_${input.callID}` : "prt_fixture", mid = "msg_tool_step") {
  const sessionID = input.sessionID;
  bridge.hooks.event({ event: { type: "message.updated", properties: { info: { id: mid, sessionID, role: "assistant" } } } });
  bridge.hooks.event({ event: { type: "message.part.updated", properties: { part: {
    id: partID, messageID: mid, sessionID, type: "tool", tool: input.tool ?? "bash", callID: input.callID,
    state: { status: "pending", input: {} },
  } } } });
}
