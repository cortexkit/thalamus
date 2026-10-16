import { randomUUID } from "node:crypto";

const MAX_BYTES = 1_048_576;
export const refusal = (code, message = code) => Object.assign(new Error(message), {
  source: "relay", code, retryable: false,
});

export function moduleUiTransport(settings, { fetchImpl = fetch, now = Date.now } = {}) {
  function headers(session) {
    if (!settings) throw refusal("not_admitted", "Magic Context is not connected to this session.");
    return { Authorization: `Bearer ${settings.token}`, "X-Thalamus-Session": session,
      "Content-Type": "application/json" };
  }
  async function json(path, session, body, budget = 5000) {
    const text = JSON.stringify(body);
    if (Buffer.byteLength(text) > MAX_BYTES) throw refusal("invalid_arguments");
    const response = await fetchImpl(settings.origin + path, { method: "POST", redirect: "error",
      headers: headers(session), body: text, signal: AbortSignal.timeout(budget) });
    let bytes = 0;
    const chunks = [];
    for await (const chunk of response.body) {
      bytes += chunk.length;
      if (bytes > MAX_BYTES) throw refusal("malformed_reply");
      chunks.push(chunk);
    }
    let value;
    try { value = JSON.parse(Buffer.concat(chunks).toString("utf8")); }
    catch { throw refusal("malformed_reply"); }
    if (response.status !== 200) {
      if (value?.error?.source && value.error.code) throw Object.assign(new Error(value.error.message), value.error);
      throw refusal("provider_unavailable", "Magic Context is unavailable. Please try again.");
    }
    return value;
  }
  return {
    async binding(session) {
      const response = await fetchImpl(settings.origin + "/bridge/v2/ui/binding", {
        headers: headers(session), redirect: "error", signal: AbortSignal.timeout(2000),
      });
      let size = 0;
      const chunks = [];
      for await (const chunk of response.body) {
        size += chunk.length;
        if (size > MAX_BYTES) throw refusal("malformed_reply");
        chunks.push(chunk);
      }
      let value;
      try { value = JSON.parse(Buffer.concat(chunks).toString("utf8")); }
      catch { throw refusal("malformed_reply"); }
      if (response.status !== 200) {
        if (value?.error?.source && value.error.code) throw Object.assign(new Error(value.error.message), value.error);
        throw refusal("scope_missing", "Magic Context is not connected to the current project.");
      }
      if (value.harness !== "pi" || value.target?.session !== session) throw refusal("correlation_mismatch");
      return { root: value.project_root, target: value.target };
    },
    async request(binding, operation, params = {}, commandId = null) {
      const request = { schema_version: "1", request_id: randomUUID(), command_id: commandId,
        target: binding.target, deadline_ms: now() + 5000, operation, params };
      let reply;
      try {
        reply = await json("/bridge/v2/ui/request", binding.target.session,
          { harness: "pi", project_root: binding.root, request });
      } catch (error) {
        if (error.source) throw error;
        throw refusal(commandId ? "outcome_unknown" : "provider_unavailable",
          commandId ? `Magic Context could not confirm whether this command started. Check its status before trying again. Command: ${commandId}` :
            "Magic Context is unavailable. Please try again.");
      }
      if (reply.schema_version !== "1" || reply.request_id !== request.request_id ||
          reply.command_id !== commandId) throw refusal("correlation_mismatch");
      if (!reply.response?.kind) throw refusal("malformed_reply");
      return reply.response;
    },
    async ack(session, ack) {
      const response = await json("/bridge/v2/ui/ack", session, ack, 2000);
      if (response.acknowledged !== ack.event_id) throw refusal("correlation_mismatch");
      return response;
    },
    async stream(session, after, signal, consume) {
      const controller = new AbortController();
      const abort = () => controller.abort();
      signal.addEventListener("abort", abort, { once: true });
      if (signal.aborted) controller.abort();
      let timer = setTimeout(abort, 2000);
      try {
        const response = await fetchImpl(settings.origin + "/bridge/v2/ui/events", {
          headers: { ...headers(session), "X-UI-After-Sequence": String(after) },
          redirect: "error", signal: controller.signal,
        });
        if (response.status !== 200) throw refusal("provider_unavailable");
        clearTimeout(timer);
        timer = setTimeout(abort, 45_000);
        let pending = Buffer.alloc(0);
        for await (const chunk of response.body) {
          clearTimeout(timer);
          timer = setTimeout(abort, 45_000);
          pending = Buffer.concat([pending, chunk]);
          let newline;
          while ((newline = pending.indexOf(10)) !== -1) {
            if (newline + 1 > MAX_BYTES) throw refusal("malformed_reply");
            const line = pending.subarray(0, newline).toString("utf8");
            pending = pending.subarray(newline + 1);
            await consume(JSON.parse(line));
          }
          if (pending.length >= MAX_BYTES) throw refusal("malformed_reply");
        }
        if (pending.length) throw refusal("malformed_reply");
      } finally {
        clearTimeout(timer);
        controller.abort();
        signal.removeEventListener("abort", abort);
      }
    },
  };
}
