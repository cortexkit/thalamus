export const PROTOCOL_VERSION = 1;
export const PLUGIN_VERSION = "0.1.0";
export const DEADLINE_MS = 1_000;
export const MAX_BYTES = 1_048_576;
export const CAPABILITIES = Object.freeze({
  model_send_gate: true,
  tool_gate: true,
  observe_hooks: Object.freeze(["event", "chat.message", "tool.execute.after"]),
  history_transform: false,
  magic_context: false,
  native_tools: false,
});

export function failure(code) {
  const error = new Error(code);
  error.code = code;
  return error;
}

export function settingsFromEnv(env) {
  const origin = env.THALAMUS_BRIDGE_URL;
  const match = /^http:\/\/(127\.0\.0\.1|\[::1\]):([0-9]{1,5})\/?$/.exec(origin ?? "");
  if (!match || Number(match[2]) < 1 || Number(match[2]) > 65535) {
    throw failure("invalid_launch_settings");
  }
  const token = env.THALAMUS_BRIDGE_TOKEN;
  const version = env.THALAMUS_OPENCODE_VERSION;
  if (typeof token !== "string" || !token || /\s/.test(token) || !/^[\x21-\x7e]+$/.test(token) ||
      typeof version !== "string" || !version.trim()) {
    throw failure("invalid_launch_settings");
  }
  return { origin: new URL(origin).origin, token, version };
}

export function encode(value) {
  let text;
  try {
    text = JSON.stringify(value);
  } catch {
    throw failure("invalid_payload");
  }
  if (typeof text !== "string" || Buffer.byteLength(text, "utf8") > MAX_BYTES) {
    throw failure("invalid_payload");
  }
  return text;
}

// One absolute deadline covers admission waits and the entire response body.
export async function within(promise, deadline, now = () => performance.now()) {
  const remaining = deadline - now();
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        if (remaining <= 0) reject(failure("deadline"));
        else timer = setTimeout(() => reject(failure("deadline")), remaining);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export async function exchange(settings, path, request, deadline, now = () => performance.now()) {
  const body = encode(request);
  const controller = new AbortController();
  const remaining = deadline - now();
  if (remaining <= 0) throw failure("deadline");
  const timer = setTimeout(() => controller.abort(), remaining);
  try {
    return await within((async () => {
      const response = await fetch(settings.origin + path, {
        method: "POST",
        redirect: "error",
        signal: controller.signal,
        headers: {
          Authorization: `Bearer ${settings.token}`,
          "Content-Type": "application/json",
          Accept: "application/json",
        },
        body,
      });
      if (response.status !== 200) {
        await response.body?.cancel();
        throw failure("http_status");
      }
      const reader = response.body?.getReader();
      if (!reader) throw failure("invalid_reply");
      const chunks = [];
      let size = 0;
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          size += value.byteLength;
          if (size > MAX_BYTES) throw failure("invalid_reply");
          chunks.push(value);
        }
      } finally {
        await reader.cancel();
      }
      let reply;
      try {
        reply = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      } catch {
        throw failure("invalid_reply");
      }
      if (!reply || reply.protocol_version !== PROTOCOL_VERSION || reply.request_id !== request.request_id) {
        throw failure("invalid_reply");
      }
      return reply;
    })(), deadline, now);
  } catch (error) {
    if (now() >= deadline || controller.signal.aborted) throw failure("deadline");
    throw failure(error?.code === "http_status" || error?.code === "invalid_reply" ? error.code : "unreachable");
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}
