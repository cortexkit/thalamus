import { closeSync, readSync } from "node:fs";

export const PROTOCOL_VERSION = 2;
// The other two protocols this plugin speaks with the Thalamus harness module: the
// synchronous model-step shim (/bridge/v3/shim/...) and the asynchronous window
// transport (/bridge/v4/shim/...). Admission declares all three, so a module built
// for other versions refuses this plugin by name when the host launches with it,
// before any model step would reach a route it cannot answer.
export const SHIM_PROTOCOL_VERSION = 3;
export const WINDOW_PROTOCOL_VERSION = 4;
export const BRIDGE_PROTOCOLS = Object.freeze({
  bridge: PROTOCOL_VERSION,
  shim: SHIM_PROTOCOL_VERSION,
  window: WINDOW_PROTOCOL_VERSION,
});
export const PLUGIN_VERSION = "0.1.0";
export const DEADLINE_MS = 1_000;
export const MAX_BYTES = 1_048_576;
export const CAPABILITIES = Object.freeze({
  model_send_gate: true,
  tool_gate: true,
  observe_hooks: Object.freeze(["event", "chat.message", "tool.execute.after"]),
  native_tools: false,
});

export function failure(code) {
  const error = new Error(code);
  error.code = code;
  return error;
}

export const MAX_TOKEN_BYTES = 512;

// One token read per process, shared by every copy of this module: the descriptor is closed
// after the first read, and its number may then be reused by an unrelated file that a later
// import must never read as a token.
const INHERITED = Symbol.for("thalamus.bridge.inheritedToken");
const inherited = (globalThis[INHERITED] ??= new Map());

// The host passes the token through an inherited pipe, never the environment: OpenCode's
// shell tool inherits the server's environment, so a token there is readable by any command
// the model runs. Reading to end of file drains the pipe and closing it means no tool started
// later can inherit the descriptor.
export function readInheritedToken(fd) {
  if (!inherited.has(fd)) {
    let token = null;
    try {
      const chunks = [];
      let size = 0;
      const buffer = Buffer.alloc(MAX_TOKEN_BYTES + 1);
      while (true) {
        const count = readSync(fd, buffer, 0, buffer.length, null);
        if (count === 0) break;
        size += count;
        if (size > MAX_TOKEN_BYTES) throw failure("invalid_launch_settings");
        chunks.push(Buffer.from(buffer.subarray(0, count)));
      }
      token = Buffer.concat(chunks).toString("latin1");
    } catch {
      token = null;
    } finally {
      try {
        closeSync(fd);
      } catch {
        // Already closed or never open: nothing remains for a tool child to inherit.
      }
    }
    inherited.set(fd, token);
  }
  return inherited.get(fd);
}

export function settingsFromEnv(env, { readToken = readInheritedToken } = {}) {
  // Descriptors 0-2 are stdio, never the token pipe.
  const fdText = env.THALAMUS_BRIDGE_TOKEN_FD;
  const fd = typeof fdText === "string" && /^[0-9]{1,9}$/.test(fdText) && Number(fdText) >= 3
    ? Number(fdText) : null;
  // A named descriptor is read, and so closed, even when the launch is refused below, so a
  // refused launch leaves no token pipe for a tool child to inherit.
  const token = fd === null ? undefined : readToken(fd);
  // The token is accepted only from the pipe. One in the environment means a launcher leaked it
  // to every shell command the model runs, so that launch fails loudly instead of working.
  if (Object.hasOwn(env, "THALAMUS_BRIDGE_TOKEN")) throw failure("bridge_token_in_environment");
  const origin = env.THALAMUS_BRIDGE_URL;
  const match = /^http:\/\/(127\.0\.0\.1|\[::1\]):([0-9]{1,5})\/?$/.exec(origin ?? "");
  if (!match || Number(match[2]) < 1 || Number(match[2]) > 65535) {
    throw failure("invalid_launch_settings");
  }
  const version = env.THALAMUS_OPENCODE_VERSION;
  if (typeof token !== "string" || !token || /\s/.test(token) || !/^[\x21-\x7e]+$/.test(token) ||
      typeof version !== "string" || !version.trim()) {
    throw failure("invalid_launch_settings");
  }
  const stateDirectory = env.THALAMUS_BRIDGE_STATE_DIRECTORY;
  if (stateDirectory !== undefined && (typeof stateDirectory !== "string" || !isAbsolute(stateDirectory))) {
    throw failure("invalid_launch_settings");
  }
  return { origin: new URL(origin).origin, token, version,
    ...(stateDirectory === undefined ? {} : { stateDirectory }) };
}

export function encode(value, maxBytes = MAX_BYTES) {
  let text;
  try {
    text = JSON.stringify(value);
  } catch {
    throw failure("invalid_payload");
  }
  if (typeof text !== "string" || Buffer.byteLength(text, "utf8") > maxBytes) {
    throw failure("invalid_payload");
  }
  return text;
}

// One absolute deadline covers admission waits and the entire response body.
// A null deadline is reserved for native calls whose wait the module owns.
export async function within(promise, deadline, now = () => performance.now()) {
  if (deadline === null) return await promise;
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

// `envelope: false` is for the user-mode admission reply, which the module
// sends as a bare JSON object without protocol_version or request_id.
// `maxBytes` bounds both the request and the reply; it defaults to MAX_BYTES.
// `bridgeErrors` keeps the HTTP status and the bridge's error code on an
// `http_status` failure (see `bridgeErrorCode`); the failure's code is unchanged.
export async function exchange(settings, path, request, deadline, now = () => performance.now(), { envelope = true, maxBytes = MAX_BYTES, bridgeErrors = false } = {}) {
  const body = encode(request, maxBytes);
  const controller = new AbortController();
  const remaining = deadline === null ? null : deadline - now();
  if (remaining !== null && remaining <= 0) throw failure("deadline");
  const timer = remaining === null ? undefined : setTimeout(() => controller.abort(), remaining);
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
        const refused = failure("http_status");
        if (bridgeErrors) {
          refused.status = response.status;
          refused.bridgeError = await bridgeErrorCode(response);
        } else {
          await response.body?.cancel();
        }
        throw refused;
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
          if (size > maxBytes) throw failure("invalid_reply");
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
      if (!reply || typeof reply !== "object" ||
          (envelope && (reply.protocol_version !== PROTOCOL_VERSION || reply.request_id !== request.request_id))) {
        throw failure("invalid_reply");
      }
      return reply;
    })(), deadline, now);
  } catch (error) {
    // `within`'s timer can fire a moment before the clock reads the deadline, so its own
    // deadline failure is kept as one rather than relabelled `unreachable` below.
    if (error?.code === "deadline" || (deadline !== null && now() >= deadline) || controller.signal.aborted) {
      throw failure("deadline");
    }
    // The `http_status` failure itself, so a captured status and bridge code survive.
    if (error?.code === "http_status") throw error;
    throw failure(error?.code === "invalid_reply" ? error.code : "unreachable");
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}
import { isAbsolute } from "node:path";

// A refused request's body names the bridge's reason as `{"error": code}`. Reading it
// is bounded: at most ERROR_BODY_BYTES, within ERROR_BODY_MS of the status arriving
// (and within the request's own deadline, which still applies around this read). A
// body that is too large, too slow or not that shape yields no code.
export const ERROR_BODY_BYTES = 4096;
export const ERROR_BODY_MS = 1_000;
async function bridgeErrorCode(response) {
  const reader = response.body?.getReader();
  if (!reader) return undefined;
  let timer;
  try {
    return await Promise.race([
      (async () => {
        const chunks = [];
        let size = 0;
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          size += value.byteLength;
          if (size > ERROR_BODY_BYTES) return undefined;
          chunks.push(value);
        }
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
        return typeof body?.error === "string" ? body.error : undefined;
      })().catch(() => undefined),
      new Promise((resolve) => { timer = setTimeout(() => resolve(undefined), ERROR_BODY_MS); }),
    ]);
  } finally {
    clearTimeout(timer);
    reader.cancel().catch(() => {});
  }
}
