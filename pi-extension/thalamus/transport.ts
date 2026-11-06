// Implements bridge v2's loopback POST envelope with the pipe-scoped bearer token, echoed
// request IDs, response validation and fixed deadlines; the host contract is recorded in
// `.cortexkit/internal-docs/designs/harness-bridge-protocol.md`.
// This is a copy of opencode-plugin/thalamus/transport.mjs rather than an import: Pi loads the
// extension from wherever the module stages this directory, so the directory must not reach into
// another plugin's files. Keep the two copies' envelope rules identical.
export const PROTOCOL_VERSION = 2;
export const PLUGIN_VERSION = "0.1.0";
export const DEADLINE_MS = 1_000;
export const MAX_BYTES = 1_048_576;

// An error that names why it happened in `code`, which callers match on.
export type CodedError = Error & { code: string };

// Where the module listens and the token each request carries, as the launcher passed
// them (launch.ts).
export type BridgeSettings = { origin: string; token: string };

// The envelope every bridge request carries; the reply must echo its request id.
export type BridgeRequest = { protocol_version: number; request_id: string; [field: string]: unknown };
// The module's answer to a bridge v2 route (the module's `bridge` routes). Each caller
// checks the fields it reads.
export type BridgeReply = {
  protocol_version: number;
  request_id: string;
  decision?: string;
  accepted?: boolean;
  notice?: { delivery_id?: unknown; content?: unknown } | null;
  [field: string]: unknown;
};

export function failure(code: string): CodedError {
  const error = new Error(code) as CodedError;
  error.code = code;
  return error;
}

export function encode(value: unknown) {
  let text: string | undefined;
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
export async function within<T>(promise: Promise<T>, deadline: number, now: () => number = () => performance.now()): Promise<T> {
  const remaining = deadline - now();
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        if (remaining <= 0) reject(failure("deadline"));
        else timer = setTimeout(() => reject(failure("deadline")), remaining);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export async function exchange(settings: BridgeSettings | undefined, path: string, request: BridgeRequest, deadline: number,
  now: () => number = () => performance.now()): Promise<BridgeReply> {
  if (!settings) throw failure("invalid_launch_settings");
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
      const chunks: Uint8Array[] = [];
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
      let reply: BridgeReply | null;
      try {
        reply = JSON.parse(Buffer.concat(chunks).toString("utf8")) as BridgeReply | null;
      } catch {
        throw failure("invalid_reply");
      }
      if (!reply || reply.protocol_version !== PROTOCOL_VERSION || reply.request_id !== request.request_id) {
        throw failure("invalid_reply");
      }
      return reply;
    })(), deadline, now);
  } catch (error) {
    const thrown = error as { code?: string } | null | undefined;
    if (now() >= deadline || controller.signal.aborted) throw failure("deadline");
    throw failure(thrown?.code === "http_status" || thrown?.code === "invalid_reply" ? thrown.code : "unreachable");
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}
