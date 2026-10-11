import net from "node:net";
import { once } from "node:events";

export const HEADER_LEN = 21;
export const CAP = 3 * 1024 * 1024;

export function encodeHeader(length, correlation) {
  if (length > CAP) throw new Error("Frame exceeds cap");
  const header = Buffer.alloc(HEADER_LEN);
  header.writeUInt32LE(length, 0);
  header[4] = 2;
  header[5] = 0;
  header.writeUInt16LE(1, 7);
  header.writeUInt32LE(7, 9);
  header.writeBigUInt64LE(correlation, 13);
  return header;
}

export function validateHeader(header, correlation) {
  if (header.length !== HEADER_LEN || header[4] !== 2 || header[5] !== 1 || header[6] !== 0
    || header.readUInt16LE(7) !== 1 || header.readUInt32LE(9) !== 7
    || header.readBigUInt64LE(13) !== correlation || header.readUInt32LE(0) > CAP) {
    throw new Error("Invalid response frame");
  }
  return header.readUInt32LE(0);
}

function decodeReply(bytes, requestID) {
  const text = bytes.toString("utf8");
  const reply = JSON.parse(text);
  if (reply.protocol_version !== 2 || reply.request_id !== requestID) throw new Error("Invalid JSON reply");
  return { text, reply };
}

export class DirectClient {
  static async connect(path) {
    const socket = net.createConnection(path);
    const client = new DirectClient(socket);
    await once(socket, "connect");
    return client;
  }

  constructor(socket) {
    this.socket = socket;
    this.sequence = 1n;
    this.pending = null;
    socket.on("error", (error) => this.fail(error));
    socket.on("close", () => this.fail(new Error("Direct socket closed")));
    socket.on("data", (chunk) => {
      const pending = this.pending;
      if (!pending) return this.fail(new Error("Unsolicited frame"));
      pending.chunks.push(chunk);
      pending.total += chunk.length;
      const copied = Math.min(HEADER_LEN - pending.headerBytes, chunk.length);
      chunk.copy(pending.header, pending.headerBytes, 0, copied);
      pending.headerBytes += copied;
      try {
        if (pending.expected === null && pending.headerBytes === HEADER_LEN) {
          pending.expected = HEADER_LEN + validateHeader(pending.header, pending.correlation);
        }
        if (pending.expected !== null && pending.total >= pending.expected) {
          if (pending.total !== pending.expected) throw new Error("Trailing frame bytes");
          this.pending = null;
          clearTimeout(pending.timer);
          pending.resolve(Buffer.concat(pending.chunks, pending.total).subarray(HEADER_LEN));
        }
      } catch (error) {
        this.fail(error);
      }
    });
  }

  fail(error) {
    if (this.pending) {
      clearTimeout(this.pending.timer);
      this.pending.reject(error);
      this.pending = null;
    }
    this.socket.destroy();
  }

  async exchange(text, requestID, deadline) {
    if (this.pending) throw new Error("Only one request may be in flight");
    const correlation = this.sequence++;
    const body = Buffer.from(text, "utf8");
    const header = encodeHeader(body.length, correlation);
    const bytes = await new Promise((resolve, reject) => {
      this.pending = {
        chunks: [], total: 0, header: Buffer.alloc(HEADER_LEN), headerBytes: 0,
        expected: null, correlation, resolve, reject,
        timer: setTimeout(() => this.fail(new Error("Direct deadline")), Math.max(1, deadline - performance.now())),
      };
      // writev via cork avoids copying the entire payload to append its header.
      this.socket.cork();
      this.socket.write(header);
      this.socket.write(body);
      this.socket.uncork();
    });
    return decodeReply(bytes, requestID);
  }

  close() { this.socket.destroy(); }
}

async function within(promise, deadline) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error("HTTP deadline")), Math.max(1, deadline - performance.now()));
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

// Match opencode-plugin/thalamus/transport.mjs's fetch, streamed body collection,
// JSON decode and abort lifecycle. Raise its 1 MiB ceiling to include the gateway's
// 1.9 MiB maximum stand-in and the requested 3 MiB cap case.
export async function httpExchange(origin, text, requestID, deadline, route = "/transform") {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), Math.max(1, deadline - performance.now()));
  try {
    return await within((async () => {
      const response = await fetch(`${origin}${route}`, {
        method: "POST", redirect: "error", signal: controller.signal,
        headers: {
          Authorization: "Bearer synthetic-benchmark",
          "Content-Type": "application/json", Accept: "application/json",
        },
        body: text,
      });
      if (response.status !== 200) {
        await response.body?.cancel();
        throw new Error(`HTTP status ${response.status}`);
      }
      const reader = response.body.getReader();
      const chunks = [];
      let size = 0;
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          size += value.byteLength;
          if (size > CAP) throw new Error("Reply exceeds cap");
          chunks.push(value);
        }
      } finally {
        await reader.cancel();
      }
      return decodeReply(Buffer.concat(chunks, size), requestID);
    })(), deadline);
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}
