import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import net from "node:net";
import path from "node:path";
import test from "node:test";
import { CAP, DirectClient, encodeHeader, HEADER_LEN, validateHeader } from "./transport.mjs";

test("Node request header matches the subc v2 golden layout", () => {
  assert.deepEqual([...encodeHeader(0x010203, 0x0102030405060708n)],
    [3, 2, 1, 0, 2, 0, 0, 1, 0, 7, 0, 0, 0, 8, 7, 6, 5, 4, 3, 2, 1]);
});

test("Node response validation rejects mismatched correlations and over-cap bodies", () => {
  const header = encodeHeader(100, 42n);
  header[5] = 1;
  assert.equal(validateHeader(header, 42n), 100);
  assert.throws(() => validateHeader(header, 41n), /Invalid response/);
  header.writeUInt32LE(CAP + 1, 0);
  assert.throws(() => validateHeader(header, 42n), /Invalid response/);
  assert.throws(() => encodeHeader(CAP + 1, 42n), /exceeds cap/);
});

test("direct socket reader handles a fragmented frame and decodes JSON", async () => {
  const directory = await mkdtemp("/tmp/mc-frame-test-");
  const socketPath = path.join(directory, "echo.sock");
  const server = net.createServer((socket) => {
    let received = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      received = Buffer.concat([received, chunk]);
      if (received.length < HEADER_LEN || received.length < HEADER_LEN + received.readUInt32LE(0)) return;
      assert.equal(received.length, HEADER_LEN + received.readUInt32LE(0));
      received[5] = 1;
      const reply = received;
      // Split inside both the length prefix and the correlation field.
      const boundaries = [2, 16, HEADER_LEN + 3, reply.length];
      void (async () => {
        let offset = 0;
        for (const end of boundaries) {
          socket.write(reply.subarray(offset, end));
          offset = end;
          await new Promise((resolve) => setImmediate(resolve));
        }
      })();
    });
  });
  server.listen(socketPath);
  await once(server, "listening");
  let client;
  try {
    client = await DirectClient.connect(socketPath);
    const body = JSON.stringify({ protocol_version: 2, request_id: "fragmented", messages: [{ parts: [{ type: "text", text: "hello" }] }] });
    const response = await client.exchange(body, "fragmented", performance.now() + 5000);
    assert.equal(response.text, body);
    assert.equal(response.reply.messages[0].parts[0].text, "hello");
  } finally {
    client?.close();
    await new Promise((resolve) => server.close(resolve));
    await rm(directory, { recursive: true, force: true });
  }
});
