import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createHeadConnector } from "../head/connect.ts";
import type { StepRefusedBody } from "../wire.ts";

const open = { session_id: "one", session_file: "/session.jsonl", cwd: "/project", model: null, pi_version: "1.6.0", launch: "b".repeat(64) };
const refused = { reason: "test_refusal" } as StepRefusedBody;
const link = { origin: "http://127.0.0.1:1234", token: "a".repeat(64) };

function reply(init: RequestInit | undefined, fields: object) {
  const { request_id } = JSON.parse(init?.body as string);
  return Response.json({ accepted: true, protocol_version: 4, request_id, ...fields });
}

const opened = { lineage: "line", first_ordinal: 0, session_token: "a".repeat(64) };

test("an idle connection retries a retained report without another route or report", async () => {
  const dir = await mkdtemp(join(tmpdir(), "pi-outbox-"));
  const reports: object[][] = [];
  const connector = createHeadConnector({ outboxDir: dir, link, retryMs: 10,
    fetchImpl: async (url, init) => {
      if (String(url).endsWith("/pi/open")) return reply(init, opened);
      assert.ok(String(url).endsWith("/pi/outbox"));
      reports.push(JSON.parse(init?.body as string).entries);
      return reply(init, { acks: [{ ...(reports.length === 1 ? { refused: "shim_unavailable" } : { acked: true }) }] });
    },
  });
  try {
    await connector.open(open);
    await connector.stepRefused(refused);
    const until = Date.now() + 1_000;
    while (reports.length < 2 && Date.now() < until) await delay(10);
    assert.equal(reports.length, 2);
    assert.equal(reports[0].length, 1);
    assert.deepEqual(reports[1], reports[0]);
  } finally {
    connector.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("queuing a backlog of refusals does not parse earlier reports per refusal", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "pi-outbox-"));
  let storedReads = 0;
  const parse = JSON.parse;
  t.mock.method(JSON, "parse", (text: string, reviver?: Parameters<typeof parse>[1]) => {
    if (text.startsWith("{") && text.endsWith("}") && !text.includes("\"entries\"")) {
      const parsed = parse(text, reviver);
      if (parsed.kind === "refused" && parsed.made_at_ms !== undefined) storedReads++;
      return parsed;
    }
    return parse(text, reviver);
  });
  let finish!: (value: Response) => void;
  let pending: Promise<Response> | undefined;
  const connector = createHeadConnector({ outboxDir: dir, link,
    fetchImpl: async (url, init) => {
      if (String(url).endsWith("/pi/open")) return reply(init, opened);
      return pending ??= new Promise((resolve) => { finish = resolve; });
    },
  });
  try {
    await connector.open(open);
    for (let i = 0; i < 20; i++) await connector.stepRefused(refused);
    assert.ok(storedReads <= 20, `${storedReads} stored reports parsed for 20 refusals`);
  } finally {
    connector.close();
    finish?.(Response.json({ accepted: false }));
    await rm(dir, { recursive: true, force: true });
  }
});
