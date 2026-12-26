// A stand-in vault relay, and the vault accessor's cases across a relay outage: a module
// restart, a lost socket, a relay that doesn't answer. The accessor is one file in two
// copies (opencode2-plugin/thalamus/vault.ts and pi-extension/thalamus/head/vault.ts), and
// each copy's tests run these cases against it: test/vault.test.ts here, and the Pi
// extension's test/head-vault.test.ts.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import type { Server, Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { RelayOptions, VaultClient, VaultError } from "../vault.ts";

export const TOKEN = "a".repeat(64);

// Vault wire examples: a `credential.get` reply with every optional field present,
// a listing row, and the uniform refusal.
export const RECEIPT = '{"result":{"account_id":"00000000-0000-4000-8000-000000000000","credential_id":"oauth:anthropic","email":"consumer@example.invalid","expires_at_ms":1900000000000,"org_name":"Example Org","payload":[102,105,120,116,117,114,101,45,110,111,116,45,97,45,115,101,99,114,101,116],"project_id":"example-project-000000","record_version":42}}';
export const LISTING = '{"result":{"credentials":[{"account_id":"00000000-0000-4000-8000-000000000000","auth_method":"oauth","categories":["anthropic-native","llm-provider"],"email":"consumer@example.invalid","id":"oauth:anthropic","operations":["read"],"org_name":"Example Org","plan_tier":"max_20x","plan_tier_source":"operator","provider_ids":["anthropic","claude-code"],"record_version":232,"refresh_adapter":"anthropic","serves":["anthropic"],"state":"active","type":"oauth"}],"grant_tuples":[{"operation":"read","selector":"llm-provider","selector_kind":"category"}],"grants":1,"view":"0GMjpr28i6Slz1xMqyevm73ZGL6qMU/yR0DehAT6OsA="}}';
export const NOT_FOUND = '{"result":{"error":{"class":"permanent","code":"not_found"}}}';
export const NOTICE = '{"epoch":"00000000000000000000000000000000","keys":"gWYprQh+NPmmtg2ZrKBrOv9X/F9BYAiK+6rtaHR2xxA=","kind":"changed","seq":1,"view":"WJ4kwtxL+iITIKBjbo2xVnNBe5EIH6Xu+QGOrGBoIKs="}';

export type Line = Record<string, unknown>;

// A stand-in relay on a Unix socket: it checks the token, records every line, and answers
// each request with what `answer` returns (a raw line body, or nothing to stay silent).
export class FakeRelay {
  readonly dir = mkdtempSync(join(tmpdir(), "vault-relay-"));
  readonly address = join(this.dir, "relay.sock");
  readonly hellos: Line[] = [];
  readonly requests: Line[] = [];
  readonly sockets = new Set<Socket>();
  server!: Server;
  answer: (request: Line, socket: Socket) => string | undefined;

  constructor(answer: (request: Line, socket: Socket) => string | undefined) {
    this.answer = answer;
  }

  async start() {
    rmSync(this.address, { force: true });
    this.server = createServer((socket) => {
      this.sockets.add(socket);
      socket.on("close", () => this.sockets.delete(socket));
      let buffered = "";
      let greeted = false;
      socket.setEncoding("utf8");
      socket.on("data", (chunk: string) => {
        buffered += chunk;
        let end: number;
        while ((end = buffered.indexOf("\n")) >= 0) {
          const line = JSON.parse(buffered.slice(0, end)) as Line;
          buffered = buffered.slice(end + 1);
          if (!greeted) {
            this.hellos.push(line);
            if (line.token !== TOKEN) {
              socket.destroy();
              return;
            }
            greeted = true;
            socket.write('{"ready":true}\n');
            continue;
          }
          this.requests.push(line);
          const answer = this.answer(line, socket);
          if (answer !== undefined) socket.write(`{"id":${line.id},${answer}}\n`);
        }
      });
    });
    await new Promise<void>((resolve) => this.server.listen(this.address, resolve));
    return this;
  }

  // Close the socket and every connection, as a module restart does.
  async stop() {
    for (const socket of this.sockets) socket.destroy();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  async end() {
    if (this.server.listening) await this.stop();
    rmSync(this.dir, { recursive: true, force: true });
  }

  // How many requests for `op` reached the relay.
  count(op: string) {
    return this.requests.filter((request) => request.op === op).length;
  }
}

export function replying(request: Line) {
  switch (request.op) {
    case "credential.get_scoped": return `"reply":${RECEIPT}`;
    case "credential.list_scoped": return `"reply":${LISTING}`;
    case "credential.report_auth_failure":
    case "usage.report_scoped": return '"reply":{"result":{"accepted":true}}';
    case "usage.get": return '"reply":{"result":[],"completeProviders":["claude"]}';
    default: return undefined;
  }
}

// A relay answer that records each watch the client opens with `op`, for `next()` to hand
// out in order, and answers nothing else.
export function watches(op: string) {
  const opened: { socket: Socket; id: unknown }[] = [];
  return {
    answer(request: Line, socket: Socket) {
      if (request.op === op) opened.push({ socket, id: request.id });
      return undefined;
    },
    async next() {
      while (opened.length === 0) await sleep(5);
      return opened.shift()!;
    },
    // How many opened watches `next()` hasn't handed out yet.
    waiting() {
      return opened.length;
    },
  };
}

export async function failure(promise: Promise<unknown>): Promise<VaultError> {
  try {
    await promise;
  } catch (error) {
    return error as VaultError;
  }
  assert.fail("the call didn't fail");
}

export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function until(what: string, done: () => boolean) {
  const deadline = Date.now() + 5_000;
  while (!done()) {
    assert.ok(Date.now() < deadline, `never: ${what}`);
    await sleep(5);
  }
}

// The notice `NOTICE` with sequence number `seq`.
function notice(seq: number) {
  return NOTICE.replace('"seq":1', `"seq":${seq}`);
}

// The outage cases, for the accessor `create` makes clients of.
export function outageCases(create: (options: RelayOptions) => VaultClient) {
  test("a read that the vault refuses for now is asked again for a short while, and a report isn't", async () => {
    const refused = '"reply":{"result":{"error":{"class":"transient","code":"busy"}}}';
    let refusals = 2;
    const relay = await new FakeRelay((request) =>
      request.op === "credential.get_scoped" && refusals-- <= 0 ? `"reply":${RECEIPT}` : refused).start();
    const client = create({ address: relay.address, token: TOKEN, plugin: "anthropic-auth",
      retryMs: 5, refusedMs: 200, outageMs: 60_000 });
    try {
      const receipt = await client.getScoped({ credentialId: "oauth:anthropic" });
      assert.equal(receipt.credentialId, "oauth:anthropic");
      assert.equal(relay.count("credential.get_scoped"), 3);
      const started = Date.now();
      await assert.rejects(client.listScoped(), { code: "busy", class: "transient" });
      assert.ok(Date.now() - started < 5_000, "the plugin can go on with another login");
      assert.ok(relay.count("credential.list_scoped") > 1);
      await assert.rejects(client.reportAuthFailureScoped({ credentialId: "oauth:anthropic", providerStatus: 401, recordVersion: 1, reporterSource: "direct" }));
      assert.equal(relay.count("credential.report_auth_failure"), 1);
    } finally {
      client.close();
      await relay.end();
    }
  });

  test("a read waits out a relay restart and is answered on the same socket with the same token", async () => {
    const relay = await new FakeRelay(replying).start();
    const client = create({ address: relay.address, token: TOKEN, plugin: "anthropic-auth", retryMs: 10 });
    try {
      assert.equal((await client.getScoped({ credentialId: "oauth:anthropic" })).recordVersion, 42);
      await relay.stop();
      const read = client.getScoped({ credentialId: "oauth:anthropic" });
      const listed = client.listScoped();
      await sleep(150);
      await relay.start();
      assert.equal((await read).recordVersion, 42);
      assert.equal((await listed).rows.length, 1);
      assert.ok(relay.hellos.length >= 2, `${relay.hellos.length} connections`);
      assert.ok(relay.hellos.every((hello) => hello.token === TOKEN && hello.plugin === "anthropic-auth"));
    } finally {
      client.close();
      await relay.end();
    }
  });

  test("a read the relay doesn't answer is asked again, and past the outage deadline fails vault_unavailable", async () => {
    const relay = await new FakeRelay(() => undefined).start();
    const client = create({ address: relay.address, token: TOKEN, plugin: "openai-auth", deadlineMs: 50, outageMs: 300, retryMs: 10 });
    try {
      const started = Date.now();
      const unanswered = await failure(client.getScoped({ credentialId: "chatgpt:openai" }));
      assert.deepEqual({ code: unanswered.code, class: unanswered.class }, { code: "vault_unavailable", class: undefined });
      assert.ok(Date.now() - started >= 300, `failed after ${Date.now() - started} ms`);
      assert.ok(relay.count("credential.get_scoped") >= 2, `asked ${relay.count("credential.get_scoped")} times`);
      // A relay that stays down: the same.
      await relay.stop();
      assert.equal((await failure(client.listScoped())).code, "vault_unavailable");
    } finally {
      client.close();
      await relay.end();
    }
  });

  test("a token the relay doesn't take is never answered: the read fails vault_unavailable past the outage deadline", async () => {
    const relay = await new FakeRelay(replying).start();
    const client = create({ address: relay.address, token: "b".repeat(64), plugin: "anthropic-auth", outageMs: 200, retryMs: 10 });
    try {
      assert.equal((await failure(client.listScoped())).code, "vault_unavailable");
      assert.equal(relay.requests.length, 0);
    } finally {
      client.close();
      await relay.end();
    }
  });

  test("a report is sent again only when it was never written, so each is applied once", async () => {
    // The relay applies each report it reads, and answers as `reply` says: `undefined`
    // drops the connection before answering, `null` leaves it unanswered.
    let reply: string | null | undefined = '"reply":{"result":{"accepted":true}}';
    const relay = await new FakeRelay((request, socket) => {
      if (reply === undefined) {
        socket.destroy();
        return undefined;
      }
      return reply ?? undefined;
    }).start();
    const client = create({ address: relay.address, token: TOKEN, plugin: "anthropic-auth", deadlineMs: 100, outageMs: 1_000, retryMs: 10 });
    const authFailure = () => client.reportAuthFailureScoped({ credentialId: "oauth:anthropic", providerStatus: 401, recordVersion: 42, reporterSource: "direct" });
    const usage = () => client.reportUsageScoped({ credentialId: "oauth:anthropic", reading: { provider: "claude", observedAtMs: 1 } });
    try {
      // Written, and the connection lost before the answer: not sent again.
      reply = undefined;
      assert.equal((await failure(authFailure())).code, "connection_closed");
      assert.equal(relay.count("credential.report_auth_failure"), 1);
      assert.equal((await failure(usage())).code, "connection_closed");
      assert.equal(relay.count("usage.report_scoped"), 1);
      // Written, and never answered: not sent again either.
      reply = null;
      assert.equal((await failure(authFailure())).code, "timeout");
      assert.equal((await failure(usage())).code, "timeout");
      await sleep(100);
      assert.equal(relay.count("credential.report_auth_failure"), 2);
      assert.equal(relay.count("usage.report_scoped"), 2);
      // Never written while the relay was away: sent once it is back, and applied. The
      // client first sees its connection closed, so neither report goes out on it.
      reply = '"reply":{"result":{"accepted":true}}';
      await relay.stop();
      await sleep(50);
      const sentLate = Promise.all([authFailure(), usage()]);
      await sleep(100);
      await relay.start();
      await sentLate;
      assert.equal(relay.count("credential.report_auth_failure"), 3);
      assert.equal(relay.count("usage.report_scoped"), 3);
    } finally {
      client.close();
      await relay.end();
    }
  });

  test("watchScoped is opened again across a relay restart and keeps delivering, never ending transport_lost", async () => {
    const opened = watches("auth.watch_scoped");
    const relay = await new FakeRelay(opened.answer).start();
    const client = create({ address: relay.address, token: TOKEN, plugin: "anthropic-auth", retryMs: 10 });
    try {
      const notices: unknown[] = [];
      const watch = client.watchScoped((seen) => notices.push(seen));
      let outcome: unknown;
      void watch.closed.then((settled) => { outcome = settled; });
      let watching = await opened.next();
      watching.socket.write(`{"id":${watching.id},"notice":${notice(1)}}\n`);
      await until("the first notice", () => notices.length === 1);
      // The module restarts: the relay ends the watch, then closes the connection.
      watching.socket.write(`{"id":${watching.id},"end":{"kind":"transport_lost"}}\n`);
      await relay.stop();
      await sleep(50);
      await relay.start();
      await until("the watch opened again, or ended", () => opened.waiting() > 0 || outcome !== undefined);
      assert.equal(outcome, undefined);
      watching = await opened.next();
      assert.deepEqual(relay.hellos.at(-1), { token: TOKEN, plugin: "anthropic-auth" });
      watching.socket.write(`{"id":${watching.id},"notice":${notice(2)}}\n`);
      await until("the notice after the restart", () => notices.length === 2);
      assert.deepEqual(notices, [JSON.parse(notice(1)), JSON.parse(notice(2))]);
      assert.equal(outcome, undefined);
      watch.stop();
      assert.deepEqual(await watch.closed, { kind: "stopped" });
    } finally {
      client.close();
      await relay.end();
    }
  });

  test("watchUsage is opened again across a relay restart, and its closed doesn't reject", async () => {
    const opened = watches("usage.watch");
    const relay = await new FakeRelay(opened.answer).start();
    const client = create({ address: relay.address, token: TOKEN, plugin: "anthropic-auth", retryMs: 10 });
    try {
      const bodies: unknown[] = [];
      const watch = client.insula.watchUsage((body) => bodies.push(JSON.parse(new TextDecoder().decode(body))));
      let rejected: unknown;
      watch.closed.catch((error: unknown) => { rejected = error; });
      let watching = await opened.next();
      await relay.stop();
      await sleep(50);
      await relay.start();
      await until("the watch opened again, or rejected", () => opened.waiting() > 0 || rejected !== undefined);
      assert.equal(rejected, undefined);
      watching = await opened.next();
      watching.socket.write(`{"id":${watching.id},"notice":{"account":"a1","epoch":"e","kind":"changed","provider":"claude","seq":2}}\n`);
      watching.socket.write(`{"id":${watching.id},"end":{"kind":"ended"}}\n`);
      await watch.closed;
      assert.deepEqual(bodies, [{ account: "a1", epoch: "e", kind: "changed", provider: "claude", seq: 2 }]);
    } finally {
      client.close();
      await relay.end();
    }
  });

  test("a watch whose relay stays away past the outage deadline ends vault_unavailable", async () => {
    const relay = await new FakeRelay(() => undefined).start();
    const client = create({ address: relay.address, token: TOKEN, plugin: "anthropic-auth", outageMs: 200, retryMs: 10 });
    try {
      const scoped = client.watchScoped(() => {});
      const usage = client.insula.watchUsage(() => {});
      // Taken now: the usage watch may end before the scoped one is read below, and a
      // rejection no one was waiting for yet fails the test on its own.
      const usageEnded = failure(usage.closed);
      await until("both watches are open", () => relay.count("auth.watch_scoped") === 1 && relay.count("usage.watch") === 1);
      await relay.stop();
      const ended = await scoped.closed;
      assert.equal(ended.kind, "transport_lost");
      assert.equal((ended as { error: VaultError }).error.code, "vault_unavailable");
      assert.equal((await usageEnded).code, "vault_unavailable");
    } finally {
      client.close();
      await relay.end();
    }
  });
}
