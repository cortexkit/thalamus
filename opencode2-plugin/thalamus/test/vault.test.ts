import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import type { Server, Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { VaultAccessor, VaultError } from "../vault.ts";
import { createVaultClient, installVault, RELAY_ENV, RELAY_TOKEN_ENV } from "../vault.ts";

const ACCESSOR = Symbol.for("cortexkit.vault");
const TOKEN = "a".repeat(64);

// Claustrum's own published examples (claustrum
// crates/credentials-module/tests/fixtures/enrollment_wire_contract.json): the
// `credential.get` reply with every optional field present, a listing row, and the uniform
// refusal.
const RECEIPT = '{"result":{"account_id":"00000000-0000-4000-8000-000000000000","credential_id":"oauth:anthropic","email":"consumer@example.invalid","expires_at_ms":1900000000000,"org_name":"Example Org","payload":[102,105,120,116,117,114,101,45,110,111,116,45,97,45,115,101,99,114,101,116],"project_id":"example-project-000000","record_version":42}}';
const LISTING = '{"result":{"credentials":[{"account_id":"00000000-0000-4000-8000-000000000000","auth_method":"oauth","categories":["anthropic-native","llm-provider"],"email":"consumer@example.invalid","id":"oauth:anthropic","operations":["read"],"org_name":"Example Org","plan_tier":"max_20x","plan_tier_source":"operator","provider_ids":["anthropic","claude-code"],"record_version":232,"refresh_adapter":"anthropic","serves":["anthropic"],"state":"active","type":"oauth"}],"grant_tuples":[{"operation":"read","selector":"llm-provider","selector_kind":"category"}],"grants":1,"view":"0GMjpr28i6Slz1xMqyevm73ZGL6qMU/yR0DehAT6OsA="}}';
const NOT_FOUND = '{"result":{"error":{"class":"permanent","code":"not_found"}}}';
const NOTICE = '{"epoch":"00000000000000000000000000000000","keys":"gWYprQh+NPmmtg2ZrKBrOv9X/F9BYAiK+6rtaHR2xxA=","kind":"changed","seq":1,"view":"WJ4kwtxL+iITIKBjbo2xVnNBe5EIH6Xu+QGOrGBoIKs="}';

type Line = Record<string, unknown>;

// A stand-in relay on a Unix socket: it checks the token, records every line, and answers
// each request with what `answer` returns (a raw line body, or nothing to stay silent).
class FakeRelay {
  readonly dir = mkdtempSync(join(tmpdir(), "vault-relay-"));
  readonly address = join(this.dir, "relay.sock");
  readonly hellos: Line[] = [];
  readonly requests: Line[] = [];
  readonly sockets = new Set<Socket>();
  server!: Server;
  readonly answer: (request: Line, socket: Socket) => string | undefined;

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
    await this.stop();
    rmSync(this.dir, { recursive: true, force: true });
  }
}

function replying(request: Line) {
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
function watches(op: string) {
  const opened: { socket: Socket; id: unknown }[] = [];
  return {
    answer(request: Line, socket: Socket) {
      if (request.op === op) opened.push({ socket, id: request.id });
      return undefined;
    },
    async next() {
      while (opened.length === 0) await new Promise((resolve) => setTimeout(resolve, 5));
      return opened.shift()!;
    },
  };
}

async function failure(promise: Promise<unknown>): Promise<VaultError> {
  try {
    await promise;
  } catch (error) {
    return error as VaultError;
  }
  assert.fail("the call didn't fail");
}

test("installVault reads the relay's address and token once, removes both, and installs the accessor", () => {
  const shared = globalThis as { [ACCESSOR]?: VaultAccessor };
  delete shared[ACCESSOR];
  const env: NodeJS.ProcessEnv = { [RELAY_ENV]: "/data/vault-relay/relay.sock", [RELAY_TOKEN_ENV]: TOKEN, CORTEXKIT_VAULT_HOST: "thalamus" };
  assert.equal(installVault(env), true);
  // The marker stays for the plugins; the address and token are gone.
  assert.deepEqual(env, { CORTEXKIT_VAULT_HOST: "thalamus" });
  const accessor = shared[ACCESSOR];
  assert.equal(typeof accessor, "function");
  const client = accessor!("anthropic-auth");
  assert.deepEqual(Object.keys(client).sort(),
    ["close", "getScoped", "insula", "listScoped", "reportAuthFailureScoped", "reportUsageScoped", "watchScoped"]);
  assert.equal(client.insula.connectionFile, "/data/vault-relay/relay.sock");
  // A later call without the variables keeps the accessor it found.
  assert.equal(installVault({}), false);
  assert.equal(shared[ACCESSOR], accessor);
  delete shared[ACCESSOR];
  // Without both variables nothing is installed, and the one given is still removed.
  const half: NodeJS.ProcessEnv = { [RELAY_ENV]: "/data/vault-relay/relay.sock" };
  assert.equal(installVault(half), false);
  assert.deepEqual(half, {});
  assert.equal(shared[ACCESSOR], undefined);
});

test("a receipt is the vault's, field for field, and only the relay's fields are sent", async () => {
  const relay = await new FakeRelay(replying).start();
  const client = createVaultClient({ address: relay.address, token: TOKEN, plugin: "anthropic-auth" });
  try {
    const served = await client.getScoped({ credentialId: "oauth:anthropic", enrollmentToken: "t".repeat(64), minTtlMs: 300_000 });
    // As claustrum-client's decodeCredential reads the same reply.
    assert.deepEqual(served, {
      material: "fixture-not-a-secret",
      recordVersion: 42,
      expiresAtMs: 1900000000000,
      credentialId: "oauth:anthropic",
      projectId: "example-project-000000",
      accountId: "00000000-0000-4000-8000-000000000000",
      email: "consumer@example.invalid",
      orgName: "Example Org",
    });
    assert.deepEqual(relay.hellos, [{ token: TOKEN, plugin: "anthropic-auth" }]);
    assert.deepEqual(relay.requests, [{ id: 1, op: "credential.get_scoped", params: { credential_id: "oauth:anthropic", min_ttl_ms: 300000 } }]);

    const listed = await client.listScoped("t".repeat(64));
    assert.deepEqual(listed.rows.map((row) => [row.id, row.credentialType, row.refreshAdapter, row.authMethod, row.accountId, row.recordVersion]),
      [["oauth:anthropic", "oauth", "anthropic", "oauth", "00000000-0000-4000-8000-000000000000", 232]]);
    assert.equal(listed.view, "0GMjpr28i6Slz1xMqyevm73ZGL6qMU/yR0DehAT6OsA=");
    assert.equal(listed.grants, 1);
    assert.deepEqual(listed.grantTuples, [{ selectorKind: "category", selector: "llm-provider", operation: "read" }]);

    await client.reportAuthFailureScoped({ credentialId: "oauth:anthropic", enrollmentToken: "x", providerStatus: 401, recordVersion: 42, reporterSource: "direct" });
    await client.reportUsageScoped({ credentialId: "oauth:anthropic", reading: { provider: "claude", observedAtMs: 1 } });
    assert.deepEqual(relay.requests.slice(2).map(({ op, params }) => ({ op, params })), [
      { op: "credential.report_auth_failure", params: { credential_id: "oauth:anthropic", provider_status: 401, record_version: 42, reporter_source: "direct" } },
      { op: "usage.report_scoped", params: { credential_id: "oauth:anthropic", reading: { provider: "claude", observedAtMs: 1 } } },
    ]);
    assert.deepEqual(await client.insula.getUsage(), { result: [], completeProviders: ["claude"] });
  } finally {
    client.close();
    await relay.end();
  }
});

test("a relayed refusal carries the vault's code, class and action, with a fixed message", async () => {
  const relay = await new FakeRelay((request) => request.op === "usage.get"
    ? '"error":{"code":"unavailable"}'
    : request.op === "credential.report_auth_failure"
      ? '"reply":{"result":{"accepted":false,"error":{"class":"permanent","code":"not_found"}}}'
      : `"reply":${request.op === "credential.get_scoped" ? '{"result":{"error":{"class":"auth_required","code":"needs_reauth"}}}' : NOT_FOUND}`).start();
  const client = createVaultClient({ address: relay.address, token: TOKEN, plugin: "anthropic-auth" });
  try {
    const listed = await failure(client.listScoped());
    assert.ok(listed instanceof Error);
    assert.deepEqual({ code: listed.code, class: listed.class, action: listed.action }, { code: "not_found", class: "permanent", action: "gone" });
    const read = await failure(client.getScoped({ credentialId: "oauth:secret-looking-id" }));
    assert.deepEqual({ code: read.code, class: read.class, action: read.action }, { code: "needs_reauth", class: "auth_required", action: "reauth" });
    assert.ok(!read.message.includes("oauth:secret-looking-id"), read.message);
    const report = await failure(client.reportAuthFailureScoped({ credentialId: "chatgpt:openai", providerStatus: 401, recordVersion: 1, reporterSource: "direct" }));
    assert.deepEqual({ code: report.code, class: report.class, action: report.action }, { code: "not_found", class: "permanent", action: "gone" });
    // A code the relay passed on without a reply carries only that code.
    const usage = await failure(client.insula.getUsage());
    assert.deepEqual({ code: usage.code, class: usage.class, action: usage.action }, { code: "unavailable", class: undefined, action: undefined });
  } finally {
    client.close();
    await relay.end();
  }
});

test("a closed relay is connection_closed, and a restarted one is reached again", async () => {
  const relay = await new FakeRelay(replying).start();
  const client = createVaultClient({ address: relay.address, token: TOKEN, plugin: "anthropic-auth" });
  try {
    assert.equal((await client.getScoped({ credentialId: "oauth:anthropic" })).recordVersion, 42);
    // The module stops: calls while it is gone fail as an unreachable vault.
    await relay.stop();
    const closed = await failure(client.getScoped({ credentialId: "oauth:anthropic" }));
    assert.deepEqual({ code: closed.code, class: closed.class }, { code: "connection_closed", class: undefined });
    // The module is back, with the same address: the next call reaches it.
    await relay.start();
    assert.equal((await client.getScoped({ credentialId: "oauth:anthropic" })).recordVersion, 42);
  } finally {
    client.close();
    await relay.end();
  }
});

test("a call the relay leaves unanswered fails with timeout, and one cut off by a restart with connection_closed", async () => {
  const relay = await new FakeRelay(() => undefined).start();
  const client = createVaultClient({ address: relay.address, token: TOKEN, plugin: "openai-auth", deadlineMs: 150 });
  try {
    const timeout = await failure(client.getScoped({ credentialId: "chatgpt:openai" }));
    assert.deepEqual({ code: timeout.code, class: timeout.class }, { code: "timeout", class: undefined });
    const cut = client.listScoped();
    await new Promise((resolve) => setTimeout(resolve, 20));
    await relay.stop();
    assert.equal((await failure(cut)).code, "connection_closed");
  } finally {
    client.close();
    await relay.end();
  }
});

test("a wrong token is refused as connection_closed", async () => {
  const relay = await new FakeRelay(replying).start();
  const client = createVaultClient({ address: relay.address, token: "b".repeat(64), plugin: "anthropic-auth" });
  try {
    assert.equal((await failure(client.listScoped())).code, "connection_closed");
  } finally {
    client.close();
    await relay.end();
  }
});

test("watchScoped passes the vault's notices, stops its own watch, and reports a lost relay as transport_lost", async () => {
  const opened = watches("auth.watch_scoped");
  const relay = await new FakeRelay(opened.answer).start();
  const client = createVaultClient({ address: relay.address, token: TOKEN, plugin: "anthropic-auth" });
  try {
    const notices: unknown[] = [];
    const watch = client.watchScoped((notice) => notices.push(notice));
    let watching = await opened.next();
    assert.deepEqual(relay.requests.at(-1), { id: watching.id, op: "auth.watch_scoped", params: {} });
    watching.socket.write(`{"id":${watching.id},"notice":${NOTICE}}\n`);
    while (notices.length === 0) await new Promise((resolve) => setTimeout(resolve, 5));
    assert.deepEqual(notices, [JSON.parse(NOTICE)]);
    await relay.stop();
    const outcome = await watch.closed;
    assert.equal(outcome.kind, "transport_lost");
    assert.equal((outcome as { error: VaultError }).error.code, "connection_closed");

    // A refusal ends it with the vault's refusal; stop() ends it as stopped and tells
    // the relay.
    await relay.start();
    const refused = client.watchScoped(() => {});
    watching = await opened.next();
    watching.socket.write(`{"id":${watching.id},"end":{"kind":"refused","reply":${NOT_FOUND}}}\n`);
    const ended = await refused.closed;
    assert.equal(ended.kind, "refused");
    const refusedWith = (ended as { error: VaultError }).error;
    assert.deepEqual({ code: refusedWith.code, class: refusedWith.class, action: refusedWith.action },
      { code: "not_found", class: "permanent", action: "gone" });
    const stopped = client.watchScoped(() => {});
    watching = await opened.next();
    const id = watching.id;
    stopped.stop();
    assert.deepEqual(await stopped.closed, { kind: "stopped" });
    while (!relay.requests.some((line) => line.id === id && line.stop === true)) await new Promise((resolve) => setTimeout(resolve, 5));
  } finally {
    client.close();
    await relay.end();
  }
});

test("watchUsage passes insula's notices and settles as insula ended or refused it", async () => {
  const opened = watches("usage.watch");
  const relay = await new FakeRelay(opened.answer).start();
  const client = createVaultClient({ address: relay.address, token: TOKEN, plugin: "anthropic-auth" });
  try {
    const bodies: unknown[] = [];
    const watch = client.insula.watchUsage((body) => bodies.push(JSON.parse(new TextDecoder().decode(body))));
    let watching = await opened.next();
    watching.socket.write(`{"id":${watching.id},"notice":{"account":"a1","epoch":"e","kind":"changed","provider":"claude","seq":2}}\n`);
    watching.socket.write(`{"id":${watching.id},"end":{"kind":"ended"}}\n`);
    await watch.closed;
    assert.deepEqual(bodies, [{ account: "a1", epoch: "e", kind: "changed", provider: "claude", seq: 2 }]);
    const refused = client.insula.watchUsage(() => {});
    watching = await opened.next();
    watching.socket.write(`{"id":${watching.id},"end":{"kind":"refused","code":"usage_watch_limit"}}\n`);
    assert.equal((await failure(refused.closed)).code, "usage_watch_limit");
  } finally {
    client.close();
    await relay.end();
  }
});
