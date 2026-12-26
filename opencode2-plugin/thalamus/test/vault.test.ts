import assert from "node:assert/strict";
import { test } from "node:test";
import type { VaultAccessor, VaultError } from "../vault.ts";
import { createVaultClient, installVault, RELAY_ENV, RELAY_TOKEN_ENV } from "../vault.ts";
import { conditionCases } from "./vault-conditions.ts";
import { failure, FakeRelay, NOT_FOUND, NOTICE, outageCases, replying, TOKEN, watches } from "./vault-outage.ts";

const ACCESSOR = Symbol.for("cortexkit.vault");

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
    ["clearCondition", "close", "getScoped", "insula", "listScoped", "reportAuthFailureScoped", "reportCondition", "reportUsageScoped", "watchScoped"]);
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

conditionCases(createVaultClient);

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
      auth: undefined, hosts: undefined, invalidKey: undefined, baseUrl: undefined, headers: undefined,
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

test("watchScoped passes the vault's notices, ends as the vault refuses it, and stops its own watch", async () => {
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
    watch.stop();

    // A refusal ends it with the vault's refusal; stop() ends it as stopped and tells
    // the relay.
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

// Across a relay outage; the Pi extension's copy of the accessor runs the same cases.
outageCases(createVaultClient);
