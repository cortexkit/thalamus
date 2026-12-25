import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import catalog from "../catalog.ts";
import type { VaultAccessor } from "../head/vault.ts";
import { createVaultClient } from "../head/vault.ts";
import thalamus from "../index.ts";
import { conditionCases } from "../../../opencode2-plugin/thalamus/test/vault-conditions.ts";
import { outageCases } from "../../../opencode2-plugin/thalamus/test/vault-outage.ts";
import { fakePi } from "./helpers.ts";

const here = dirname(fileURLToPath(import.meta.url));
const ACCESSOR = Symbol.for("cortexkit.vault");

// The OpenCode 2 plugin's test suite (opencode2-plugin/thalamus/test/vault.test.ts) covers
// the accessor; it covers this one because the two files are the same. The condition and
// relay outage cases also run directly against this copy, at the end of this file.
test("the Pi extension's vault accessor is the OpenCode 2 plugin's, byte for byte", () => {
  assert.equal(
    readFileSync(join(here, "../head/vault.ts"), "utf8"),
    readFileSync(join(here, "../../../opencode2-plugin/thalamus/vault.ts"), "utf8"),
  );
});

test("the extension installs the vault accessor and removes the relay's address and token from the environment", async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "pi-vault-relay-"));
  const address = join(dir, "relay.sock");
  const token = "c".repeat(64);
  const seen: string[] = [];
  // A stand-in relay that answers one receipt, claustrum's fixture reply.
  const server = createServer((socket) => {
    socket.setEncoding("utf8");
    let buffered = "";
    socket.on("data", (chunk: string) => {
      buffered += chunk;
      let end: number;
      while ((end = buffered.indexOf("\n")) >= 0) {
        const line = buffered.slice(0, end);
        buffered = buffered.slice(end + 1);
        seen.push(line);
        const parsed = JSON.parse(line) as { id?: number };
        if (parsed.id === undefined) socket.write('{"ready":true}\n');
        else socket.write(`{"id":${parsed.id},"reply":{"result":{"credential_id":"oauth:anthropic","expires_at_ms":4102444800000,"payload":[102,105,120,116,117,114,101,45,110,111,116,45,97,45,115,101,99,114,101,116],"record_version":1}}}\n`);
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(address, resolve));
  const shared = globalThis as { [ACCESSOR]?: VaultAccessor };
  t.after(() => {
    delete shared[ACCESSOR];
    server.close();
    rmSync(dir, { recursive: true, force: true });
  });
  delete shared[ACCESSOR];
  const env: NodeJS.ProcessEnv = {
    THALAMUS_BRIDGE_TOKEN_FD: "bad",
    THALAMUS_VAULT_RELAY: address,
    THALAMUS_VAULT_RELAY_TOKEN: token,
    CORTEXKIT_VAULT_HOST: "thalamus",
  };
  thalamus(fakePi().api, { env });
  assert.equal(env.THALAMUS_VAULT_RELAY, undefined);
  assert.equal(env.THALAMUS_VAULT_RELAY_TOKEN, undefined);
  assert.equal(env.CORTEXKIT_VAULT_HOST, "thalamus");
  const client = shared[ACCESSOR]!("anthropic-auth");
  try {
    const served = await client.getScoped({ credentialId: "oauth:anthropic", minTtlMs: 300_000 });
    assert.deepEqual(served, { material: "fixture-not-a-secret", recordVersion: 1, expiresAtMs: 4102444800000,
      credentialId: "oauth:anthropic", projectId: undefined, accountId: undefined, email: undefined, orgName: undefined,
      auth: undefined, hosts: undefined, invalidKey: undefined, baseUrl: undefined, headers: undefined });
    assert.deepEqual(seen.map((line) => JSON.parse(line)), [
      { token, plugin: "anthropic-auth" },
      { id: 1, op: "credential.get_scoped", params: { credential_id: "oauth:anthropic", min_ttl_ms: 300000 } },
    ]);
  } finally {
    client.close();
  }
});

test("the Pi catalog entry installs vault access without leaving relay secrets in the environment", (t) => {
  const shared = globalThis as { [ACCESSOR]?: VaultAccessor };
  const previous = shared[ACCESSOR];
  const env = process.env;
  t.after(() => {
    process.env = env;
    if (previous) shared[ACCESSOR] = previous;
    else delete shared[ACCESSOR];
  });
  delete shared[ACCESSOR];
  process.env = {
    CORTEXKIT_VAULT_HOST: "thalamus",
    THALAMUS_VAULT_RELAY: "/unused/catalog-relay.sock",
    THALAMUS_VAULT_RELAY_TOKEN: "fixture-not-a-secret",
  };
  catalog(fakePi().api);
  assert.equal(typeof shared[ACCESSOR], "function");
  assert.deepEqual(process.env, { CORTEXKIT_VAULT_HOST: "thalamus" });
});

conditionCases(createVaultClient);
outageCases(createVaultClient);
