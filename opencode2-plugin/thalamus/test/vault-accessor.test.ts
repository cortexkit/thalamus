import assert from "node:assert/strict";
import { test } from "node:test";
import thalamusPlugin from "../index.ts";
import accessorPlugin, { installVaultOnce } from "../vault-accessor/index.ts";
import type { VaultAccessor } from "../vault.ts";
import { RELAY_ENV, RELAY_TOKEN_ENV } from "../vault.ts";

const ACCESSOR = Symbol.for("cortexkit.vault");
const TOKEN = "a".repeat(64);
const shared = globalThis as { [ACCESSOR]?: VaultAccessor };

// A stand-in for OpenCode's plugin context that writes down every property a plugin reads
// on it and every call it makes, at any depth. Each call answers a registration, as
// OpenCode's hook and transform calls do.
function recorder(log: string[], path = "ctx"): unknown {
  return new Proxy(function () {}, {
    get(_target, key) {
      const at = `${path}.${String(key)}`;
      log.push(at);
      return recorder(log, at);
    },
    apply() {
      log.push(`${path}()`);
      return Promise.resolve({ dispose: async () => {} });
    },
  });
}

function relaySettings() {
  process.env[RELAY_ENV] = "/data/vault-relay/relay.sock";
  process.env[RELAY_TOKEN_ENV] = TOKEN;
}

// Plugins' setups take OpenCode's context; the accessor plugin's ignores it.
async function setUp(plugin: { setup: unknown }, ctx: unknown) {
  await (plugin.setup as (ctx: unknown) => Promise<void>)(ctx);
}

test("the vault accessor plugin installs the accessor from the environment and registers nothing", async () => {
  delete shared[ACCESSOR];
  relaySettings();
  const touched: string[] = [];
  await setUp(accessorPlugin, recorder(touched));
  assert.deepEqual(touched, [], "the vault accessor plugin used OpenCode's context: it must register nothing");
  assert.equal(typeof shared[ACCESSOR], "function");
  assert.equal(shared[ACCESSOR]!("anthropic-auth").insula.connectionFile, "/data/vault-relay/relay.sock");
  assert.equal(process.env[RELAY_ENV], undefined);
  assert.equal(process.env[RELAY_TOKEN_ENV], undefined);
  // The same context records what the Thalamus plugin registers, so an empty record above
  // means the accessor plugin registered nothing, not that nothing could be seen.
  const registered: string[] = [];
  await setUp(thalamusPlugin, recorder(registered));
  assert.ok(registered.includes("ctx.session.hook()"), registered.join("\n"));
  delete shared[ACCESSOR];
});

test("an installed accessor is kept: neither plugin installs a second one", async () => {
  delete shared[ACCESSOR];
  relaySettings();
  assert.equal(installVaultOnce(process.env), true);
  const first = shared[ACCESSOR];
  assert.equal(typeof first, "function");
  // Settings in the environment again do not replace it, and are removed all the same.
  relaySettings();
  assert.equal(installVaultOnce(process.env), false);
  assert.equal(shared[ACCESSOR], first);
  assert.equal(process.env[RELAY_ENV], undefined);
  assert.equal(process.env[RELAY_TOKEN_ENV], undefined);
  relaySettings();
  await setUp(accessorPlugin, recorder([]));
  assert.equal(shared[ACCESSOR], first);
  // The Thalamus plugin, loading after the accessor plugin, keeps it too.
  relaySettings();
  await setUp(thalamusPlugin, recorder([]));
  assert.equal(shared[ACCESSOR], first);
  assert.equal(process.env[RELAY_ENV], undefined);
  assert.equal(process.env[RELAY_TOKEN_ENV], undefined);
  delete shared[ACCESSOR];
});

test("without the relay settings the vault accessor plugin installs nothing", async () => {
  delete shared[ACCESSOR];
  delete process.env[RELAY_ENV];
  delete process.env[RELAY_TOKEN_ENV];
  await setUp(accessorPlugin, recorder([]));
  assert.equal(shared[ACCESSOR], undefined);
});
