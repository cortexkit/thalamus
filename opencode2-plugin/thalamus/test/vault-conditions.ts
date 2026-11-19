import assert from "node:assert/strict";
import { test } from "node:test";
import type { RelayOptions, VaultClient } from "../vault.ts";
import { failure, FakeRelay, LISTING, TOKEN } from "./vault-outage.ts";

const LOGIN = { credentialId: "antigravity:google", recordVersion: 5, enrollmentToken: "plugin-token" };
const REPORT = { ...LOGIN, reason: "provider_verification_required", providerStatus: 403 };
const REPORT_OP = "credential.report_condition";
const CLEAR_OP = "credential.clear_condition";

// Run the same cases against each host's copy of the accessor.
export function conditionCases(createVaultClient: (options: RelayOptions) => VaultClient) {
  test("condition writes send only the scoped wire params and decode acceptance and clear results", async (t) => {
    let cleared = false;
    const relay = await new FakeRelay(({ op }) => {
      if (op === REPORT_OP) return '"reply":{"result":{"accepted":true}}';
      if (op === CLEAR_OP) {
        cleared = !cleared;
        return `"reply":{"result":{"cleared":${cleared}}}`;
      }
    }).start();
    const client = createVaultClient({ address: relay.address, token: TOKEN, plugin: "antigravity-auth" });
    t.after(async () => { client.close(); await relay.end(); });

    const actionUrl = "https://accounts.google.com/check";
    assert.equal(await client.reportCondition({ ...REPORT, actionUrl }), undefined);
    assert.equal(await client.reportCondition(REPORT), undefined);
    assert.equal(await client.clearCondition(LOGIN), true);
    assert.equal(await client.clearCondition(LOGIN), false);
    const identity = { credential_id: "antigravity:google", record_version: 5 };
    const report = { ...identity, reason: "provider_verification_required", provider_status: 403 };
    assert.deepEqual(relay.requests.map(({ op, params }) => ({ op, params })), [
      { op: REPORT_OP, params: { ...report, action_url: actionUrl } },
      { op: REPORT_OP, params: report },
      { op: CLEAR_OP, params: identity },
      { op: CLEAR_OP, params: identity },
    ]);
  });

  test("condition writes surface the vault's refusal codes rather than success or false", async (t) => {
    let code = "condition_not_admitted";
    const relay = await new FakeRelay(({ op }) => {
      const result = {
        [op === CLEAR_OP ? "cleared" : "accepted"]: false,
        error: { code, class: "permanent" },
      };
      return `"reply":${JSON.stringify({ result })}`;
    }).start();
    const client = createVaultClient({ address: relay.address, token: TOKEN, plugin: "antigravity-auth" });
    t.after(async () => { client.close(); await relay.end(); });

    for (code of ["condition_not_admitted", "condition_status_refused", "condition_link_refused", "not_found"]) {
      await assert.rejects(client.reportCondition(REPORT), { code, class: "permanent", action: "gone" });
    }
    await assert.rejects(client.clearCondition(LOGIN), { code: "not_found", class: "permanent", action: "gone" });
    relay.answer = () => '"error":{"code":"unavailable"}';
    assert.equal((await failure(client.clearCondition(LOGIN))).code, "unavailable");
  });

  test("condition writes are sent again only while unwritten, never after a lost reply", async (t) => {
    const relay = await new FakeRelay((_request, socket) => { socket.destroy(); }).start();
    const options = { address: relay.address, token: TOKEN, plugin: "antigravity-auth", outageMs: 100, retryMs: 1 };
    const refused = createVaultClient({ ...options, token: "wrong-relay-token" });
    const connected = createVaultClient(options);
    t.after(async () => { refused.close(); connected.close(); await relay.end(); });

    // A relay that never lets the request onto the wire is tried again until the outage
    // deadline, as a module restart would be waited out.
    await assert.rejects(refused.reportCondition(REPORT), { code: "vault_unavailable" });
    await assert.rejects(refused.clearCondition(LOGIN), { code: "vault_unavailable" });
    assert.ok(relay.hellos.length > 2, "each write reconnected while unwritten");
    assert.equal(relay.requests.length, 0);
    // A write lost after it went out may have been applied: it is never sent twice.
    await assert.rejects(connected.reportCondition(REPORT), { code: "connection_closed" });
    await assert.rejects(connected.clearCondition(LOGIN), { code: "connection_closed" });
    assert.deepEqual(relay.requests.map(({ op }) => op), [REPORT_OP, CLEAR_OP]);
  });

  test("listed conditions reach the plugin independently of row state", async (t) => {
    const listing = JSON.parse(LISTING);
    const row = listing.result.credentials[0];
    listing.result.credentials.push({ ...row, id: "antigravity:google",
      condition: { reason: "future_provider_reason", since_ms: 1234 } });
    const relay = await new FakeRelay(() => `"reply":${JSON.stringify(listing)}`).start();
    const client = createVaultClient({ address: relay.address, token: TOKEN, plugin: "antigravity-auth" });
    t.after(async () => { client.close(); await relay.end(); });

    const { rows } = await client.listScoped();
    assert.equal(Object.hasOwn(rows[0]!, "condition"), false);
    assert.equal(rows[1]?.state, "active");
    assert.deepEqual(rows[1]?.condition, { reason: "future_provider_reason", sinceMs: 1234 });
  });
}
