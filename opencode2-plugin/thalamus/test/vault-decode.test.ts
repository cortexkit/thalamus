// What an auth plugin reads of the vault under Thalamus must be what it reads directly. The
// expected values are claustrum-client 0.27.3's answers for the same replies.
import assert from "node:assert/strict";
import { test } from "node:test";
import { decodeCredential, decodeScopedInventory } from "../vault.ts";

const ROW = {
  id: "chatgpt:one", type: "oauth", state: "active", record_version: 3, categories: ["llm-provider"], serves: ["openai"], operations: ["read"],
};
const EVERYTHING = {
  ...ROW, provider: "openai", fusiform_provider_id: "openai", hosts: ["api.example.com"], resource: "https://mcp.example.com", scopes: ["a"],
  incarnation: "inc-1", plan_tier: "plus", plan_tier_source: "detected", plan_tier_observed_at_ms: 1, plan_tier_since_ms: 2,
  token_ends_at_ms: 3, signed_in_at_ms: 4, condition: { reason: "suspended", since_ms: 5 }, github_app: { app_id: "9", slug: "app" },
  provider_ids: ["openai"], auth_method: "chatgpt", refresh_adapter: "openai", charge_basis: "subscription_included",
  charge_basis_source: "plan", created_at_ms: 6, account_id: "account-1", email: "a@example.invalid", org_name: "Example Org",
  org_id: "org-1", person_id: "person-1",
};
const listing = (...credentials: unknown[]) => ({ result: { credentials, view: "v1", grants: 1 } });

test("every field of a row reaches the plugin", () => {
  const { rows, undecodableRows } = decodeScopedInventory(listing(EVERYTHING));
  assert.equal(undecodableRows, undefined);
  assert.deepEqual(rows, [{
    id: "chatgpt:one", provider: "openai", fusiformProviderId: "openai", hosts: ["api.example.com"], resource: "https://mcp.example.com",
    scopes: ["a"], incarnation: "inc-1", planTierObservedAtMs: 1, planTierSinceMs: 2, tokenEndsAtMs: 3, signedInAtMs: 4,
    condition: { reason: "suspended", sinceMs: 5 }, githubApp: { appId: "9", slug: "app" }, categories: ["llm-provider"],
    credentialType: "oauth", serves: ["openai"], providerIds: ["openai"], authMethod: "chatgpt", planTier: "plus", planTierSource: "detected",
    chargeBasis: "subscription_included", chargeBasisSource: "plan", state: "active", refreshAdapter: "openai", recordVersion: 3,
    operations: ["read"], createdAtMs: 6, accountId: "account-1", email: "a@example.invalid", orgName: "Example Org", orgId: "org-1",
    personId: "person-1",
  }]);
});

test("what the vault doesn't know stays away, never empty", () => {
  const [row] = decodeScopedInventory(listing(ROW)).rows;
  for (const field of ["personId", "orgId", "condition", "githubApp", "tokenEndsAtMs", "signedInAtMs", "resource", "scopes"]) {
    assert.ok(!(field in row!), field);
  }
  assert.equal(row!.chargeBasis, "unknown");
});

test("a company gateway's key is a row like any other", () => {
  const gateway = { ...ROW, id: "gateway:work", type: "apikey", auth_method: "gateway", provider_ids: ["work-gateway"] };
  assert.deepEqual(decodeScopedInventory(listing(gateway, ROW)).rows.map((row) => [row.id, row.authMethod]),
    [["gateway:work", "gateway"], ["chatgpt:one", undefined]]);
});

test("a row that can't be read is named and left out, and the others stay", () => {
  const { rows, undecodableRows } = decodeScopedInventory(listing(
    { ...ROW, id: "new:kind", auth_method: "a-later-method" }, ROW, { ...ROW, id: "old", record_version: -1 }, 7, { ...ROW, id: "bad", person_id: "" },
  ));
  assert.deepEqual(rows.map((row) => row.id), ["chatgpt:one"]);
  assert.deepEqual(undecodableRows, ["new:kind: invalid_response", "old: invalid_record_version", "row 3: invalid_response", "bad: invalid_response"]);
});

test("every field of a credential reaches the plugin, a gateway's address and headers too", () => {
  const credential = (more: object) => ({ result: { payload: [107], record_version: 1, credential_id: "gateway:work", ...more } });
  assert.deepEqual(decodeCredential(credential({
    expires_at_ms: 5, project_id: "p", account_id: "a", person_id: "person-1", email: "a@example.invalid", org_name: "Example Org",
    auth: { header: "x-api-key", scheme: "raw" }, hosts: ["gw.example.com"], invalid_key: { status: 401, error_code: "bad", error_code_field: "/error/code" },
    base_url: "https://gw.example.com/v1", headers: { "x-team": "one" },
  })), {
    material: "k", recordVersion: 1, expiresAtMs: 5, credentialId: "gateway:work", projectId: "p", accountId: "a", personId: "person-1",
    email: "a@example.invalid", orgName: "Example Org", auth: { header: "x-api-key", scheme: "raw" }, hosts: ["gw.example.com"],
    invalidKey: { status: 401, errorCode: "bad", errorCodeField: "/error/code" }, baseUrl: "https://gw.example.com/v1", headers: { "x-team": "one" },
  });
  assert.deepEqual(decodeCredential(credential({ auth: { header: "authorization", scheme: "later" } })).auth,
    { header: "authorization", scheme: { other: "later" } });
  assert.ok(!("personId" in decodeCredential(credential({}))));
  for (const broken of [{ person_id: "a b" }, { hosts: "x" }, { headers: { a: 1 } }, { auth: {} }, { base_url: 1 }, { invalid_key: { status: 401, error_code: "x" } }]) {
    assert.throws(() => decodeCredential(credential(broken)), { code: "invalid_response" }, JSON.stringify(broken));
  }
});
