import assert from "node:assert/strict";
import test from "node:test";
import { createTrustCheck, isTrustRefusal, TRUST_ENV, TRUST_ID_ENV } from "../catalog-trust.ts";

const A = "a".repeat(32);
const B = "b".repeat(32);
const file = (state: string, id = A) => JSON.stringify({
  format: "cortexkit-catalog-trust/v1", state, id, since_ms: 0, key_list_seq: 0, reason: "",
});

// A checker over a file the test changes, and a clock the test moves.
function rig(id: string | undefined, first: string | undefined) {
  const state = { text: first, at: 0, reads: 0, slept: 0 };
  const check = createTrustCheck({
    env: { [TRUST_ENV]: "/trust.json", ...(id ? { [TRUST_ID_ENV]: id } : {}) },
    read: async () => {
      state.reads += 1;
      if (state.text === undefined) throw new Error("ENOENT");
      return state.text;
    },
    now: () => state.at,
    sleep: async (ms) => { state.slept += ms; },
  })!;
  return { state, code: async () => (await check())?.code };
}

test("without a trust file path there is nothing to check", () => {
  assert.equal(createTrustCheck({ env: {} }), undefined);
  assert.equal(createTrustCheck({ env: { [TRUST_ID_ENV]: A } }), undefined);
});

test("only a verified file of the launch's own period lets its requests out", async () => {
  for (const [id, text, expected] of [
    [A, file("verified"), undefined],
    [A, file("verified", B), "catalog_replaced"],
    [A, file("withdrawn"), "catalog_withdrawn"],
    [A, file("first_release_pending"), "catalog_replaced"],
    [A, undefined, "catalog_unchecked"],
    [A, "{", "catalog_unchecked"],
    [A, file("paused"), "catalog_unchecked"],
    [A, file("verified").replace("/v1", "/v2"), "catalog_unchecked"],
    // Started without an id, a program uses its own tables: only a withdrawal stops it.
    [undefined, file("verified", B), undefined],
    [undefined, file("first_release_pending"), undefined],
    [undefined, undefined, undefined],
    [undefined, file("withdrawn"), "catalog_withdrawn"],
  ] as const) {
    assert.equal(await rig(id, text).code(), expected, `${id} ${text}`);
  }
});

test("a read serves one second and the next request reads again", async () => {
  const { state, code } = rig(A, file("verified"));
  await Promise.all([code(), code()]);
  assert.equal(state.reads, 1);
  state.text = file("withdrawn");
  state.at = 999;
  assert.equal(await code(), undefined);
  state.at = 1_000;
  assert.equal(await code(), "catalog_withdrawn");
  assert.equal(state.reads, 2);
});

test("a withdrawal outlives its file and ends only with a verified one", async () => {
  for (const id of [A, undefined]) {
    const { state, code } = rig(id, file("withdrawn"));
    assert.equal(await code(), "catalog_withdrawn");
    state.text = undefined;
    state.at = 5_000;
    assert.equal(await code(), "catalog_withdrawn");
    state.text = file("verified");
    state.at = 10_000;
    assert.equal(await code(), undefined);
  }
});

test("a file being replaced is read once more before a request is refused", async () => {
  const { state, code } = rig(A, undefined);
  const answer = code();
  state.text = file("verified");
  assert.equal(await answer, undefined);
  assert.deepEqual([state.reads, state.slept], [2, 100]);
});

test("a refusal is recognised from the text OpenCode keeps of it", async () => {
  const refusal = await createTrustCheck({ env: { [TRUST_ENV]: "x" }, read: async () => file("withdrawn") })!();
  assert.ok(isTrustRefusal(refusal!.message));
  assert.ok(!isTrustRefusal("rate limited"));
});

test("every send checks first, and its refusal is final", async () => {
  const { createSends } = await import("../sends.ts");
  const refusal = Object.assign(new Error("refused"), { code: "catalog_withdrawn" as const });
  const sends = createSends(async () => refusal);
  for (const send of [sends.http, sends.handshake, sends.frame]) await assert.rejects(send({} as never), refusal);
  const message = (await createTrustCheck({ env: { [TRUST_ENV]: "x" }, read: async () => file("withdrawn") })!())!.message;
  const retry = { error: { message }, decision: { retry: true, delay: 1 } };
  await sends.retry(retry as never);
  assert.deepEqual(retry.decision, { retry: false });
  const other = { error: { message: "overloaded" }, decision: { retry: true, delay: 1 } };
  await sends.retry(other as never);
  assert.deepEqual(other.decision, { retry: true, delay: 1 });
});
