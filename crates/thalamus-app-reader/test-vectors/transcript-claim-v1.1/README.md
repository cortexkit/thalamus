# Served transcript claim contract v1.1

v1.1 adds one rule to v1: every `matched` reply carries `vouchedFromMessageId`,
the id of the oldest message the server compared and therefore vouches for.
A client must treat a matched reply without it as a decode failure; absence
never means the server vouches for the whole claimed range. On the scan route
(OpenCode) the value is the claim's `heldFloorMessageId` when that message is
inside the retained window, the window's oldest message when the floor is below
it, and `sinceMessageId` when the claimed floor comes after it. On the native
route (Broca) an equal lineage proves the whole claimed range, so the value is
the claim's `heldFloorMessageId`. A `diverged` reply carries the field only when
the held floor is below the window; `cursor_expired` never carries it.

The v1.1 files are the v1 captures with `vouchedFromMessageId` added to the three
matched replies (`opencode-matched.json`, `opencode-unchanged.json`,
`broca-matched.json`); every other file is byte-identical to v1. The producing
tests replay against this directory, so the added values are the ones the
runtime serves. v1 stays unchanged because consumers pin its digests.

These are the actual JSON response-body bytes returned by core's
`session.transcript_page` runtime arms in the tests below, captured with
`serde_json::to_vec` (compact JSON, no trailing newline). They are not hand-written
response templates. The tests replace only the provider transport: core still
routes the operation, observes activity, records snapshots, evaluates claims,
maps Broca rows, and decorates the served reply.

## Producers

The producing tests live in
`crates/prefrontal-core-module/src/llm_runner_consumer/transcript_claim_tests.rs`
and run as part of the `manager_runtime::tests` module in `prefrontal-core-module`.

| File | Producing test | Scenario |
| --- | --- | --- |
| `opencode-newest.json` | `manager_runtime::tests::opencode_transcript_claim_contract_served_fixtures` | Stable newest page; version equals its activity token and names a retained snapshot. |
| `opencode-matched.json` | Same OpenCode test | Claim holding the newest page's version and `restart-0`; one appended turn `restart-1`. |
| `opencode-unchanged.json` | Same OpenCode test | Claim holding the matched reply's version through `restart-1`; matched with empty `newTurns`. |
| `opencode-diverged.json` | Same OpenCode test | Held history rewritten in place; diverged with resync from the first affected message. |
| `opencode-cursor-expired.json` | Same OpenCode test | Original newest-page snapshot evicted from core's bounded cache; cursor_expired with a full resync. |
| `broca-newest.json` | `manager_runtime::tests::broca_transcript_claim_contract_served_fixtures` | Stable native newest page; version is `lineage-claim-1`, not its activity token. |
| `broca-matched.json` | Same Broca test | Claim through `m0` in the same lineage; native read after ordinal 0 returns `m1`. |
| `broca-cursor-expired-window.json` | Same Broca test | No retained ordinal hint and the claimed `m0` is outside the returned page; cursor_expired with resync. |
| `broca-cursor-expired.json` | Same Broca test | Rewritten history has a new lineage; cursor_expired with resync and version `lineage-claim-2`. |

## Phone interpretation

Both routes use core's shared diagnostics shape (also used for Pi sessions):
`{identity: "durable", deltaRead: "scan" | "native", invalidation: "none"}`.
Send the non-empty **version**, not an assumed activity token, as `heldVersion`.
A scan route (OpenCode, like Pi) compares retained message identities and content,
so rewriting held history returns `diverged`. A native route (`deltaRead:
"native"`, Broca) uses the producer's opaque lineage generation: a rewrite
changes that lineage and returns `cursor_expired`, **never `diverged`**. The phone
must treat both verdicts as a request to apply `resync`.

Broca can still match without a core snapshot when its native page contains the
claimed id; the core snapshot is only an ordinal hint. OpenCode needs its retained
snapshot to vouch for held content. A newest page with `discardActivityToken: true`
has **no version** on either route. OpenCode also omits version when its projection
cannot produce a durable-identity snapshot. The two additional
`*_transcript_claim_contract_unstable*_omits_version` tests exercise those cases
through the real runtime arms. Activity-token `unchanged: true` responses remain a
separate fast path; the `opencode-unchanged.json` fixture is instead a claim reply.

The captured activity watermarks and observation timestamps are opaque test-run
values, not usable cursors for a live session. Tests compare fixture contract and
transcript fields while allowing those volatile observations to vary.

## Reproduce and verify

Run from the repository root (unset AFT's injected git overrides as in the worker
guide). Capture writes new bytes only when explicitly enabled:

```sh
env -u GIT_CONFIG_COUNT -u GIT_CONFIG_KEY_0 -u GIT_CONFIG_VALUE_0 \
  CK_TRANSCRIPT_CLAIM_CAPTURE_DIR="$PWD/test-vectors/transcript-claim-v1.1" \
  cargo nextest run -p prefrontal-core-module --lib --bins \
  -E 'test(transcript_claim_contract)' --success-output immediate
(cd test-vectors/transcript-claim-v1.1 && shasum -a 256 *.json > SHA256SUMS)
```

`TRANSCRIPT_CLAIM_FIXTURE` stdout records carry the exact response bytes as well,
for runners that do not copy generated files back. Copy the JSON payload verbatim,
without the record prefix or newline; do not normalize its fields. Regeneration
will change opaque activity tokens and timestamps. With capture disabled, the
same command checks the committed fixture contract fields against fresh served
responses. Verify the committed bytes with:

```sh
(cd test-vectors/transcript-claim-v1.1 && shasum -a 256 -c SHA256SUMS)
```
