# Turn-system default reply compatibility samples

These files are for consumer compatibility checks before the writer is merged again.
They contain synthetic fixture data only, produced through broca's real in-process
`serve_connection` management route over framed duplex I/O. No live store, daemon,
account credentials or real provider was used. Replies are not copied from goldens.

## Revisions and capture

- **Before:** production files from master `40df70ef0` (the writer rollback).
- **After:** the original writer `3f711cecc928860e2125c2fbff5adc599048f86e`
  re-applied on top of `40df70ef0`, plus the deliberately updated head tests.
  Delivered as commit `e24a54abecc047a467e29dd2ffd6b8c0db4895e0`, with tracked tree
  `ab3f26f81d418a182a2881bfac378ecca4a12983`, identical to the after capture.
- Both builds report the workspace version at that master, `0.3.299`; the proposed
  release is 0.3.300. The samples do not substitute an implementation version.
- Merging master fast-forwarded this worker branch and removed the writer. It did
  **not** undo the revert automatically. The original writer patch was then applied
  again without a commit, preserving newer master changes and leaving the separate
  Stop rollback alone.
- For the before build, a remote test job restored every path in the original writer
  commit to its exact `40df70ef0` contents. Only the newly added test instrumentation
  remained. None of those remote baseline restorations were copied back.

The tracked test producing the exchanges is
`crates/broca-module-serve/tests/head_read_additions.rs::default_delivery_grant_compatibility_samples_use_the_real_serve_path`.
Setting `BROCA_TURN_SYSTEM_SAMPLE_DIR` exports the exact request serialization and
unmodified `Frame.body` response bytes. The before run selected that one test and
passed (1/1). The after capture ran as part of the requested complete daemon-free
selection:

```sh
BROCA_TURN_SYSTEM_SAMPLE_DIR="$PWD/.cortexkit/internal-docs/samples/turn-system-1101/after" \
NEXTEST_PROFILE=ci scripts/linux-test.sh \
  'package(=broca-module-serve) & !binary(it) & !binary(llm_runner_conformance) & !binary(step_transform_crash)'
```

Result: **1229 passed, 0 failed, 8 skipped** across 40 binaries. All four reported
head tests and the new sample test ran and passed. This is not evidence for native
real-daemon or real-kill conformance; those remain the integrating agent's lanes.

## Contract confirmation

The parent restored the published registry-source contract for master-pinned
llm-runner 0.7.36 at
`.cortexkit/internal-docs/contract-ref/llm-runner-0.7.36/CONTRACT.md`.

- **§4.3, lines 702–710:** `sender.modes` is the runner's supported delivery modes
  after `role.describe.delivery_order_modes` narrowing; a named sender's
  `idle_start` is included only with that plan flag. The rule is shared with
  `delivery_order::admit`, so discovery and admission cannot disagree.
- **§4.3, lines 718–725:** the effective plan governs the next send. The owner gets
  every mode the runner would accept from that owner and `interrupt: true`; a
  planless session reports a sender grant only to its owner.
- **§3, lines 131–140:** `delivery_order_modes` describes the modes the build can
  ever deliver, and describes the runner build rather than a session.

Consequently, when this writer advertises `turn_system`, it also belongs in the
owner's and an allowed named sender's head grant. It is not filtered out merely
because the current provider cannot deliver a system message; §9.7 governs the
per-request template-authority, provider and placement conditions and fallback.
The ownerless-legacy case retains broca's established permissive admission behavior.

## Exchanges and changes

Every request is byte-identical between `before/` and `after/`. All heads use the
default request `{"method":"session.head","params":{}}`.

| Stem | Caller/session | Intended response change |
| --- | --- | --- |
| `role-describe` | Default role discovery | `result.delivery_order_modes` adds `turn_system` after `tool_result` |
| `session-head-owner` | Recorded owner, plan present | `result.sender.modes` adds `turn_system`; `owner: true` and interrupt unchanged |
| `session-head-granted-sender` | Plan-named sender, no flags | Adds `turn_system`; still excludes `idle_start`, no owner flag, interrupt false |
| `session-head-granted-starter` | Plan-named sender with idle-start and interrupt | Adds `turn_system`; permissions otherwise unchanged |
| `session-head-ungranted` | Unnamed caller, plan present | No semantic change; `sender` remains absent |
| `session-head-planless-owner` | Recorded owner, no plan | Adds `turn_system`; retains owner and interrupt flags |
| `session-head-planless-nonowner` | Non-owner, no plan | No semantic change; `sender` remains absent |
| `session-head-ownerless-legacy` | Legacy session with no recorded owner or plan | Adds `turn_system`; same permissive effective owner grant |
| `session-send` | Ordinary prompt to the ownerless legacy session | No semantic change; active send receipt has the same shape |

The change is a new **value in existing arrays**, not an additive response field.
Strict consumer enums/list validation must be checked with the actual after replies.
No test expectation was weakened: planless and unnamed callers still receive no
grant, flags are preserved, legacy admission is exercised by a real send, and the
reasoning-token/output-token assertions remain intact.

## Files, normalization and hashes

- `before/*.request.json` and `after/*.request.json`: exact JSON request bodies
  serialized as the real rig sends them.
- `before/*.response.json` and `after/*.response.json`: exact JSON response frame
  bodies, including `result`. **Use these raw files for reader checks.**
- `*.normalized.json`: comparison-only copies. They replace runtime-generated
  `lineage_id`/`incarnation`, `updated_at`, and the `run-sid-*` send receipt run id.
  The seeded `r1`, all grant modes/flags, all usage and other fields are retained.
- `semantic-diff.json`: independently checked comparison of all nine exchanges.
  After normalization, only the six specified mode arrays change; the other three
  replies are identical. All nine raw request pairs are identical.
- `SHA256SUMS`: hashes of every other file in this directory, including this README,
  the raw exchanges, normalized comparison copies and semantic diff. The checksum
  file intentionally does not hash itself.

Verify the package from this directory with:

```sh
sha256sum -c SHA256SUMS
# macOS alternative:
shasum -a 256 -c SHA256SUMS
```

These sample files are deliberately git-ignored/uncommitted. Consumer approval by
Core, Thalamus, Occipital, Magic Context and the terminal client is still pending;
the passing broca tests do not substitute for those reader checks.
