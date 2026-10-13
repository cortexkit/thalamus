# Harness `agent-data/v1`

## Ownership and encoding

The module serves the ten typed ops on the contract's `SERVICE_ID`, an
`internal_service` with bulk transport and `agent_facing: false`. The manifest
also provides `agent-data/v1`. Only the daemon-stamped `reserved:entorhinal`
principal is admitted, before decoding or opening the store.

The declared kinds are `opencode-session`, `pi-session`, and
`claude-code-session`. Each ref is exactly
`cortexkit_role_llm_runner::session_ref(harness, project_root, native_id)`.
Resolution scans the module's durable session records and recomputes that value;
it never treats a receipt's session handle as evidence of the bind tuple.
`project_root` is stored verbatim, including trailing separators and `.` segments.
Unrecorded source refs are `unknown_ref`; an unheld receiver ref is `at_cut`.
A future slice can fall back to Entorhinal's `agent.session_for_ref`, but must
recompute the returned tuple before trusting it. This slice does not call that
not-yet-served read, or register sessions with core.

`harness_ledger` is agent-owned (`sync_class: "agent"`). A stream is UTF-8
newline-delimited JSON, with sorted object keys and one complete snapshot per
line. It appends snapshots to the last exported/imported byte prefix. Array order
preserves receipt acceptance and emulated-steer insertion order. The last line
contains `format`, the session record (harness, native id, verbatim root, lane),
receipts including held queue/steer deliveries and bound host message ids,
emulated-steer bytes/anchors/handover state, and the frozen external check.
Receipt and steer session handles are encoded as the shared ref, not a source
process's adapter handle. Binding a local handle preserves those rows and their
baseline. The format is `thalamus-harness-snapshot/v1`; `endOffset` counts bytes
and `digest` is lowercase SHA-256 over exactly that prefix.

Native conversation bytes are **not** in the snapshot. `prepare.external` carries
the native id, last message id, message count, and SHA-256 checksum. Pi/Claude
JSONL checks cover native file bytes through the last message, including preceding
headers. OpenCode checks use sorted native message/part JSON rows from its
storage files or SQLite tables. Native paths are local locators, not exported.
The bridge has no durable per-step Magic Context outcome table; no outcome store
is fabricated. Host pids, sockets, liveness/checkpoints, leases, provider grants,
callback acknowledgement sequences, and core registration are machine-local.
The receiver must recreate its host and core registration separately.

## Operations and atomicity

| Op | Local mapping |
| --- | --- |
| describe | Declare all three kinds, the agent-owned ledger, and external data. |
| busy | Check native activity plus durable active-turn/in-flight-delivery evidence, in request order; unknown source refs refuse. |
| status | Read the durable per-cut step, or `none`; no ref ownership requirement. |
| prepare | Verify prior door coverage, then re-check busy and freeze receipts/steers and persist snapshot/check/reply in one immediate transaction. |
| export | Admit the persisted bytes, then record the exported baseline and reply; never recompute a prepared cut from live rows. |
| diverged | Read and validate the incoming cut; compare local rows with the last baseline and require the incoming byte stream to extend it. Record the observed local fingerprint without advancing the cut step. |
| import | Validate the exact item set, stream identity, format, lengths and hashes; re-check busy/divergence in the staging transaction. Store only cut payloads and the imported reply, never live rows. |
| activate | Read the real native copy and re-check busy/divergence in the same lease-fenced transaction as replacing every receipt, steer and session record, clearing tombstones, advancing the step and recording the reply. |
| abort | Remove only this cut's freeze/staging and durably record `aborted`; an unseen cut succeeds. Activated/released cuts refuse. |
| release | Convert the source freeze to a durable tombstone naming `holder`; hide source records/receipts/callbacks and enforce subsequent local writes. |

Migration 5 in the additive `harness_ledger` chain creates session records,
per-cut state/replies/payloads/probes, fences, and SQL write guards. The CLI
`--migration-chains` reports version 5. Receipts, staging, step and reply changes
use the same immediate, lease-fenced SQLite transaction. The internal swap flag
is set and cleared inside that transaction, so rollback or process death cannot
leave write guards disabled. A failure between receipt and session replacement
rolls back both; reopening before activation exposes only old live rows plus
staging, and reopening after activation exposes only the new rows.

Refusals record no reply. Successful replies are keyed by `(cutId, op)` and
compared with the crate's order-insensitive repeat helper **before** step/ref-set
checks or dependency calls. Refusals are constrained by `may_refuse` to the
current op's row; an inappropriate dependency refusal becomes `unavailable`.

A missing/behind native copy blocks activation with `external_not_present` and
the same operator note as prepare. An equal copy allows it. An ahead copy,
including equal-length changed history, is a fork: diverged reports `advanced`,
import/activate refuse `local_advanced` and preserve live rows and staging.
A turn in flight, including a native user turn with no module session record,
blocks prepare/import/activate with `busy`. A held delivery is frozen and carried,
not dispatched during a move. Local ledger writers refuse `SessionMoving`, naming
the holder after release. The module does not claim to lock another program's
native files: external activity can still create a fork, and must be re-checked.

## Door boundary deliberately not wired

The local state machine and native checks are implemented; the production route
uses `UnwiredDoor`. Non-empty prepare/export refuse `unavailable` until real
coverage/admission is supplied; diverged/import return `cut_not_ready` until sealed
cut reads exist. No sidecar marker or local unsealed file is substituted for a cut.
In-process `Door` implementations in tests supply coverage, admission, and sealed
cut bytes only to exercise the local participant. Empty ref sets need no I/O.

The next Engram slice must supply one typed client for:

* `session.cover`: verify every previously admitted byte prefix for each
  `sessionRef` and `reserved:thalamus-harness` stream before prepare replies;
* `session.admit`: idempotently admit the frozen snapshot byte prefix, preserving
  its exact length/digest, before export advances;
* `cut.read` plus cut-scoped `session.read`: obtain the exact ref/item set, format,
  stream, end offset, digest and sealed bytes; lag is `cut_not_ready`. The external
  check travels in the snapshot, identical to prepare's external entry.

Engram's existing documented door accepts hex `walBytes` and frames opaque
records (`engram/SESSION_WRITER_CONTRACT.md:292-308`,
`engram/engram-module/src/main.rs:6518-6703`). Its current read returns cloud
records, not cut-scoped byte ranges (`main.rs:6706-6741`); the cited sources do not
specify `session.cover` or compatible `cut.read` fields. Producer access, coverage
and move transaction remain gaps in `engram/AGENT_SYNC.md:351-358`. Inventing those
wire shapes or confusing framed offsets with snapshot byte offsets would break
this contract, so there is no production network adapter in this slice.

## Design references

The normative contract is
`.cortexkit/internal-docs/research/agent-data-v1-CONTRACT-fb87d116.md`; the older
`.cortexkit/internal-docs/research/entorhinal-agent-data-v1-38b0385.md` is background,
not a substitute for the published refusal rows or release reply. Store ownership
and the separate process boundary follow
`.cortexkit/internal-docs/designs/harness-module-design.md` and
`.cortexkit/internal-docs/designs/harness-step1-contract.md`. User-front activity
must also be accounted for, as described in
`.cortexkit/internal-docs/designs/harness-mode3-variants.md`.
