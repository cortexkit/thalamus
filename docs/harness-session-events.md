# Harness session events (v1)

The harness module (`ck-thalamus-harness`, module id `thalamus-harness`) publishes four kinds
of event about each agent session it runs. Each event is a past-tense fact about one session:
a turn started, a turn ended, the session went idle, the host process went away. The intent is
that CortexKit modules and flows follow sessions through these events instead of watching
harness hosts themselves.

The Rust types, the subject function and the mapping from the harness adapters' internal
events live in `crates/thalamus-harness/src/session_events.rs`. Example payloads, with the
inputs that produce them and payloads a decoder must refuse, are in
`crates/thalamus-harness/tests/vectors/session-events-v1.json`.

## Subjects

```
ck.{acct}.event.thalamus-harness.{event}.v1
```

- `{event}` is one of `turn_started`, `turn_ended`, `idle`, `host_exited`.
- `{acct}` is the CortexKit account and must match `[a-z0-9][a-z0-9_]{0,62}`: 1 to 63
  characters, lowercase ASCII letters, digits and `_`, starting with a letter or digit. An
  empty name, uppercase letters, `-`, `.`, `*`, `>`, whitespace and control characters are all
  refused.
- The events land on the account's event stream, `CK_{ACCT}_EVENT`, where `{ACCT}` is the
  account in ASCII uppercase: account `acme` publishes to `CK_ACME_EVENT`.

One subscription covers all four kinds for an account:

```
ck.acme.event.thalamus-harness.*.v1
```

The subject names the event kind; the payload does not repeat it.

There is no separate error event. An error during a turn is part of that turn's `turn_ended`;
an error outside any turn (a failed attach, a crash) is part of `host_exited`.

## Payload

Each payload is one compact JSON object. Fields appear in the order listed here. An optional
field that has no value is left out, never sent as `null`.

All integers are non-negative and fit in 64 bits (0 to 18446744073709551615). JavaScript
numbers are exact only up to 2^53 - 1; a JavaScript consumer that needs `seq` exactly beyond
that should decode it as a big integer.

### Fields on every event

| Field | Type | Meaning |
|---|---|---|
| `session_ref` | string | The session's correlation key, 32 lowercase hex characters (see "Identity"). |
| `scope` | object or `null` | The scope the session runs under (see below), or `null`. The key is always present. |
| `harness` | enum | Which harness runs the session: `opencode`, `pi`, `claude-code` or `codex`. |
| `seq` | integer | The session's event sequence number (see below). |
| `at_ms` | integer | When the event was published, in Unix milliseconds. |

**Scope.** A scope is the unit of authority a session runs under, owned by one CortexKit
module. `scope` is `{"owner", "ref", "epoch"}`:

- `owner` is the owning module, written `reserved:{module id}` (for example
  `reserved:prefrontal-core`; the module id matches `[a-z0-9][a-z0-9_-]{0,62}`);
- `ref` is the scope's name within that owner, matching `^[A-Za-z0-9_.:-]{1,128}$`;
- `epoch` is a counter the owner raises each time it re-creates a scope under the same name,
  so an old scope and a new one with the same name stay distinct.

`scope` is `null` when the session was started without a scope, for example a session the
person opened directly in their own harness.

**Sequence.** `seq` comes from the harness adapter. It increases within one session, across
all four kinds, and may skip numbers (adapter events that publish nothing still use one). A
redelivered event carries the same `seq` as the first delivery, so a consumer can drop
duplicates by `(session_ref, seq)`. Events of different sessions are not ordered against each
other. The adapters keep the counter in their durable session checkpoint, so it continues to
increase when a session is resumed after the harness module restarts.

### `turn_started`

| Field | Type | Meaning |
|---|---|---|
| `turn_id` | string | The turn's pairing key (see "Turns"). |
| `quality` | enum | How trustworthy the turn-start signal is (see "Quality"). |
| `source` | enum | Where the signal came from (see "Source"). |

### `turn_ended`

| Field | Type | Meaning |
|---|---|---|
| `turn_id` | string | The same pairing key as the turn's `turn_started`. |
| `quality` | enum | How trustworthy the turn-end signal is. |
| `source` | enum | Where the turn-end signal came from. |
| `outcome` | enum | How the turn ended (see below). |
| `ended_at_ms` | integer | When the turn ended, in Unix milliseconds. It equals `at_ms` when the host gives no separate end time, and is earlier than `at_ms` when the outcome was reconciled later. |
| `error_class` | enum | Present only when `outcome` is `failed`, and then always present (see "Error class"). |
| `detail` | string, optional | May be present only when `outcome` is `failed` (see "Detail"). |

`outcome` is one of:

- `completed`: the turn ran to its end;
- `stopped`: the turn was interrupted before its end. The event does not say by whom: the
  person, the harness module acting on a caller's request, and the host can all interrupt a
  turn;
- `failed`: the turn ended with an error. A failed turn whose cause is not known says
  `error_class: "unknown"`.

### `idle`

No turn is running and nothing is queued for the session.

| Field | Type | Meaning |
|---|---|---|
| `quality` | enum | How trustworthy the idle signal is. |
| `source` | enum | Where the idle signal came from. |

### `host_exited`

| Field | Type | Meaning |
|---|---|---|
| `reason` | enum | Why the host went away (see below). |
| `error_class` | enum, optional | The error behind the exit, if one is known. |
| `detail` | string, optional | A machine code about the exit. It may appear with or without `error_class`. |

`reason` is one of:

- `stopped`: the harness module stopped the host on purpose;
- `killed`: a signal from outside the harness module ended it;
- `exited`: the host exited on its own, with any exit code;
- `transport_lost`: the connection to the host broke while the process was still identified as alive;
- `attach_failed`: the harness module could not attach to the host;
- `unknown`: the adapter could not establish any of the causes above. The internal adapter event
  carries this same closed enum, never exit prose; prose is neither parsed nor sent.

### Quality

`quality` describes the signal behind the event (for `turn_ended`, the sign that the turn
ended), not the outcome.

- `strong`: the host's own definite report;
- `weak`: an indirect sign that can be early, late or wrong;
- `none`: the host gives no such signal; the event was inferred entirely by the harness
  module.

### Source

- `protocol_event`: a lifecycle event in the host's own control protocol;
- `hook`: a hook or plugin callback the host runs;
- `wire`: traffic observed between the host and its model provider;
- `heuristic`: the harness module's inference from indirect evidence, such as reading the
  transcript.

### Error class

- `provider_capacity`: the model provider was overloaded or unavailable;
- `provider_quota`: a usage limit or rate limit of the account at the provider was reached;
- `auth`: credentials were missing, expired or refused;
- `transport`: a connection on the way to the provider or the host failed;
- `harness`: the harness host itself failed;
- `unknown`: the cause is not known.

### Detail

`detail` is a machine code such as `http_429` or `token_rejected`, matching
`^[a-z0-9_]{1,64}$`. It is never prose, and a decoder refuses any other value. On
`turn_ended` it appears only when the turn failed; on `host_exited` it does not depend on
`error_class`.

## Turns

`turn_id` is an opaque key, 32 lowercase hex characters, that pairs a turn's `turn_started`
with its `turn_ended`. It is stable for one turn of one session and differs between turns.
Do not parse it: it is a hash, and the host's own turn id is never sent.

A `turn_started` may have no `turn_ended`. That happens when the host's turn-end signal was
`weak` or `none` and the harness module could not reconcile the outcome (see "The outcome
rule"). For a subscriber, such a turn is over at the session's next `turn_started`, `idle` or
`host_exited`, whichever comes first.

## The outcome rule

A weak signal never decides a turn's outcome. When a turn end is `strong`, `outcome` is the
host's report. When it is `weak` or `none`, `outcome` is the value the harness module
reconciled from a definite source, such as the transcript. If it could not reconcile one, no
`turn_ended` is published for that turn. So every published `outcome` is either the host's
definite report or a reconciled value, never a guess.

## Identity

`session_ref` is the first 16 bytes of SHA-256, as 32 lowercase hex characters, computed by
`cortexkit_role_llm_runner::session_ref(harness, project_root, session)` from three inputs:

- `harness`: the harness wire name, `opencode`, `pi`, `claude-code` or `codex`;
- `project_root`: the session's project root exactly as it was admitted, not canonicalised. A
  resolved symlink, a removed `./` or a dropped trailing slash gives a different value;
- `session`: the host's native session id (for OpenCode, its `ses_…` id).

Every module that computes it from the same three inputs gets the same value, without asking
the harness module. The `bind` entries in the example file show inputs next to the resulting
`session_ref`.

`session_ref` is a correlation key, not proof of identity: anyone can compute it, and anyone
who can guess a project root and session id can compute the value for that session.

## Privacy

Events never carry message text, tool names or arguments, credentials, error messages, or
paths. The project root and the host's session id appear only inside the `session_ref` hash,
and the host's turn id only inside the `turn_id` hash. Every string field has a closed shape
(the two hashes, the scope owner and ref, and `detail`), and a value outside its shape cannot
be encoded or decoded.

## Decoding

Decoders refuse unknown fields, unknown enum values, a missing `scope` key, a failed turn
without `error_class`, an `error_class` or `detail` on a turn that did not fail, and any
string outside its shape. A consumer never has to guess what an unfamiliar value means.

## Versioning

This is version 1, and the subjects end in `.v1`. Within version 1 the only allowed change is
a new optional field. Because decoders refuse unknown fields, the harness module starts
sending a new optional field only after consumers run a decoder that knows it. Anything else
(a new event, a new enum value, a renamed, removed or retyped field, a changed meaning) is a
new version with its own subjects ending in `.v2`, published alongside `.v1` while consumers
move.
