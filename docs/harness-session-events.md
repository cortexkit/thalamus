# Harness session events (v1)

The harness module (`ck-thalamus-harness`, module id `thalamus-harness`) publishes one set of
events about the agent sessions it runs. Each event is a past-tense fact about one session: a
turn started, a turn ended, the session went idle, the host process went away. Every
CortexKit module and flow subscribes to these instead of watching harness hosts directly.

The Rust types, the subject function and the mapping from adapter events live in
`crates/thalamus-harness/src/session_events.rs`. The pinned vectors are
`crates/thalamus-harness/tests/vectors/session-events-v1.json`.

## Subjects

```
ck.{acct}.event.thalamus-harness.{event}.v1
```

`{event}` is one of `turn_started`, `turn_ended`, `idle`, `host_exited`. `{acct}` is the
account and must be a single subject token (no `.`, `*`, `>` or whitespace). The events land
on the account's `CK_{ACCT}_EVENT` stream.

The subject names the event kind; the payload does not repeat it.

There is no separate error event. An error inside a turn rides the `turn_ended` of the turn
that failed; an error outside any turn (a failed attach, a crash) rides `host_exited`.

## Payload

Each payload is one compact JSON object. Fields appear in the order listed here. An optional
field that has no value is left out, not sent as `null`.

### Envelope (every event)

| Field | Type | Meaning |
|---|---|---|
| `session_ref` | string | The session's correlation key, 32 lowercase hex characters (see "Identity"). |
| `scope` | object or `null` | `{"owner", "ref", "epoch"}`: the scope the session runs under. `null` when the session has no scope. The key is always present. |
| `harness` | enum | `opencode`, `pi`, `claude-code` or `codex`. |
| `seq` | integer | Per-session sequence number. It only increases within one session, across all event kinds, and may skip values (adapter events that publish nothing still use a number). |
| `at_ms` | integer | When the event was published, in Unix milliseconds. |

`scope.owner` is the owning principal's name (for example `reserved:prefrontal-core`),
`scope.ref` the scope's name, and `scope.epoch` its epoch, an integer.

### `turn_started`

| Field | Type | Meaning |
|---|---|---|
| `turn_id` | string | The host's id for the turn. |
| `quality` | enum | How trustworthy the signal is (see "Quality"). |
| `source` | enum | Where the signal came from: `protocol_event`, `hook`, `wire` or `heuristic`. |

### `turn_ended`

| Field | Type | Meaning |
|---|---|---|
| `turn_id` | string | The host's id for the turn. |
| `quality` | enum | How trustworthy the turn-end signal is. |
| `source` | enum | Where the signal came from. |
| `outcome` | enum | `completed`, `stopped` (interrupted) or `failed`. |
| `ended_at_ms` | integer | When the turn ended. It can be earlier than `at_ms` when the outcome was settled later. |
| `error_class` | enum | Only when `outcome` is `failed`, and then required: `provider_capacity`, `provider_quota`, `auth`, `transport`, `harness` or `unknown`. |
| `detail` | string, optional | Only when `outcome` is `failed`: a machine code refining the class (see "Detail"). |

A failed turn whose cause is not known says `error_class: "unknown"`.

### `idle`

No turn is running and nothing is queued.

| Field | Type | Meaning |
|---|---|---|
| `quality` | enum | How trustworthy the idle signal is. |
| `source` | enum | Where the signal came from. |

### `host_exited`

| Field | Type | Meaning |
|---|---|---|
| `reason` | enum | See below. |
| `error_class` | enum, optional | The error behind the exit, same values as on `turn_ended`. |
| `detail` | string, optional | A machine code refining the error (see "Detail"). |

`reason` is one of:

- `stopped`: the module stopped the host on purpose;
- `killed`: a signal from elsewhere ended it;
- `exited`: the host exited on its own, with any exit code;
- `transport_lost`: the connection to the host broke, so what happened to it was not seen;
- `attach_failed`: the module could not attach to the host;
- `unknown`: none of these could be established.

Hosts that report only a free-text reason today are published as `unknown`; the text itself
is never sent and never parsed.

### Detail

`detail` is a machine code such as `http_429` or `token_rejected`, matching
`^[a-z0-9_]{1,64}$`. It is never prose; a decoder refuses any other value.

## Identity

`session_ref` is `cortexkit_role_llm_runner::session_ref(harness, project_root, session)`
over the session's bind tuple, exactly as bound: the first 16 bytes of SHA-256 over the
canonical JSON of the three fields, as 32 lowercase hex characters. The project root is used
verbatim; a resolved symlink or a dropped trailing slash names a different session. Every
module computes the same value from the same bind tuple, so they agree without asking the
harness module.

It is a correlation key, not proof of identity.

## Quality

`quality` says how much to trust a signal: `strong` is the host's own definite report, `weak`
is an indirect sign, `none` means the host gives no such signal.

A weak signal never decides a turn's outcome. When a turn end is `weak` or `none`, `outcome`
is the value the harness adapter settled from a definite source (for example, by reading the
transcript). If the adapter has not settled it, no `turn_ended` is published for that turn.
So every published `outcome` is either the host's definite report or a settled value, never a
guess.

## Privacy

Events never carry message text, tool names or arguments, credentials, error messages, or
paths. The project root and the host's session id reach the wire only inside the
`session_ref` hash. Strings are limited to the hash, the turn id, the scope fields and the
narrow `detail` alphabet.

## Decoding

Decoders refuse unknown fields, unknown enum values, a missing `scope` key, a failed turn
without `error_class`, an `error_class` or `detail` on a turn that did not fail, and malformed
`session_ref` or `detail` values. A consumer never has to guess what an unfamiliar value
means.

## Versioning

This is `v1`. Within `v1` the only allowed change is a new optional field. Because decoders
refuse unknown fields, the publisher starts sending a new optional field only after
consumers run a decoder that knows it. Anything else (a new event, a new enum value, a
renamed, removed or retyped field, a changed meaning) is a new version with its own subjects
ending in `.v2`, published alongside `v1` while consumers move.
