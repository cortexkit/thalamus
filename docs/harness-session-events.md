# Harness session events (v1)

The v1 schema defines four kinds of event about an agent session, each a past-tense fact
about one session: a turn started, a turn ended, the session went idle, the host process
went away. The harness module (`ck-thalamus-harness`) publishes two of them, `turn_started`
and `turn_ended`, as module `thalamus-harness`, for the OpenCode 2, Pi and Claude Code
sessions it hosts. The intent is that CortexKit modules and flows follow sessions through
these events instead of watching harness hosts themselves.

The Rust types and the mapping from the harness adapters' internal events live in
`crates/thalamus-harness/src/session_events.rs`. The module publisher builds subjects
with the shared bus naming library. Example payloads, with the inputs that produce them
and payloads a decoder must refuse, are in
`crates/thalamus-harness/tests/vectors/session-events-v1.json`.

Turn events come from the runner's own run records: a run starting is a turn starting, and
a run ending is the turn ending with the run's outcome (`completed`, `stopped` when the run
was cancelled or interrupted, `failed` otherwise). The runner's record is definite, so these
events are `strong` and publish `source: "protocol_event"` (the adapter source is
`protocol`). The module publishes `turn_started` and `turn_ended` only; `idle` and
`host_exited` keep their schema for other publishers.
`codex` remains a valid v1 wire value, but Thalamus does not host Codex or publish its events.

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

`turn_started` and `turn_ended` also go out as live hints, after their stored event:

```
ck.{acct}.live.thalamus-harness.{turn_started|turn_ended}.v1
```

A hint is a plain NATS message that no stream keeps, for a listener that follows turns
only while it is subscribed. It carries the stored event's headers (`Nats-Msg-Id` with the
event key, `Ck-Content-Digest`, `session_ref`, `run_id`, and `agent` when known) and no body. Hints
are best-effort: one lost while the bus was unreachable is not sent again.

There is no separate error event. An error during a turn is part of that turn's `turn_ended`;
an error outside any turn (a failed attach, a crash) is part of `host_exited`.

## Payload

Each payload is one compact JSON object. Fields appear in the order listed here. `scope`
is required and may be `null`; optional fields without a value are left out.

All integers are non-negative and fit in 64 bits (0 to 18446744073709551615). JavaScript
numbers are exact only up to 2^53 - 1; a JavaScript consumer that needs `seq` exactly beyond
that should decode it as a big integer.

### Fields on every event

| Field | Type | Meaning |
|---|---|---|
| `session_ref` | string | The session's correlation key, 32 lowercase hex characters (see "Identity"). |
| `scope` | object or `null` | The scope the session runs under (see below), or `null`. The key is always present. |
| `harness` | enum | Which harness runs the session: `opencode`, `opencode2`, `pi`, `claude-code` or `codex`. |
| `seq` | integer | The session's event sequence number (see below). |
| `at_ms` | integer | When the event was observed, in Unix milliseconds. For a runner turn event this is the timestamp of the write recording the run's start or end, not the time the bus publishes it. |

**Scope.** A scope is the unit of authority a session runs under, owned by one CortexKit
module. `scope` is `{"owner", "ref", "epoch"}`:

- `owner` is the owning module, written `reserved:{module id}` (for example
  `reserved:prefrontal-core`; the module id matches `[a-z0-9][a-z0-9_-]{0,62}`);
- `ref` is the scope's name within that owner, matching `^[A-Za-z0-9_.:-]{1,128}$`;
- `epoch` is a counter the owner raises each time it re-creates a scope under the same name,
  so an old scope and a new one with the same name stay distinct.

`scope` is `null` when the session has no scope or its scope cannot be represented in v1,
for example when the scope's owner is not a module.

**Sequence.** `seq` comes from the position of the run's start or end in the runner's
durable event log for the session. It increases within one session, across all kinds, and
skips numbers: most log entries are not turn events. A redelivered event carries the same
`seq` as the first delivery, so a consumer can drop duplicates by `(session_ref, seq)`.
Events of different sessions are not ordered against each other. The log is durable, so
`seq` keeps increasing when the harness module restarts. This does not promise contiguous
delivery or numbering.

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
| `ended_at_ms` | integer | When the turn ended, in Unix milliseconds. The runner uses the same timestamp as `at_ms`, including when it reconciles an outcome later. The schema also accepts a separate end time from other publishers. |
| `error_class` | enum | Present only when `outcome` is `failed`, and then always present (see "Error class"). |
| `detail` | string, optional | May be present only when `outcome` is `failed` (see "Detail"). |
| `session` | string, optional | The bound session id used by `session.read`, not `session_ref`. |
| `start_message` | string, optional | The stored `mid` of the message that started the run. Omitted if the run started without a message or the id is unknown. |
| `first_reply` | string, optional | The first stored assistant reply `mid` eligible for `step.finished`'s `message_id`. Omitted if there is no known reply; an error placeholder or a live streaming id does not qualify. |

If Claude Code replaces a provisional stored reply id before the turn ends, `first_reply`
names the replacement message id (the `mid` served by `session.read`).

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

- `strong`: a definite report from the host or, for Thalamus turn events, the runner's
  own run record;
- `weak`: an indirect sign that can be early, late or wrong;
- `none`: the host gives no such signal; the event was inferred entirely by the harness
  module.

### Source

- `protocol_event`: a lifecycle event in the host's control protocol or, for Thalamus
  turn events, the runner's own run record;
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
Do not parse it: the module hashes the session reference and the runner's run id, not the
host's own turn id.

A subscriber can receive a `turn_started` with no matching `turn_ended`. For example, a
publisher using host signals omits an end it cannot reconcile (see "The outcome rule"). A
subscriber can treat such a turn as over at the session's next `turn_started`, `idle` or
`host_exited`, whichever comes first. Thalamus publishes turn ends from recorded run ends,
not directly from host signals.

## The outcome rule

A weak signal never decides a turn's outcome. The v1 event mapper accepts the reported
outcome for a `strong` signal. For `weak` or `none`, it requires the publisher to supply an
outcome reconciled from a definite source, such as the transcript, and otherwise omits the
event. Thalamus supplies the runner's recorded outcome as a `strong` fact.

## Identity

`session_ref` is the first 16 bytes of SHA-256, as 32 lowercase hex characters, computed by
`cortexkit_role_llm_runner::session_ref(&SessionIdentity { runner, harness, session })`
(llm-runner 0.7.0 and later) from three inputs:

- `runner`: always `thalamus-harness`, exactly as the daemon records it (never the
  `reserved:thalamus-harness` display form);
- `harness`: the harness wire name, `opencode`, `opencode2`, `pi`, `claude-code` or `codex`;
- `session`: the session id the runner is bound to, the one the session's caller named.
  It is the same reference every llm-runner op and step hint uses. For a head that is the
  host's own session id (OpenCode's `ses_…` id, Pi's session id). For a session the runner
  created from a send, the caller's own name for it: the runner gives such a session a
  host session of a different id, and tells no reader that id.

Until 16 November 2026, turn events were computed over the host's own session id instead.
For heads and Pi that is the same value. For sessions created from a send it differed, and
no reader could match it.

The project root is not an input, so every spelling of one folder names the same session.
Every module that computes it from the same three inputs gets the same value, without asking
the harness module. The `bind` entries in the example file show `harness` and `session` next to the resulting
`session_ref`; the runner input is always `thalamus-harness`. Their `project_root` is not an
input and is ignored.

`session_ref` is a correlation key, not proof of identity: anyone can compute it, and anyone
who can guess a session id can compute the value for that session.

## Privacy

Events never carry message text, tool names or arguments, credentials, error messages, or
paths. A `turn_ended` can carry the runner's bound session id and two stored message ids as
opaque references. These ids don't grant access to chat history; reading the messages still
requires the same authorization. The project root is not an input to either correlation
key. Neither event bodies nor their references carry the runner's private host session id
when it differs from the bound id.

## Decoding

Decoders refuse unknown fields, unknown enum values, a missing `scope` key, a failed turn
without `error_class`, an `error_class` or `detail` on a turn that did not fail, and a
correlation key, scope token, or `detail` outside its shape. The optional chat references
are strings as served by the runner, not hashes.

## Versioning

This is version 1, and the subjects end in `.v1`. Within version 1 the only allowed change is
a new optional field. Because decoders refuse unknown fields, the harness module starts
sending a new optional field only after consumers run a decoder that knows it. Anything else
(a new event, a new enum value, a renamed, removed or retyped field, a changed meaning) is a
new version with its own subjects ending in `.v2`, published alongside `.v1` while consumers
move.

## Step hints (`step.finished.v1`)

Alongside its two turn events, the module publishes a content-free hint for each finished
model step of an OpenCode 2, Pi, Claude Code or Antigravity session, as llm-runner's `step_events` group defines
it (llm-runner contract §14.3; the body is `cortexkit_role_llm_runner::step_events::StepFinished`).
All four harnesses declare `step_events: {granularity: "per_completed_step", history_key: "harness"}`
in `role.describe`.

```
ck.{acct}.live.thalamus-harness.step.finished.v1
```

- The hint is a plain NATS message that no stream keeps. Unlike the session events it carries
  its JSON body and no headers; `cortexkit_role_llm_runner::step_events::decode_step_finished`
  decodes it. It is a hint for a live view, never billing or authority: durable reads
  (`run.status` usage, `session.history`) stay the source of truth.
- A step's hint is built in the store write that first records the step's finished message
  under its run, and queued only after that write commits. Its body is stored before it is
  queued, as a turn event's is, so a hint the bus couldn't take goes out once the bus is back
  or after the next module start. A hint whose run ended in the same write goes out just
  before that run's `turn_ended`.
- Each step is announced once: the hint is staged the first time the runner counts the step
  toward the session's usage, which happens once per message id. When the runner starts a
  new history line for the session (after a compaction cut, say) and stores the messages it
  keeps again there, those messages are not announced again. A hint older than one already
  sent for the same history line is dropped.
- A step the host recorded as failed or stopped is announced too, with `terminal_status`
  `failed`, `cancelled` (a caller cancelled its run) or `interrupted`. A step the host never
  finished, such as a turn that ended before the host wrote a finished reply, has no hint.
- A stored stop after the provider began its reply contributes to `stopped_steps`, not
  `steps`, in run and session usage. Estimates are kept with the finalized step, but
  shipping builds omit both the estimated values and their `estimated` labels until
  Astrocyte and Striatum can read the new step body. Astrocyte also needs to read the
  matching payer-row override before it is written. Without a recorded start of the
  reply the hint can carry reported counters only, and the step is not counted in
  `stopped_steps`.

| Member | Value |
|---|---|
| `runner` | `thalamus-harness` |
| `session_ref`, `harness`, `session` | the session as the runner was bound to it: the llm-runner session reference over `thalamus-harness`, the harness (`opencode2`, `pi`, `claude-code` or `antigravity`) and the session id the caller named. This is the reference every llm-runner op uses, and the same one the session events' `session_ref` above carries. |
| `log_incarnation`, `seq` | the session's history line and the step's message's position in it |
| `run_id` | the run the step belongs to |
| `step_id`, `harness_step_ref` | OpenCode 2's `msg_…`, Pi's journal entry id, or Claude Code's step reference derived from its request id (falling back to the provider message id). For Antigravity, `step_id` is the message id of the agent's step (`step-<n>`, or `step-<8 hex digits of the conversation id>-<n>` in a chat that moved there without its closed messages), which can repeat across sessions, and `harness_step_ref` is the `attempt_id` of the request's billing row. |
| `attempt` | `1`: a retry the host made inside one step is not visible |
| `provider`, `model` | as the host recorded them on the message; on Antigravity, the model the run's requests went to |
| `input_tokens`, `cached_input_tokens`, `cache_write_tokens`, `output_tokens`, `reasoning_tokens` | the counts the host stored for the step: uncached input, cache reads, cache writes, output including reasoning, and reasoning. A reported zero stays when the host distinguishes it from absence. An all-zero placeholder is not a usage report. On Antigravity they are Google's counts as the gateway saw them, because the agent is told a capped prompt size. |
| `reasoning_included_in_output` | `true` when `reasoning_tokens` is present |
| `finish_reason` | the step's finish reason, normalized as `run.result`'s is |
| `cache` | OpenCode 2 and Pi: the step's cache lifetime and warming, from the billing report matched to the row before the hint was built (`ttl_ms` or `implicit`, and `warming` when the plugin sent them). Left out if the report or its usable `cache` facts are missing. Claude Code and Antigravity never supply this member. |
| `account_ref` | the llm-runner `step_events::account_ref` hash of the account and credential ids routing admitted for this run and route. No admission means no field; raw ids are never sent. |
| `view_version` | Every OpenCode 2, Pi and Antigravity step: the applied view the request rendered with (`last_prompt_view`), zero when no view applied. Requests that did not ask the module use the session's applied view. Claude Code omits this until its gateway records request facts. |
| `tools_digest`, `system_digest` | SHA-256 of the ordered plan tool definitions (`name`, `description`, `input_schema` as compact JSON), and of the plan system text's UTF-8 bytes. Cache markers and registration metadata are excluded; generation is not hashed. Compare only within one session. These identify the plan surface, not downstream provider serialization or additions. OpenCode 2 and Pi use the frozen surface when no matching request facts are recorded. Claude Code includes the digests only when its gateway recorded the surface of a matching request. |
| `signed_floor` | Every OpenCode 2 and Pi step carries the signed floor in force, once one exists, as its stable entry id. Claude Code omits this until its gateway records request facts. |
| `started_at_ms`, `finished_at_ms` | OpenCode 2: the message's `time.created` and `time.completed`. Pi: the reply's `timestamp`, stamped as its model call starts, and its journal entry's `timestamp`, written as the reply ends. Claude Code: the start and finish recorded for the step. Antigravity: when the gateway sent the request and saw the end of the answer. |
| `sent_to_last_content_ms`, `first_to_last_content_ms` | OpenCode 2 only: the time to the end of the model's own reply (`time.streamed`), from `time.created` and from `time.firstToken`. `finished_at_ms` is no substitute there, because OpenCode stamps it after the step's tools have run. A wait inside the request, for an account say, counts as part of the first. Each is left out when a stamp it needs is missing or out of order. |

Request-time view, digests and floor are kept in memory for the latest eight asked
requests per session, correlated by run, history line and the transcript position before
the request. A matching recorded request takes precedence over session state, so a late
reply keeps that request's facts. When no matching request was recorded, OpenCode 2 and
Pi steps use the session's frozen system text and tools, applied view, and signed floor
in force when the hint is built. This also covers a run made entirely of unasked
requests: those hosts ask the module before any of these facts changes. Every
Antigravity request goes through the gateway, which records its facts. Claude Code
never infers request facts from session state; only its gateway may record them. A
routing admission lost on restart leaves `account_ref` absent.
Synthetic exact bodies for each host are in
`crates/thalamus-harness-module/test-vectors/step-cause-v1/` with their checksums.

`route_decision_id` is the routing decision the step's run started under, when the run
records one. Other unknown members of the hint are left out, because the runner doesn't know
it: a provider request id, an attempt id, the kind of work the step did (`work_class`),
the cache-write split by lifetime, the request size, the context limit, and, except on
OpenCode 2, content timings.

## Module publication and retrieval

The module takes `cortexkit-bus-client =0.5.2`, `cortexkit-bus-naming =0.5.22` and
`cortexkit-bus-nats =0.5.9` from crates.io. Unscoped routing facts eligible for the bus
use the bus client's acknowledged `publish_event`, which sends the body inline with its
`Ck-Content-Digest`. Run-scoped routing observations are sent only by direct
`route.account_observe` with the run's persisted scope, never by the unscoped bus.
Session lifecycle notices use acknowledged JetStream publication with headers and no body. Their separate
live hints also carry only headers, and are not stored or retried. The lifecycle body
stays in SQLite for `events_get`. In contrast, a `step.finished.v1` hint's body is retained
in SQLite for retry and is sent as the payload of a plain NATS message, without headers.
Lifecycle subjects come from `AccountNames::event_subject`, using the publishing module's
id, `thalamus-harness`. Its manifest declares all four v1 session events, with the
`session_ref` and `agent` headers, and `run_id` on the two turn events.
The account is taken only from `ckbus.credential`, never from config, an environment variable
or a session. Consumer connections are bound to this module using fresh claims minted on
its registered daemon connection. No route supplies an explicit consumer identity; the
launch nonce remains only the fallback for launches without a registration channel.
The ckbus management operation `ckbus.nonce_sign` signs every connect/reconnect nonce using
ckbus's in-memory key; no seed enters the harness module process.
The worker checks expiry even while idle, renews with `ckbus.credential_renew` five minutes
before `exp`, and reconnects using the renewed JWT. A failed renewal refetches the credential.
The worker marks a lifecycle body published after the JetStream acknowledgement. It marks
a step-hint body published after the plain NATS publish and flush succeed, without a JetStream
acknowledgement.

The retained lifecycle body is exactly `SessionEvent::to_bytes()`, with no envelope or
extra fields. The lifecycle notice headers are:

- `Nats-Msg-Id`: `session_ref + ":" + event_name + ":" + decimal(seq)`, with no leading
  zeroes. These three closed-token components identify a publication deterministically.
  Retries preserve the original bytes and headers, including when the same key is submitted
  again with a later observation time.
- `Ck-Content-Digest`: bare lowercase SHA-256 hex of the body bytes. The header spelling and
  digest representation follow [the lifecycle events section of Basal's templates contract](https://github.com/cortexkit/basal/blob/master/docs/templates.md#lifecycle-events).
- `session_ref`: the correlation-only session hash.
- `run_id`, on `turn_started` and `turn_ended`: the run that the turn is. `run.result` asks
  how exactly this run ended, also when the next one has ended since. An event that waited
  in SQLite alone, because the memory queue was full or the module restarted, gets the run
  from the session's event log, or from its send records once the chat is erased. If
  neither names the run, as when no send started or joined it, the event goes out without
  `run_id`.
- `agent`: derived from the session's daemon-attested route scope, never from an event
  body or the caller's claimed agent. The stamp must match the recorded owner, scope
  reference and epoch, and authorize the Prefrontal owner. If it does not resolve an
  agent, the header is omitted and the event grants no same-agent visibility.

The runner builds turn notices from its run records. After the runner transaction
commits, the publisher writes each notice's exact body to SQLite before queueing it.
This may wait for the SQLite writer, but not for a credential RPC, NATS or a publish
acknowledgement. A separate worker publishes the notices.
The memory queue holds at most 256; stored notices beyond that limit wait in SQLite
and are read back in the order they were stored. After a restart the worker retries
retained bodies without a recorded acknowledgement in that order, using their original
keys. If they can't be read, `body_replay_failed` stays the last reason code, and newer
stored notices wait until a read succeeds. If the body write
fails, the notice can only be queued in memory; when that queue is already full,
adding it drops the oldest notice and increments `dropped_oldest`.

The `session_events` health component reports queue length, drop/publish counters and
the last reason code. Failure logs contain only reason codes, never bodies, credentials,
paths or upstream error strings. Bus failures do not refuse a turn.

### `events_get`

`events_get` is served only as a query management operation and accepts the
`method`/`params` form. It is not exposed as a tool-provider operation: Basal refuses a flow
operation whose name appears on both the management and tool surfaces as ambiguous. A
control loop without a session-event publisher refuses retrieval as `event_not_visible`.

Request: `{"method":"events_get","params":{"event_key":"<key>","event_name":"turn_started","version":1}}`.
`version` may be omitted. An unserved integer version receives `event_not_visible`.
Reply: `{"body":"<the event's exact encoded bytes>","digest":"<bare lowercase sha256>","event_key":"<key>","event_name":"turn_started","published_at":null}`.
The body is the bytes `SessionEvent::to_bytes()` produced when the notice was built: compact JSON with
fields in wire order, not JCS (RFC 8785) key order. A reader checks the digest over those
bytes as they are and never re-serializes the body first; a JCS re-encoding gives a different
digest.
`published_at` is Unix milliseconds when the local acknowledgement was recorded, or null
while that acknowledgement is pending. The returned digest is identical to the published
header. The retained original body is never re-serialized on retrieval.

A module may fetch an event by key when the shared bus naming table lists that module as
a reader of the stored event's subject. For example, `reserved:astrocyte` can fetch
`turn_started` and `turn_ended` without a session binding or scope stamp. The caller must
be a daemon-stamped `reserved:<module>` route principal. Neither the request arguments nor
the route's bind identity grant module-level access.

Session-scoped visibility is still **per agent, not per scope ref**. It requires a reserved
principal and a stamp owned by `reserved:prefrontal-core` or `reserved:prefrontal` with
`owner_authorized: true`. Both names are accepted during the module rename; stored identities
keep their original spelling. All identity comes from the daemon, never request arguments.
A non-flow caller may read when its agent equals the stored session agent or its selector
exactly matches the stored session scope. A flow additionally requires a nonempty `flow_id`
and a present matching agent; its own scope ref may differ from the session's. Global-audience
flows, sessions without an agent, non-core-owned stamps and other agents receive no flow
visibility. Authority is checked before checking the supplied event name.

Unknown keys and invisible callers receive exactly the same refusal:
`{"code":"event_not_visible","message":"event not visible"}`.
Only a visible caller naming a known key with the wrong event name receives
`event_name_mismatch`, message `event_name mismatch: expected <stored>, got <given>`.

Canonical bodies and their visibility metadata live in the leased SQLite database, in
tables part of the `thalamus` migration chain (see [data model](data-model.md)). The
publisher's periodic sweep removes acknowledged bodies older than seven days or outside
the newest 10,000 retained rows. The sweep leaves unacknowledged bodies for retry, so
the total can exceed 10,000. `events_get` applies the seven-day age limit on reads
without deleting rows.

### Contract tests

The harness crate's `session_events_v1` test pins the encoded bodies. The module's
fake-bus tests run the same vectors through the publisher and check the subjects,
headers and body bytes. Module tests also check that `events_get` returns those same
bytes and enforces visibility using the caller's scope stamp and principal.
[Turn event fetch samples](../crates/thalamus-harness-module/test-vectors/thalamus-turn-event-fetch-v1/)
capture replies from the module control loop with synthetic routes and events.
