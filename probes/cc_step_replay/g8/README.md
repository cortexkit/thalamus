# G8 admission-tag recordings

Magic Context (MC) is the context-management module the Claude Code gateway calls on every
turn: it compacts history and assigns the `§N§` admission tags the model uses with
`ctx_reduce`. These tools record the exact calls the gateway made to MC and what the gateway
then committed and sent, so MC's acceptance test G8 can replay them call by call and check
that MC answers and numbers tags the same way. No MC executable, MC database, real account data, or generated
hook recording is supplied here.

- `synthetic/`: eight harmless Claude Code request capture pairs, checked in.
- `synthetic-hooks.json`: generated **synthetic** hook exchanges (generated and
  committed by the operator, not by this tooling change).
- `live-hooks.json`: generated **live** Claude Code hook exchanges (likewise
  generated and reviewed by the operator). A live recording is not synthetic
  evidence even though its project files and prompts are harmless.
- `../g8.py`: fixture builder and invariant checker.
- `../g8_record.py`: private synthetic recording driver.
- `../../claude-code/live_step_check.py --g8-output ...`: private live driver.

## Prerequisites and single-command recording

Supply **existing, compatible binaries for this machine**. The gateway must be a
**debug** build of `thalamus-module` built with `--features replay-harness`; a
release build rejects the replay bypass. Neither driver compiles anything. Both
copy the supplied executables, advertised bundle, and MC database into a fresh
private directory; neither writes to the original MC DB. `--bundle` is the exact
advertised Claude Code bundle, not a fabricated substitute. Each binary path is
an explicit argument, including the replay control helper. MC 47ce828b is the
operator's intended provider build for these recordings.

Set these environment variables to your staged inputs (absolute paths):

```sh
export DAEMON=/absolute/path/to/ckdev-subc
export GATEWAY=/absolute/path/to/debug/ck-thalamus
export CONTROL=/absolute/path/to/cc-step-replay-control
export MC=/absolute/path/to/ckdev-mc
export MC_STORE=/absolute/path/to/mc-fixture.db
export BUNDLE=/absolute/path/to/claude-code-bundle.json
export CLAUDE=/opt/homebrew/bin/claude
```

From the repository root, regenerate the synthetic recording with **one command**:

```sh
python3 probes/cc_step_replay/g8_record.py --daemon "$DAEMON" --gateway "$GATEWAY" --control "$CONTROL" --mc "$MC" --mc-store "$MC_STORE" --bundle "$BUNDLE" --output probes/cc_step_replay/g8/synthetic-hooks.json
```

The synthetic driver has no real-provider route or real credential. It uses a
private daemon and a loopback fake upstream. It verifies the retained-prefix
fork and a `compaction.step` call preceding the exact retry. A compaction **step**
does not necessarily return a replacement view: that remains MC's decision.
Request 7 asks the fake upstream to return 503; request 8 repeats it and receives
a clean completion. Recording fails if any planned send does not occur, a
required shape/fork/step is missing, no tag allocation is observed, or an
invariant fails.

With an installed, signed-in Claude Code, regenerate the live recording with
**one command** (this spends real Anthropic quota):

```sh
python3 probes/claude-code/live_step_check.py --daemon "$DAEMON" --gateway "$GATEWAY" --control "$CONTROL" --mc "$MC" --mc-store "$MC_STORE" --bundle "$BUNDLE" --claude "$CLAUDE" --model claude-sonnet-5-5 --g8-output probes/cc_step_replay/g8/live-hooks.json --output /tmp/g8-live-report.json
```

Do not run this command without a real Claude account. It preserves the existing
login/config directory but strips alternate provider routes and credential
helpers. It creates a fresh project containing only its own fixture files,
permits Read/Write and `ls`/`wc` commands, and runs the ten prompts in
`probes/claude-code/g8_conversation.json`. A private, controlled
`UserPromptSubmit` hook adds context on the `[G8_REMINDER]` turn; Claude Code
renders that as an attached `<system-reminder>` text block. The `ultrathink` turn
requests adaptive thinking. **Actual captured request shapes**, not merely the
prompt strings, must show two top-level user text blocks including a reminder,
adaptive thinking, signed thinking, tool calls, and tool results. Otherwise no
fixture is written. G8 mode does not perform the older check's 330-second cache
expiry wait. Without `--g8-output`, the original three-turn expiry check remains
unchanged.

The live driver creates its private root with `mkdtemp(prefix='g8-live-', dir='/tmp')`,
readable only by the current user because it holds the conversation while it runs,
then resolves it before starting Claude Code in its real `project` subdirectory.
On macOS that can be `/private/tmp/g8-live-<random>/project`. It never uses the
personal `$TMPDIR` path or substitutes a nonexistent project folder.

Claude Code's `ANTHROPIC_BASE_URL` points to an inbound loopback relay that removes
personal information from the first request and every later request **before
the gateway**:

- It discovers the account email from `The user's email address is <addr>.` in
  Claude Code's `# userEmail` reminder, not from login/config files, and replaces
  every occurrence of that address in that request and later requests with
  `user@example.com`.
- It also replaces other email addresses, except those ending in `@anthropic.com`
  (case-insensitive), the whole-word account name from `pwd.getpwuid(os.getuid()).pw_name`
  with `user`, and the home directory with `/home/user`.
- It substitutes exact raw body byte spans, without JSON reserialization, and
  updates `Content-Length`. Other request bytes/headers and response content are
  preserved; responses can stream through the privacy relay. Unsupported request
  compression or transfer encoding is refused, not forwarded unsanitized.

The gateway, MC and Anthropic therefore see scrubbed history from the start.
Anthropic returns thinking blocks with a `signature` that authenticates their
content when Claude Code resends them as history. The relay does not edit these
blocks after they have been signed. Captured signed thinking and successful
upstream acceptance remain required for live recording.

After the privacy relay, a separate loopback observation relay passes request
and response body bytes intact, but buffers each response until it has read the
gateway's terminal completion. Buffering the response until that completion row
has been read prevents Claude Code's next tool request, which the gateway admits as
soon as the response ends, from pruning the row before it can be checked. This is
functional recording, **not latency measurement**. The synthetic driver reads
the same evidence after each synchronous request. Neither adds gateway lane
recording or changes gateway allocation/service behavior.

Both drivers remove their private daemon, copied stores, tee, captures,
observations, and temporary project afterwards, including on failure. The live
driver also removes only this run's Claude transcript directory. The requested
fixture and the live summary report are the exported artifacts; review the
fixture before committing it. A failed check never replaces an existing fixture.
Neither end-to-end recording was run as part of this tooling change: the operator
will run both commands with the pinned binaries and real account.

## Capture corpus

The capture format is the existing replay harness format: `NN-req-body` is a
native JSON request and `NN-req-meta.json` has `method`, `path`,
`received_at_ms`, `exchange_id`, and `headers`, including
`x-claude-code-session-id`. The content/tool/result/thinking shapes follow the
existing Claude Code hook vectors and real-shaped gateway fixtures, but all text,
paths, tool IDs, and signatures here were invented for this corpus.

1. User prompt plus a separate top-level `<system-reminder>` text block.
2. Signed thinking, text, a Read call, and a two-text-block tool result.
3–4. Harmless conversation extensions.
5. A fork retaining the first three messages and replacing the later suffix.
6. An exact retry of request 5, after its compaction step.
7. Another append, with `replay_upstream_status: 503` in its **capture metadata**.
8. An exact retry of request 7 with successful upstream completion.

The optional metadata status is consumed only by `g8_record.py`, which configures
`FakeUpstream.response_statuses` for the selected zero-based upstream request.
It is not sent as a provider request field. The fake upstream's default remains
200, and subsequent requests are unaffected.

## Tee format and feature fence

Only `replay-harness` compiles `step_contract/hook_tee.rs`. The private step lane
reads `THALAMUS_HOOK_TEE` once at startup. If absent, there is no recorder. If set,
it opens the path append-only, creating it with mode 0600. Use a fresh private
path for each run, owned by one gateway process. A reopened recording continues
after the greatest existing sequence. Malformed prior JSONL is refused. Recording
errors are diagnostic only: they cannot change a request, answer, or decision.

After every call the gateway makes to Magic Context returns, the tee appends one JSON line:

```json
{"sequence":1,"method":"transform.hook","params":{"session":"provider-session","harness":"claude-code","lineage_id":"real-lineage"},"answer_bytes":[123,125],"provider_session":"provider-session","lineage_id":"real-lineage","request_id":"gateway-hook-fence-id","error_code":null,"recorded_at_unix_ms":1000}
```

`params` is a **JSON value parsed from the very envelope bytes sent**, not a
reconstruction from the hook object; JSON envelope whitespace is not retained.
The flat `session.status` envelope has no `params` member: its non-method fields
(`v` and `session_id`) are recorded as `params`, without changing the wire request.
`raw_message`, itself a string, retains its exact native message spelling.
`answer_bytes` is a JSON **array of byte integers**, not base64 and not reencoded
JSON. Whitespace, escapes, and even invalid UTF-8 in an answer are preserved by
the tee. No-answer transport/module failures use null and record the available
error code; the StepTransport API does not expose an ERROR frame's raw encoding.
The request ID is the gateway's persisted hook fence ID (several subjects of one
message share it), or null for non-hook calls. Sequence order is serialized across the process; wall-clock
timestamps are diagnostic, not used for ordering/correlation.
`role.describe`, `transform.declare`, `compaction.setup`, every `compaction.step`
page, `transform.hook`, `compaction.view.read`, `session.status`, and any other RPC
through the step client share this numbering. Byte-identical retries each get a
row; nothing is deduplicated. Declare and setup already use the common RPC
boundary; the replay status helper tees its separate flat-envelope transport call.

A normal build ignores `THALAMUS_HOOK_TEE`, tested by
`step_contract::tests::hook_tee_env_has_no_effect_without_replay_feature`.
The catalogue (now `mutations.d/`) regression control `cc-replay-hook-tee-is-not-production`
deliberately compiles a recorder stub into the normal RPC boundary; it must make
exactly that no-feature test fail, proving the feature fence is actually tested.

## Fixture format and normalizations

```json
{"calls":[{"sequence":1,"method":"compaction.step","params":{"session":"cc","lineage_id":"L"},"expected_answer_bytes":[123,125]},{"sequence":2,"method":"transform.hook","params":{"session":"cc","harness":"claude-code","lineage_id":"L"},"expected_answer_bytes":[123,125]}],"hooks":[{"sequence":2,"params":{"session":"cc","harness":"claude-code","lineage_id":"L"},"expected":{"answer_bytes":[123,125],"applied":[],"served":"{\"role\":\"user\",\"content\":\"example\"}"}}]}
```

`calls` contains **every recorded MC call**, in tee order, including startup,
setup, step pages, status reads, errors, and identical retries. A successful call
has exact `expected_answer_bytes`; a failed call has `expected_error` instead.
MC can replay the gateway's actual calls without reconstructing missing ones.
Served-watermark and `unserved_subjects` reports remain verbatim in step and hook
params. No report is inferred from store state or added to a call.

The compatible `hooks` list still contains **one entry per hook call actually
made**, with the same `params` and `expected` contract, plus its tee `sequence`.
Subjects not offered to MC have no hook entry; there is no invented omission
reason. Each hook must cross-reference a call at the same sequence, with method
`transform.hook` and identical normalized params.

The only parameter normalizations are protocol session IDs → `"cc"`, harness →
`"claude-code"`, and lineage IDs → `"L"`, `"L2"`, etc., in first-seen order across
all calls in the recording (a call's own lineage is visited before its ancestry fields).
Normalization reaches `descends_from.lineage_id` and other
structured protocol identity fields on setup, steps and hooks, as well as the
flat status request's `session_id`. Opaque user payloads (`message`,
`raw_message`, `blocks`, preset `params`), subject MIDs/parts/ordinals, request
IDs, signatures, operations, and answer bytes are otherwise unchanged. The second
lineage need not be the child: first-seen order, not ancestry, defines the mapping.

There is **no post-capture scrub**. Payloads, served strings and MC answer byte
arrays keep their exact recorded bytes, including JSON whitespace and escapes.
Both live and synthetic writers finally refuse output containing
`/Users/`, `/var/folders`, the original whole-word user name, or any non-Anthropic
email other than the public `user@example.com` replacement. The public `user`
replacement is also allowed when it is the account name. A failure names the
privacy category and leaves an existing fixture untouched. A privacy failure
means the inbound relay missed something; fix capture, not this fail-closed guard.

Before replacing output, the writer also checks recorded MC answers for payload
metadata: `byte_length` is the exact UTF-8 byte count and `sha256` is the digest of
those same bytes, not of parsed/reserialized JSON. This covers inline
`raw_view.payload.bytes`, direct view-read `bytes`, and matching view references.
With an empty `retained_tail`, `cut_replacement_ref` describes the same complete
raw payload; with a retained tail, a recorded head view supplies its own bytes.
Metadata-only objects without a recorded payload cannot be checked against bytes.
A mismatch names the sequence and full field path and leaves existing output
untouched. The older checked-in live fixture was scrubbed after capture and must
be re-recorded with the exact command above; do not repair its digests by hand.

`expected` holds exact `answer_bytes`, plus exactly one committed result:

- `"applied": [...]`: this subject's decoded frozen operations, including an empty
  list for pass/no-op;
- `"unavailable": "reason"`: the frozen message's unavailable/applicator-refusal
  reason (one subject's refusal rolls back the whole message);
- `"hook_error": "code"`: a hook failure code supplied by the tee, including a
  failure that stopped without freezing an answer.

`served` is the frozen record's UTF-8 served-message bytes. If that field is null,
it is the message string obtained from the **forwarded** request through the
existing control helper's `strip` command, which performs the gateway's own
transport-only cache_control removal. It is never `json.dumps` of decoded
messages, never synthesized by replaying operations, and never assumed equal to
the inbound request. Missing or ambiguous evidence fails and names the hook or
capture; it is not silently omitted. A subject's `served` covers its whole native
message, including other subjects and untouched signed blocks.

## Checks before writing

All allocations are scoped by the **provider session**, not native Claude Code
session or lineage. Subjects are identified by MID, hook kind, and optional tool
result part. When a fork retains original prefix messages, their MIDs, hook
kinds and result parts remain the same rather than becoming new subjects.

- **(a)** Every newly offered number exceeds all numbers previously served in
  clean completions of that provider session.
- **(b)** Distinct subjects cannot share a number in that session.
- **(c)** An exact unserved retry keeps its number and operations; repeated
  forwarded splices for the same tagged subject keep their byte spelling.
- **(d)** Once a hook reports an `unserved_subjects` identity, its allocated
  numbers never appear tagged in a later forwarded body of that session.
- **(e)** A refused/crashed send retains its frozen allocation, and a subsequent
  clean completion advances the saved highest-served source ordinal to cover all
  carried subjects (the service watermark).

The checker consumes a read-only SQLite snapshot, the tee's MC request/answer
rows, and per-send private observations of forwarded messages and completion/service
rows. Saved
splices alone are not proof of successful service. No next request is admitted
until its predecessor's observation is captured; completion pruning therefore
does not erase evidence. Missing ordering, correlation, allocation, or byte
evidence prevents output. Output is written atomically with mode 0600 only after
all checks succeed, including hook/call cross-references and the final privacy check.

The standalone builder accepts already retained private evidence:

```sh
python3 probes/cc_step_replay/g8.py --tee /private/hooks.jsonl --store /private/data/cortexkit/thalamus/store.db --observations /private/g8-observations.jsonl --output /private/checked-hooks.json
```

Unit tests use synthetic tee/store/forwarding inputs: a passing case, negative
cases for each invariant, actual SQLite read-only checks, collector behavior
across completion pruning, refusal response selection, exact forwarded bytes when
the frozen record has no served payload, and live request-shape guards. Run them with:

```sh
python3 -m unittest discover -s probes/cc_step_replay -p 'test_*.py'
python3 -m unittest discover -s probes/claude-code -p 'test_*.py'
```

## forced retries

The synthetic recorder deliberately loses two received hook answers with the
`replay-harness`-only `THALAMUS_REPLAY_HOOK_FAULT=1,3` switch. These are one-based
**hook attempt** ordinals, not overall RPC/tee sequence numbers; comma-separated
ordinals select multiple faults, and reopening the tee continues counting them.
The provider is called normally and the tee records each attempt. At the selected
boundary, the gateway discards the received answer and returns before freezing the
message. This is a **crash stand-in**, not a new retry policy: ordinary nonterminal
failures under MC's declared `on_unavailable: pass` subscriptions freeze
Unavailable and cannot exercise exact retry reuse. All three recorded MC hooks
(`pre_user`, `post_assistant`, `post_tool`) declare `pass`. A genuine process loss
between send and freeze, a terminal refusal, or a failure under a `refuse`
subscription leaves an unanswered fence that can resume.

The first selected attempt is followed immediately by the identical request. For
the second, a **truncated request is inserted to force a step between the loss and
the resend**. It contains only the already-served prefix, so it excludes the lost
tail subject, stays on the same lineage, and runs `compaction.step` without a new
setup. The full request is then resent. Hooks precede steps within an ordinary
turn; this scenario does not change that ordering. The driver and Rust lane tests
require identical hook params, including `served_through_ordinal` and
`unserved_subjects`, and require the resend's answer to be the answer committed.
The driver also requires byte-identical provider answer bytes on both attempts.

Both resends use the gateway's real saved-fence resume path: no synthetic hook RPC
or retry implementation is introduced. The eight native captures stay intact;
the first capture's metadata selects the harmless pre_user-only prelude and its
extra user message. `{{G8_PROJECT}}` is still replaced only with the private
working directory. Each lost attempt appears in `calls` as `expected_error:
replay_hook_crash`; its successful resend has answer bytes. Only the successful
row supplies the subject's `hooks` entry, using that row's sequence. The private
tee retains the discarded answer bytes so invariant (c) can check the allocation
and splice against the resend even though the lost attempt never dispatched
upstream. Production builds omit both the tee and the fault switch entirely.
