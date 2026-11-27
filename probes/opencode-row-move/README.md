# OpenCode 2.2.3 row-move rehearsal

This probe asks whether a session too large for OpenCode's import route can be moved
by writing its rows straight into the SQLite store of a **running** OpenCode 2.2.3
server from a second process. The import route takes at most about 31,000 messages;
the sessions we need to move are larger.

Use synthetic data only. Use Python 3.9+ (measured with 3.13.5) and its standard
library. Run it in a Linux build-server job, never on a development machine. Every
file it writes (binaries, row databases, server stores, logs) goes under `--root`,
which must be outside the checkout: use the job's `$TMPDIR`.

Supply an independently obtained and verified OpenCode 2.2.3 Linux binary; the
in-tree Linux fetcher does not stage this historical release.

```sh
OC223_BIN=/absolute/path/to/opencode-2.2.3
job=$(mktemp -d "${TMPDIR:-/tmp}/rowmove.XXXXXX")
python3 -B probes/opencode-row-move/rehearse.py --part functional \
  --binary "$OC223_BIN" --root "$job/run" > "$job/functional.jsonl"
python3 -B probes/opencode-row-move/rehearse.py --part load \
  --binary "$OC223_BIN" --root "$job/run2" > "$job/load.jsonl"
```

Run it as a build-server job with 8 processors and 32 GiB of memory.
The load part generates a 1.27 GB source of
123,000 rows, and the writer holds those rows in memory. The functional part takes
about a minute and the load part about five.
`python3 -B probes/opencode-row-move/summarize.py <transcript> [kind ...]` prints a
transcript in short form.

## Files

- `standin.py`: a loopback stand-in for an OpenAI-compatible model. It answers
  `/v1/chat/completions` with a short streamed reply and keeps every request, so a
  test can see exactly which messages OpenCode sent. It recognises OpenCode's
  compaction prompt and answers it with a filled summary template, because OpenCode
  rejects a summary that does not have every section heading.
- `harness.py`: starts a private server. It runs `opencode serve` on loopback with
  a random password, a private HOME, XDG folders and TMPDIR, and a git work folder
  with one empty commit. The provider points at the stand-in. The file also has
  HTTP helpers for prompts, idle waits and cursor paging. Only the process it
  started is ever signalled, through its own Popen handle.
- `writer.py`: the second process. It opens the destination store with
  `PRAGMA foreign_keys = OFF`, set before the first `BEGIN` and read back. It
  refuses if the session id or any message id is already there. Then it writes:
  - the `session_message` rows, in `BEGIN IMMEDIATE` transactions of `batch` rows;
  - an optional hand-written `compaction` marker among them;
  - the `event_sequence` row;
  - any other rows keyed to the session;
  - the `session_v2` row last.
  Finally it runs `PRAGMA foreign_key_check` on the tables it may have written.
  It numbers `seq` itself, from 0. A marker placed `before-newest` takes the
  number after the second-newest message, and the newest message the number after
  that.
- `rehearse.py`: the driver. Rows are generated straight into a source database.
  They clone the user and assistant rows OpenCode stored for a two-message import,
  so they are in the store's own format. User and assistant messages alternate,
  each body is about 8 KB, and every assistant message carries one completed tool
  call. Each user text and tool result starts with `ROW <n>`, so the stand-in's
  digest shows which rows a request held, and in which order.
- `discover.py`: the first look at the server. It records the schema, the routes,
  and the rows a real turn, an image turn and a server-run compaction leave behind.
- `test_probe.py`: checks of the writer's numbering, ordering and refusal, and of
  the stand-in's digest. It needs no server:
  `python3 -B -m unittest discover -s probes/opencode-row-move -p test_probe.py -v`.

## What each part does

`--part functional` uses one source server and one running destination server.
Before anything is copied, the destination already holds another session with a
finished turn. Steps:

- `q1-q2`: copy `--big` messages (30,000 by default). Without a restart, check the
  listing, cursor paging of every id in order, and one message read by id against
  its source row. Then run a turn and check the stored rows, the sequence numbers,
  and the request the stand-in received.
- `marker`: a control session of 150 rows, compacted by `POST /api/session/<id>/compact`,
  against two sessions with a hand-written marker, one placed before the newest
  message and one after the last. Each then runs a turn. The step compares the
  requests, the compaction rows and the session columns.
- `attachments`: on the source server, a session with a 2x2 and a 400x400 PNG
  attachment and one instruction entry. It is copied twice: once with only its
  message, sequence and session rows, once with every row keyed to it. Each copy
  runs a turn.
- `location`: `session_v2.directory`, `path` and `project_id` naming different
  things on the destination.
- `omit`: the last source row left out. In contrast, `event_sequence.seq` set one
  below the highest written `seq`.
- `interrupted`: the writer is killed (SIGKILL, by its handle) after four of ten
  transactions. The step records what the destination shows, deletes the written
  rows by id, and copies again.
- `session-first`: the other order, once. The session row is written first with
  foreign keys on, and the writer pauses half way. While it pauses, the step lists,
  pages and prompts the half-filled session.

`--part load` runs each combination of `--counts` (30,000 and 123,000), `--batches`
(1,000 and 5,000) and `--pauses` (0 and 0.05 s) on a fresh destination. A second
session takes turns back to back for `--settle` seconds before the copy, during it,
and for `--settle` seconds after it. The 123,000-row copies carry the marker before
the newest message, then run one turn.

## Transcript kinds

Each line is one JSON object; `kind` says what it is.

- `w_pragmas`, `w_plan`, `w_txn`, `w_foreign_key_check`, `w_done`: the writer's own
  lines. In `w_txn`, `wait_s` is the wait for SQLite's write lock and `held_s` is
  the time from taking the lock to COMMIT returning. That includes any WAL
  checkpoint the commit triggered.
- `visible`: the result of the listing, paging and read-by-id checks.
- `turn_check`: one turn on a copied session. It holds the rows stored after the
  copied sequence, the sequence before and after, and the stand-in's digest of the
  request (role, `ROW` number and head of each message).
- `request_shape`: the request after the system prompt. For a checkpoint message
  OpenCode built from a compaction marker, it holds that message's text.
- `control_compaction`, `marker_differences`: the server's own marker against the
  hand-written one.
- `load_result`: one load combination. It holds the copy time, transaction lock
  times and the other session's turn times before, during and after the copy.
  `log_trouble` lists the server log lines that matched
  `level=ERROR|WARN|FATAL`, `SQLITE_BUSY`, `database is locked` or a constraint
  failure. `load_turns_raw` is every turn.
- `interrupted_observed`, `interrupted_undone`, `session_first_half`,
  `session_first_result`, `location_result`, `omit_result`, `attachment_*`: the
  steps above.
- `step_failed`: a step raised an error. The others still run.

## Limits

- The copied sessions are synthetic and import-shaped. No converted OpenCode 1
  session was used.
- No turn here produced `session_part`, `blob` or `blob_ref` rows. Images were
  stored inline in the message rows.
- The load session's turns are short loopback turns.
- The destination stores are fresh, apart from the sessions the probe creates.
- This is not a migration tool.
