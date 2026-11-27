# OpenCode 2.2.3: converting an OpenCode 1 database, by size

OpenCode 2.2.3 converts OpenCode 1 sessions itself. When it opens a database that still
has OpenCode 1's `session`, `message` and `part` tables and whose `kv` table has no
`migration.v1-v2` entry reading `{"phase":"completed"}`, it first empties the `event`
table, then converts every OpenCode 1 session into `session_v2`, `session_message` and
`event_sequence` rows in the same file, one session per transaction, oldest session id
first. The code is `packages/core/src/database/v1-migration.bun.ts` at tag `v2.2.3`
of https://github.com/anomalyco/opencode.

This probe measures that conversion on synthetic data: how long it takes, how much
memory the server uses, whether it finishes, and whether every converted row is what
the source says it should be. It reads no real store and makes no model request.

## Running it

Python 3.9+ standard library and the pinned Linux OpenCode binary. Run it on a Linux
build server, never on a development machine: the larger runs write several GB and
the server uses several GB of memory. `--root` must be a new folder outside the
checkout.

Supply an independently obtained and verified OpenCode 2.2.3 Linux binary; the
in-tree Linux fetcher does not stage this historical release.

```sh
OC223_BIN=/absolute/path/to/opencode-2.2.3
job=$(mktemp -d "${TMPDIR:-/tmp}/oc1conv.XXXXXX")
python3 -B probes/opencode-v1-conversion/conversion.py run \
  --binary "$OC223_BIN" --root "$job/run" --messages 30000 123000 --variants full
```

Options of `run`:

- `--messages N ...`: the size of the session to convert; each size gets its own
  database, generated, prepared, converted and verified in turn.
- `--small-sessions K --small-size M`: also put K other sessions of M messages each
  (about 1.7 KB per message) in the database.
- `--events E`: also put E rows in OpenCode 1's `event` table, spread over the sessions.
- `--variants`: which working copies to convert, each from the same generated database:
  - `full`: everything as generated;
  - `empty-events`: `event` emptied first;
  - `pruned`: every other session deleted first from `part`, `message`, `todo`,
    `session_share` and `session`; `event` left as it is;
  - `pruned-empty-events`: both, and the other sessions' `event_sequence` rows too.
- `--deadline S`: how long to wait for the conversion (default 3600 s).
- `--bisect R`: when a size fails, bisect between the last size that completed and the
  failed one down to R messages.
- `--keep`: keep the databases (they are deleted after each step by default).

`conversion.py verify --database <file> --session <id>` checks an already converted
database.

Offline checks of the generator and of the conversion model (no binary):

```sh
TMPDIR="$job" python3 -B -m unittest discover -s probes/opencode-v1-conversion -p test_conversion.py -v
```

Use a Linux build server with 8 CPUs and 32 GB of memory.
123,000 messages alone take about 3 minutes in all;
123,000 beside 20,000 other sessions and 5 million event rows take about 4 minutes to
generate and up to 10 minutes per conversion.

## What it does

1. **Generate** an OpenCode 1 database. Its schema (`schema.sql`) is a real OpenCode 1
   store's, copied from a schema-only dump; its `migration` table lists the 47 schema
   migrations that store had applied, so OpenCode 2.2.3 applies its 11 later ones on
   start-up exactly as it would on the real store. The session's messages follow the
   member mix of a real store's newest messages: about one user message in eleven;
   assistant messages with a step start, usually one tool call (input, output and
   metadata), often reasoning with a signature, sometimes text, and a step finish;
   about 6.6 KB of JSON per message. Ids use OpenCode's format and ascend with time.
   The session also holds a finished compaction pair, an unfinished one (summary with
   no completion time), user messages with an extra synthetic text part, user
   messages of synthetic text only, an inline image and a file attached by path.
2. **Prepare** an isolated working copy: make a SQLite backup, then empty
   `credential`, `account`, `account_state` and `control_account`, delete the
   `migration.v1-v2` entry, run an integrity check and apply the variant's deletions.
   Each step is timed.
3. **Convert**: start `opencode serve --hostname 127.0.0.1 --port 0 --print-logs` with
   `OPENCODE_DB` set to the working copy, a private home, config, data and temp
   folder, a config with no providers and no plugins, project config, external skills,
   model fetching and updates disabled, and a random password. Not `--service`: the
   service mode's watchdog would stop a server that is busy converting. Then poll
   `GET /api/experimental/migration/v1` (OpenCode's own conversion status) every
   0.5 s until it reads `{"status":"completed"}` or `"error"`, and separately poll
   `GET /api/session/<id>` once a second: the probe treats the first HTTP 200 from
   this route as the point when the converted session is ready to read.
   Stop the server with SIGTERM to its recorded pid (SIGKILL after 60 s), and read
   the `kv` entry from the stopped database.
4. **Verify** the converted session against its source rows, which stay in the same
   file: count, ids, order, and every converted row against a model of the
   conversion written from the 2.2.3 source (`expected_rows` in `conversion.py`).

## Output

One JSON object per line on stdout; keep the job's output as the record.

- `machine`: CPUs, memory, free space in `$TMPDIR`, SQLite version.
- `generated`: the session id, rows per table, bytes of message and part JSON (and
  per message), file size, seconds.
- `prepared`: rows deleted per table, seconds per step, rows left.
- `server_start`: the exact command and the server's pid.
- `converted`:
  - `port_printed_at`: seconds from start until the server printed its port. OpenCode
    starts the conversion before it opens the port, and the first session's read and
    transform run without yielding, so with one large session this is most of the
    conversion time.
  - `first_answer`: the first `GET /api/info` answer.
  - `session_answered`: when `GET /api/session/<id>` first answered 200 and how long
    that request waited (requests that touch the database wait while a session's
    conversion transaction is open: the server has one SQLite connection behind a
    lock).
  - `finished`: when OpenCode's status read `completed` (or `error`); `marker` is the
    `kv` entry read after the server stopped.
  - `timeline`: every change of the status answer, with the time and how long that
    request waited.
  - `server_vmhwm_bytes`: the server process's peak resident memory (`VmHWM`, sampled
    every 20 ms); `process_tree_rss_peak_bytes`: the peak of the summed resident memory
    (RSS) of it and its child processes,
    sampled every second; `wal_peak_bytes`: the largest write-ahead log seen.
  - `size_before`, `size_after`: database, WAL and shared-memory file sizes.
  - `notable_log_lines`: every server log line naming an error, warning, panic or
    similar; `skipped_row_warnings`: OpenCode's "Skipped V1 migration row" lines;
    `log_excerpt`: the log without per-request lines. The full log is
    `server.log.gz` in the variant's folder under `--root`.
  - `failure`: why the probe gave up, when it did.
- `verified`:
  - `source_messages`, `source_parts`, `converted_rows`, `expected_rows`,
    `converted_types`;
  - `seq_contiguous`: the rows' `seq` are 0..n-1;
  - `source_ids_kept`, `dropped_source_ids`: source messages with and without a row;
  - `kept_rows_in_source_order`: the kept rows, by `seq`, are in source order
    (time created, then id);
  - `added_rows`, `last_row`, `last_row_is_notice`: rows whose id is no source id, and
    whether the last row is the system message the conversion appends, starting
    "The available tools have changed.", to tell the model which built-in tools were
    renamed (`legacyToolNotice` in the OpenCode source);
  - `model_mismatches`: converted rows (all of them, not a sample) that differ from
    the model, with the differing members of the first five;
  - `sample_*`: 200 source messages compared member by member: the member paths of
    their source message and parts, the member paths of their converted rows, and how
    many converted rows equal the model;
  - `session_tables`: every table with rows for the session (by `id`, `session_id` or
    `aggregate_id`); `all_table_rows`: row counts of every table;
  - `session_v2`, `session_totals_match` (cost and token totals), `event_sequence`.
- `trial`, `bisect`, `boundary`: which sizes completed.

These are single runs on one build-server machine, not a distribution.
