# OpenCode 1 agent-data measurement probe

This is a disposable experiment, **not** an importer or an adapter. It does not change a crate. Supply the binary from the requested source build explicitly; it never searches `PATH` for OpenCode. Python 3.9+ and Git are the only probe dependencies. Use a binary for the machine on which the live probe runs.

## Run

From this repository's root:

```sh
python3 probes/opencode-agent-data/schema_diff.py \
  --source /Users/sampleuser/Work/orw/.orw/repo/opencode-build \
  --output .cortexkit/internal-docs/investigations/opencode-agent-data-schema-comparison.json

python3 probes/opencode-agent-data/probe.py run \
  --binary /Users/sampleuser/Work/orw/.orw/repo/opencode-build/packages/opencode/dist/opencode-darwin-arm64/bin/opencode \
  --parts 50000 \
  --output .cortexkit/internal-docs/investigations/opencode-agent-data-evidence.json

python3 probes/opencode-agent-data/probe.py audit
```

The schema command reads Git objects and refuses tracked source edits. Its JSON compares normalized DDL entities against `v1.18.35`; an adjacent `.diff` preserves the textual diff including migration and database code. The live command records the supplied binary's SHA-256 and version, actual SQLite schema/indexes/migration journal, HTTP responses, provider input, lock timings, crash/restart observations, and size timings. The JSON output is written even on failure. Preserve it outside `scratch/` if it is delivery evidence.

Expect roughly two minutes and around 1 GB of scratch space at 50,000 parts. A killed run's directory is kept for inspection; rerunning uses a fresh directory. A normal restart of the crashed turn can wait about 60 seconds for OpenCode's filesystem-lock heartbeat to become stale. This is intentional, not a hung real model call. No real model provider is involved.

## Isolation and lifecycle

- All runtime files are under `probes/opencode-agent-data/scratch/run-*`, ignored by Git. Each run has its own copied binary, `HOME`, `XDG_CONFIG_HOME`, `XDG_DATA_HOME`, `XDG_STATE_HOME`, `XDG_CACHE_HOME`, `TMPDIR`, config, database, and nested empty Git repository. The nested repository prevents upward project discovery into the enclosing checkout.
- The environment is an allowlist, not a copy of provider credentials or the operator's OpenCode flags. Only the loopback `probe/probe` provider is enabled. Plugins, model-directory fetches, auto-update and sharing are disabled. There is no access to installed OpenCode state or configuration.
- Both the model listener and OpenCode bind ephemeral loopback ports. All port choices and requests refuse 9999; the probe does not even inspect that listener.
- The shared `probes/opencode/process_guard.py` used by `probes/opencode2` starts a new process group, records PID/start-time/runtime in a private ledger, checks identity before signaling, handles exit/signals, and reaps matching stale groups on the next run. `finally` stops the whole group, including on assertion/HTTP failure. The crash experiment deliberately sends SIGKILL to **that** group only. As with any process guard, SIGKILL of the probe itself cannot execute a finalizer; the next run reaps its recorded group.
- `audit` lists processes by command line pointing into this probe's scratch directory, never by process name. On macOS it uses libproc and the guard's identity reader because some worker sandboxes deny executing `ps`; elsewhere it uses `ps -axo pid=,pgid=,command=`. It fails if matches remain. The run also records this list and an empty process ledger on success. Runtime directories are deliberately not removed automatically.
- The internal `replace` command is used by a separate Python process. It refuses database paths outside this probe's own scratch runtime, including escaping symlinks. It is **not** a command for real databases, and deliberately does not implement production busy/divergence/version checks.

## Measurements and limits

`run` exercises a completed two-message/four-part session, warms the read APIs, replaces its rows in `BEGIN IMMEDIATE` from a separate process, compares the next provider conversation with independent literal expectations, observes SSE, archives/prompts/unarchives, contends SQLite writers, holds a turn, kills/restarts the server, then builds a separate 50,000-part session. The synthetic mixture has text, reasoning and completed-tool payloads of 256–12,288 bytes and eight 1,250,000-byte payloads. IDs are deterministic synthetic DB keys, not a proposed OpenCode ID generator; the synthetic transcript is never prompted.

`rows.py` exports compact sorted-key UTF-8 JSONL `{table,key,hash,row}`. JSON-column values remain their original **stored strings**. SHA-256 covers that canonical full-row encoding; composite todo keys are `[session_id,position]`. A recursive descendant closure is read in one explicit read-only SQLite snapshot. An incremental cut rescans/hashes every row, emits changed rows, and emits tombstones for missing keys. The hash map here is in memory; durable cut-index storage is adapter work, not measured here. Root/descendant sessions are grouped by table and session ID; messages/parts within each session use `(time_created,id)`.

A door call contains at most 1 MiB of raw stream bytes. A JSONL row may cross call boundaries, including a UTF-8 sequence; reconstruct bytes through the cut's complete `endOffset` before parsing rows. Counts are `ceil(row_log_bytes / 1,048,576)`, not one call per row. These are calls needed for the bytes, **not a measured Engram network benchmark**, compression result, or end-to-end migration latency. Existing module door retries additionally read/verify the previously appended prefix. Client UI behavior, all tool/compaction shapes, cross-machine paths and production load are not simulated.

## Fast checks

```sh
python3 --version
python3 -m unittest discover -s probes/opencode-agent-data -p test_probe.py -v
python3 -m py_compile probes/opencode-agent-data/host.py \
  probes/opencode-agent-data/probe.py probes/opencode-agent-data/rows.py \
  probes/opencode-agent-data/schema_diff.py probes/opencode-agent-data/test_probe.py
```

Ten tests cover descendants, read-only connections, unchanged/incremental/tombstone exports, composite keys, >1 MiB rows reassembled across byte chunks, path/symlink rejection, and pre-spawn port refusal. They need neither OpenCode nor a model server. The live experiment's assertions check the replaced conversation and six final observations; its other results intentionally remain measurements rather than assumptions about the build's behavior.
