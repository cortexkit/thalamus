# OpenCode 2.2.3 import-size probe

Synthetic conversations only; no model requests, prompts or tool execution. Use
Python 3.9+ (measured with 3.13.5), its standard library, and the pinned Linux host.
Run on a Linux build-server job, not on the development machine. The driver reads
the checkout but writes binaries, payloads, databases and logs only below `--root`,
which must be outside the checkout. Always put it under the job's `$TMPDIR`.

```sh
job=$(mktemp -d "${TMPDIR:-/tmp}/opencode-import.XXXXXX")
bash probes/opencode-linux/fetch.sh "$job/oc2"
python3 -B probes/opencode-import-size/probe.py \
  --binary "$job/oc2/opencode" --root "$job/run" --mode scale
```

Use `runon: "linux,8c,32gb,net"` for scale and diagnose (32 GiB was approved for
large bodies). Use `runon: "linux,8c,net"` for discover, copy, append and the unit
tests. Record the emitted cgroup `memory.max`, not just the requested allocation.
Do not redirect output into the checkout; a transcript can be kept in `$job`.

Modes (use a fresh `--root` each time):

- `discover`: tiny handwritten import followed by a real export; live
  `/openapi.json` routes; stopped-server, read-only SQLite snapshot inspection.
- `scale`: 123k, 180k and 240k realistic imports on separate fresh servers;
  bisection of the first acceptance boundary to 10k messages; compact-count and
  one-large-message controls. `--counts 30750 38437` measures the known bracket;
  `--no-bisect` skips bisection and controls.
- `diagnose`: verbose compact-count failure and failed-session readback, then a
  30,750-message realistic import, first/middle/newest page timings, five-second
  idle RSS and exhaustive ordered-ID verification through public cursors.
- `copy`: import 10k messages; read all pages; attempt a disjoint second import;
  try unsupported message-write methods; stop A and B; inspect copied databases
  with SQLite `mode=ro`; copy only the selected session's `event_sequence`,
  `session_v2`, `session_message`, `session_part` and `event` rows (the last two
  are empty for this fixture). Restart B, verify existing and copied sessions,
  every copied message ID/order and a later unrelated import. This is a fixture
  experiment, **not a general migration utility**: it assumes an existing global
  project, identical schemas and no media, instructions or other associated rows.
- `append`: try `/synthetic` with `resume:false`, then read projected messages,
  the requested message ID and the inbox. It does not run a turn.

The realistic profile has 1,024-byte median serialized messages, exactly one in
50 at 200,000 bytes, and another one in 200 at 550,000 bytes. At 240k messages its
body is about 1.86 GB. Every assistant message carries a settled tool call and
result. The driver first imports and exports two handwritten messages and clones
the **returned export**, not an assumed OpenCode 1 message format. Each generated
payload has a random message-ID prefix; even a second import with the same session
ID has disjoint message IDs.

Launch settings follow `crates/thalamus-harness-opencode/src/host.rs`: loopback
port 0, random `OPENCODE_PASSWORD`, private HOME/XDG/config/TMPDIR and git work
folder, disabled project config, external skills, model-catalogue fetching and
updates, and no configured plugins/providers. Scale failures add the CLI's
`--log-level all` for diagnostic output. Only recorded child PIDs are signalled;
there is at most one live private server at a time, and `finally` stops it.

The request timer includes streaming the body and reading the full response, not
payload generation. The client streams from a file rather than retaining a GB
JSON object. The server peak is sampled every 20 ms from `/proc/<pid>/status`,
including its `VmHWM`; each scale trial gets a fresh process. Client `VmHWM` is
cumulative for that Python invocation. Cgroup events and kernel OOM records are
printed before/after trials. Paging uses limit 100 and genuine server cursors;
its middle-page timing excludes the preceding cursor walk. These are single-run
observations, not a latency distribution or a general memory guarantee.

Driver checks (also remote; `-B` prevents checkout bytecode writes):

```sh
job=$(mktemp -d "${TMPDIR:-/tmp}/opencode-import-tests.XXXXXX")
TMPDIR="$job" python3 -B -m unittest discover \
  -s probes/opencode-import-size -p test_probe.py -v
cargo fmt --all -- --check
```

The full commands, output excerpts, limitations and results are in
`.cortexkit/internal-docs/investigations/2026-11-13-opencode2-import-size.md`.
