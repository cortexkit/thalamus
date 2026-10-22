# OpenCode scaling benchmark

Measures whether a model step's cost depends on how long the session already is, on
real OpenCode 1.18.35, with and without our plugin and the module's runner.

The runner contract requires that a session of 150,000 messages has a median step time
within 2x of a session of 1,000 messages, and that memory stays flat. Our own target is
that the plugin's transform hook adds at most 10 ms to OpenCode's step, at p50 and p99.
Stock OpenCode 1.18.35 reads the session's whole history on every step
(`MessageV2.stream`, `packages/opencode/src/session/message-v2.ts:482-503`), so its
growth with N is reported as **OpenCode's own baseline**, never as the runner's cost.

Nothing here changes shipped behaviour. The plugin timing lives in `timed-plugin.mjs`,
which only this benchmark loads and which records nothing unless
`THALAMUS_SCALING_HOOK_LOG` is set. The module's per-step counters
(`crates/thalamus-harness-module/src/step_cost.rs`) exist only in test builds. They count
at seams meant to outlast the runner's rebuild: the bytes the plugin's shim sends for a
step, and the runner store's entry rows read and written (plus its write transactions).
The read of OpenCode's whole history is counted too, for as long as the runner makes it.

## Run it (macOS, one run at a time)

From the repository root, with the pinned OpenCode binary:

```sh
export THALAMUS_OPENCODE_BIN=/path/to/opencode   # must report 1.18.35
python3 probes/opencode-scaling/drive.py all --out .cortexkit/internal-docs/research/opencode-scaling
```

That runs, for N = 1,000 and N = 150,000 (W = 200 messages after the compaction marker,
K = 8 steps per measured turn, 4 measured turns):

1. `stock`: OpenCode with no plugin, driven by `drive.py`.
2. `runner`: the module's ignored test
   `runner::scaling_tests::real_opencode1_scaling_step_cost`, once per N, through
   `cargo nextest run [--release] --locked -p thalamus-harness-module --lib --run-ignored only ...`.
   Add `--release` to `drive.py` to build that test in release mode (`meta.json` and the
   report's `build` column then say `release`). The runner's step hook is installed as the
   module installs it, so every model step runs the runner's real step.
3. `report`: `report.json` and `report.md` in the `--out` folder.

The steps can also run one by one: `drive.py stock …`, `drive.py runner …`,
`drive.py report --out …`. `--n`, `--w`, `--k`, `--turns` and `--seed` change the shape.

Every turn is bounded by `--turn-timeout` (default 150 s) and each N's run by `--budget`
(default 720 s, under nextest's 900 s limit). A turn that does not finish is recorded with
its cause and ends that N's measurement; a failed warm-up after the seeded history is copied
in skips the measured turns. Each N is a separate nextest run, so a stalled N never stops
the next one, and the report lists every run that did not run to the end, with its cause.

The runner's private OpenCode server is started through `owner-watch.sh`, which stops it
and its process group within about three seconds of the test process dying. A test killed
at nextest's limit never runs the module's shutdown, and an OpenCode 1 server does not
notice its owner's death by itself: the module only reaps such a server in the inventory
sweep of its next host start. After each runner run the driver looks for any process of
that run's server (by its host record's process group and by the launcher's command line),
kills what it finds, records it in `nextest.json`, and the report fails the run's
`no OpenCode server outlived` check.

The runner test fails, after saving its evidence, when a completed model step recorded no
runner work at all: today's runner reads the host's history and stores what it was sent on
every step, so all-zero counters mean the recorder is not connected to the step path. The
report makes the same check for every runner run.

The first run builds the seeded folders. At the defaults the 150,000-message export is
about 485 MB with about 520,000 parts (1,000 messages: about 3 MB); its import takes
minutes and a few GB of memory and disk; later runs reuse them from `<root>/cache/`. The default root is
`target/opencode-scaling/` in this checkout; `--root` moves it.

## What each part does

- `seed.py` writes the session as an `opencode export` file, deterministic from the seed,
  and loads it with the real `opencode import` in a private sandbox (private HOME, XDG
  folders, TMPDIR and config; the project folder is its own git repository). The mix is
  user text, assistant text and reasoning, and completed tool calls with outputs from
  tens of bytes to 16 KiB plus one 128 KiB output in every 1,000; then a completed
  compaction marker and W messages. The W messages depend only on the seed, so both
  session lengths send the model the same window. `python3 seed.py export --n … --w …
  --out file.json` writes the file alone, without OpenCode.
- `seed.py graft` copies the cached session's rows into a runner host's database under
  that host's session id. The runner can only drive an OpenCode session it created, and
  re-importing 150,000 messages per run would defeat the cache, so the runner test lets a
  warm-up turn create the session and then copies the rows OpenCode's import wrote; only
  the `session_id` column changes (see the function's comment for why that is exact).
  Two more unmeasured warm-up turns let the runner take in the copied history; their
  times are reported separately.
- `fake_model.py` is the loopback model. A measured turn is K requests: K-1 answer with a
  call to a tool no session offers (OpenCode answers it with an error result and takes the
  next step), the last with text. It records each request's arrival and finish times and,
  at arrival, the resident memory of OpenCode and of the module process.
- `report.py` cuts the runs into steps: a step runs from the previous model answer to the
  next model request (a turn's first step from the prompt). Hook calls and module
  shim-step requests that started inside a step belong to it.

## Unit tests (no OpenCode needed; run them on Linux)

```sh
cd probes/opencode-scaling && python3 -m unittest test_seed test_rig
```

## Isolation

Only private sandboxes are used: no operator OpenCode home, config, database or
credentials are read, every listener is on 127.0.0.1, and port 9999 is refused.
