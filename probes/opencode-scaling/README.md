# OpenCode scaling gate

Measures whether a model step's cost depends on how long the session already is, on
real OpenCode 1.18.35, with and without our plugin and the module's runner.

The gate, on the same scripted model and the same turns:

1. **Added cost:** at 1,000 messages, the median step with our plugin and runner is at
   most 10 ms above stock OpenCode without our plugin.
2. **No growth:** a session of 150,000 finished messages behind the runner's cut, where
   OpenCode's own loading hands the hook only the window of W = 1,000 messages, has the
   same median step as an uncompacted 1,000-message session, within 10 ms, and a p95
   within 10 ms too.
3. **Flat counters:** each of the runner's own cost counters (stored entry rows read,
   OpenCode history reads, bytes written to its store) has the same per-step p50 at both
   sizes; means and maxima are reported alongside.

Our design target is also reported: the plugin's transform hook adds at most 10 ms, at
p50 and p99.

Nothing here changes shipped behaviour. The plugin timing lives in `timed-plugin.mjs`,
which only this benchmark loads and which records nothing unless
`THALAMUS_SCALING_HOOK_LOG` is set. The module's per-step counters
(`crates/thalamus-harness-module/src/step_cost.rs`) exist only in test builds.

## Run it (Linux build server, one run at a time)

From the repository root, with the pinned Linux OpenCode binary
(`probes/opencode-linux/fetch.sh`):

```sh
export THALAMUS_OPENCODE_BIN=/path/to/opencode   # must report 1.18.35
python3 probes/opencode-scaling/drive.py all --release --out <evidence folder>
```

That runs, for N = 1,000 and N = 150,000 (W = 1,000, K = 8 steps per measured turn, 12
measured turns, so 96 measured steps per run):

1. `stock`: OpenCode with no plugin, driven by `drive.py`, on a session OpenCode's own
   `opencode import` wrote. At N = 1,000 the session has no marker. At N = 150,000 it
   ends in a compaction marker the import wrote, before the same W messages: a reference
   for OpenCode's own cost behind a marker, never counted against the runner.
2. `runner`: the module's ignored test
   `runner::scaling_tests::real_opencode1_scaling_step_cost`, once per N, through
   `cargo test [--release] --locked -p thalamus-harness-module --lib -- --ignored --exact ...`.
   The runner is wired as the module wires it (`Manager::set_runner`), so every model step
   runs the runner's real step hook and window ingest.
3. `report`: `report.json` and `report.md` in the `--out` folder.

The steps can also run one by one: `drive.py stock …`, `drive.py runner …`,
`drive.py report --out …`. `--n`, `--w`, `--k`, `--turns` and `--seed` change the shape.

Every turn is bounded by `--turn-timeout` (default 300 s) and each N's run by `--budget`
(default 2,400 s). libtest has no time limit, so the driver kills a runner run's process
group (cargo and the test, which it started in their own group) 600 s past its budget. A
turn that does not finish is recorded with its cause and ends that N's measurement.

## How a runner session gets its history

`--history turns` builds the history from real scripted turns instead, the same way on
both sides (stock over HTTP, ours through the runner): ceil(N / (K + 1)) turns of a user
message and K steps. There is no import and no cut, so it only serves the 1,000-message
comparison. `--poll-ms` sets how often the runner test reads a turn's `run.status` (50 ms
by default); stock is driven by one blocking request per turn instead.

The default, `--history import`:
The seeded rows are always rows OpenCode itself wrote, through its own
`opencode import` (packages/opencode/src/cli/cmd/import.ts:92-226 in the pinned source):
nothing here writes OpenCode's tables.

1. A first warm-up turn, whose plan names a scripted compaction provider, creates the
   runner's private host and its OpenCode session.
2. The runner parks the idle host (`THALAMUS_OPENCODE_IDLE_MS` is 15 s in this test).
3. `seed.py import-into` writes an export file for that session id and runs the real
   `opencode import` in the stopped host's own environment and folder. Messages are
   retimed to follow the first turn (8 per millisecond, ids minted again for that clock),
   because OpenCode orders a session's messages by creation time, then id. The session's
   project and folder are checked unchanged, and the session must gain exactly the file's
   rows. At 150,000 messages the import takes about 6 minutes and 2.3 GB of memory.
4. The next turn relaunches the host. Its hook hands the runner the whole uncompacted
   session once, and the runner takes in every finished message.
5. At N > W the test publishes a provider view that cuts after the message just before
   the newest W. It goes through the runner's normal cut path: `Runner::compaction_deliver`
   prepares the cut, the next model hook activates it, and the runner writes OpenCode's
   native marker pair. The test checks that the window then starts after the cut.
6. Three more unmeasured turns run at both sizes, then the measured turns.

## The private servers

The runner's private OpenCode server is started through `owner-watch.sh`, which stops it
within about three seconds of the test process dying. After each runner run the driver
looks for any process of that run's server (by its host record's process group), kills
what it finds, records it in `run.json`, and the report fails the run's
`no OpenCode server outlived` check.

## What each part does

- `seed.py` generates the session, deterministic from the seed: user text, assistant text
  and reasoning, completed tool calls with outputs from tens of bytes to 16 KiB plus one
  128 KiB output in every 1,000. The last W messages depend only on the seed, so every
  session length (and the stock sessions) sends the model the same window.
  `seed.py build` imports a stock session into a cached private sandbox;
  `seed.py import-into` seeds a stopped runner host; `seed.py export` writes the file alone.
- `fake_model.py` is the loopback model. A measured turn is K requests: K-1 answer with a
  call to a tool no session offers (OpenCode answers it with an error result and takes the
  next step), the last with text. It records each request's arrival and finish times and,
  at arrival, the resident memory of OpenCode and of the module process.
- `report.py` cuts the runs into steps: a step runs from the previous model answer to the
  next model request (a turn's first step from the prompt). Hook calls and module
  requests that started inside a step belong to it.

## Unit tests (no OpenCode needed; run them on Linux)

```sh
cd probes/opencode-scaling && python3 -m unittest test_seed test_rig
```

## Isolation

Only private sandboxes are used: no operator OpenCode home, config, database or
credentials are read, every listener is on 127.0.0.1, and port 9999 is refused.
