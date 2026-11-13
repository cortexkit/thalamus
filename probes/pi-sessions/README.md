# Pi 1.5.0 RPC session measurements

This probe runs the pinned real Pi against the repository's loopback model stand-in.
It does not load an operator's home, credentials, session files, or extension packages.
No model service outside the loopback interface is used.

Run from the repository root on a network-enabled Linux builder with four CPUs:

```sh
npm ci --ignore-scripts --no-audit --no-fund --prefix pi-extension/thalamus
python3 probes/pi-sessions/measure.py \
  --pi "$PWD/pi-extension/thalamus/node_modules/.bin/pi" \
  --output .cortexkit/internal-docs/investigations/pi-sessions-raw.json
python3 probes/pi-sessions/summarize.py \
  .cortexkit/internal-docs/investigations/pi-sessions-raw.json \
  .cortexkit/internal-docs/investigations/pi-sessions-evidence.json
```

For a narrower chosen-ID persistence measurement, add `--only chosen-ids` to the
runner and choose another raw output path. Pass that path to the summarizer with
`--chosen-id-supplement <path>` alongside the full run's raw file. The compact
JSON keeps the session headers and entry chains, RPC state and replay comparisons,
per-start timings, directory inventories and transient inotify lock events. It
removes repeated normal-tool schemas and system-prompt bodies; the tool-free
model request is retained in full.

The runner checks that Pi reports version 1.5.0, uses a temporary private HOME,
agent folders and working directories, and removes its temporary tree on exit. It
signals only the child PIDs it started. The raw JSON output preserves commands,
RPC responses, extension observations, model requests and session contents.

Measurements cover explicit session paths (including missing parent directories),
chosen session IDs, startup times, four processes sharing one agent directory,
and an extension disabling all active tools. Startup timing uses a lightweight
measurement extension. It does not include the production extension contacting
the module over HTTP to authenticate and receive the session's plan. A cold start here means a
new private HOME and agent folder; a warm start reuses the same HOME, agent folder
and session. The probe does not evict the operating system's file cache. It runs
ten cold/warm pairs sequentially, then one cold and one warm batch of four starts.
