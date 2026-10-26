# Codex CLI 0.144.0 — isolated protocol probes

These are **synthetic protocol measurements, not a real-model evaluation**. No Rust crates change. The design is `.cortexkit/internal-docs/investigations/harness-step3-codex.md` (internal reports are carried separately from Git).

## Safety and prerequisites

- Python 3.9+ standard library; installed `codex-cli 0.144.0`; Git for source provenance and a synthetic repository root. No package install.
- The live probe must run on the machine that has that CLI. The captured-evidence verifier can run on Linux without Codex.
- Every Codex invocation, including help/version, has an explicit private `CODEX_HOME`, `HOME`, XDG directories and temporary directory. The child environment is constructed from an allow-list, not copied from the operator. Model URLs are loopback ephemeral ports, keys are dummy strings. No login/logout or real provider request is made.
- The default binary path is `~/.local/bin/codex`. Resolving this symlink may lead into the installed package under `~/.codex/packages`; this reads the executable, **not** the user's config, auth or sessions.
- Never substitute a real provider URL or key. The fixture generates responses, reasoning/compaction ciphertext placeholders and MCP output; these are not valid OpenAI encrypted payloads.
- The `approval` scenario requests escalation for a harmless `printf` but declines it; it does not approve a native shell command. MCP `echo` is a separate Python child with no shell execution.
- Each launched host has its own process group. `finally` releases held HTTP requests, terminates then kills every group (even if its leader already exited), reaps children and shuts down the HTTP listener. SIGINT/SIGTERM take the same cleanup path. Do not use SIGKILL on the Python parent: no program can run `finally` after SIGKILL. As with any supervisor, a machine crash requires an external sweeper.

## Reproduce

From this worktree root, using a **new empty output directory** each time:

```sh
python3 --version
python3 probes/codex/probe.py --codex "$HOME/.local/bin/codex" \
  --scenario all --output probes/codex/scratch/my-run
python3 probes/codex/verify.py probes/codex/scratch/my-run
```

The probe logs a version line, check names, HTTP request count, reaped child PIDs and remaining process groups. The verifier prints its Python version and runs **12 value-assertion tests** over actual captured HTTP request strings, RPC messages and process cleanup observations. It also checks known limitations (global AGENTS not suppressed by the project-doc limit, skills still enabled when hidden, reconstructed item IDs, stale historical cwd). A failed assertion should be investigated, not normalized into a successful protocol claim.

Available scenarios: `lifecycle`, `tools`, `isolation`, `auto-compact`, `remote-compact`, `approval`, `gateway`, `exec`, `exec-isolation`, `mcp-server`, `all`. Use `all` for the verifier. Expect 34 HTTP requests and 16 managed Codex processes with the pinned version; generated IDs, ports, durations, paths and token estimates vary.

Source, fetched **at the matching release tag**, never from `main`:

```sh
git clone --depth 1 --branch rust-v0.144.0 \
  https://github.com/openai/codex.git probes/codex/scratch/source
git -C probes/codex/scratch/source rev-parse HEAD 'rust-v0.144.0^{}'
# Both: 767822446c7a594caa19609ca435281a9ec67e0d
```

Optionally generate the CLI's version-matched schema (the regular probe does not need generated bindings):

```sh
mkdir -p probes/codex/scratch/schema-home probes/codex/scratch/schema-user
CODEX_HOME="$PWD/probes/codex/scratch/schema-home" \
HOME="$PWD/probes/codex/scratch/schema-user" \
XDG_CONFIG_HOME="$PWD/probes/codex/scratch/schema-user" \
"$HOME/.local/bin/codex" app-server generate-json-schema \
  --out "$PWD/probes/codex/scratch/schema"
```

Freeze an all-scenarios capture into a new directory, then verify the frozen data:

```sh
python3 probes/codex/export.py probes/codex/scratch/my-run probes/codex/my-evidence
python3 probes/codex/verify.py probes/codex/my-evidence
```

`export.py` copies only top-level synthetic captures plus one rollout, omits private homes/caches/databases and the redundant parsed HTTP `body`, retains the exact request JSON text as `raw`, checks the source checkout against the tag, and writes a SHA-256 manifest. Treat generated directories such as `probes/codex/my-evidence/` as disposable. Exported evidence contains machine and scratch paths and host metadata (no credentials or conversations), so it is never committed; the measured run behind the design is kept with the internal design docs. `scratch/` is ignored.

## Capture map

| Files | Observations |
|---|---|
| `summary.json`, `manifest.json` | Version, source commit, replies/end states, process-group cleanup, file hashes |
| `http.jsonl` | In arrival order: method/path/headers and exact incoming UTF-8 JSON string (`raw`); line numbers are request ordinals + 1 |
| `sse.jsonl` | Exact synthetic SSE text emitted by the upstream fixture |
| `lifecycle.jsonl`, `resume.jsonl`, `migration.jsonl` | Start, stale/valid steer, interrupt, read, new-process resume, copied-rollout resume |
| `tools.jsonl`, `mcp-front.jsonl` | Namespaced MCP call/result and disabled-shell rejection |
| `ambient.jsonl`, `isolated.jsonl`, `sealed.jsonl`, `ambient-mcp.jsonl` | Positive leak controls, incomplete isolation, explicit sealed controls |
| `auto-compact.jsonl`, `remote-compact*.jsonl` | Local summarization; remote v2 negative + opaque success; v1 compact endpoint |
| `approval.jsonl`, `exec-approval.jsonl` | Interactive protocol approval denial versus exec's Never policy |
| `gateway.jsonl` | Two turns through an actual forwarding/rewrite fixture, not just a request inspection |
| `exec*.jsonl`, `mcp-server.jsonl`, `*-help.txt` | Alternative control surfaces and exec isolation flags |
| `rollout-sample.jsonl` | Native persisted session metadata, events, response items, turn contexts and compaction |

App-server RPC records have `direction: in|out`. Some `in` records (approval replies) are responses to **server-initiated requests**, not new client requests; do not equate all IDs across directions. The HTTP fixture uses `x-codex-turn-metadata.request_kind` to distinguish normal turns from compaction, since both may POST `/responses`.

## Measurement boundary

- The gateway fixture really forwards a replacement input array to a second handler, changes the upstream Authorization header and returns its SSE to Codex. Acceptance proves no client-side history checksum blocks the rewrite; it does not establish real provider semantics or MC quality.
- No real ChatGPT/API-key authentication, real encrypted-reasoning validation, real model quota, human TUI, T3 Code installation, remote OS migration, managed enterprise policy injection, hooks or third-party plugins were exercised.
- On the measured worker, native sandbox policy **refused `/bin/ps`**; host escalation was unavailable. `cleanup` truthfully records that limitation. All launched process groups were nevertheless killed/reaped and `killpg(pgid, 0)` returned ESRCH for every owned group. Thus no owned group remains pointing into scratch; a machine-wide command-line census was not obtainable here. On a less restricted host the probe additionally reports processes whose arguments name the private directory.
- Exported evidence is a frozen observation, not proof of today's installed binary. Rerun the live probe after a Codex upgrade. This is an experimental external protocol and needs a version gate.

## Gateway-facing wire facts: `chatgpt_gateway.py`

A second probe answers what a credential gateway in front of Codex needs to know: which headers and body fields Codex sends by itself through the harness's sealed launch, and which compaction path it takes. It reads the sealed `config.toml` template, dummy-token constants and `clientInfo` straight from `crates/thalamus-harness-codex/src/{config,protocol}.rs`, so it measures what the harness really launches rather than a retyped copy. Each variant changes one named thing and the capture records the exact config/env difference. It uses the same fake provider, process-group owner and safety rules as `probe.py` (dummy key, loopback ports, private homes, no login, never port 9999).

```sh
python3 probes/codex/chatgpt_gateway.py run --output probes/codex/scratch/gw-in-git
python3 probes/codex/chatgpt_gateway.py run --output probes/codex/scratch/gw-outside-git \
  --private-base "$TMPDIR/ck-codex-gw"
python3 probes/codex/chatgpt_gateway.py analyze probes/codex/scratch/gw-in-git \
  --json OUT.json --markdown OUT.md
```

Scenarios: `sealed` (exact harness launch: turn, tool follow-up, manual compact, next turn), `client-codex-cli` (only `clientInfo.name=codex_cli_rs`), `env-originator` (only `CODEX_INTERNAL_ORIGINATOR_OVERRIDE`), `instance-header` (provider `env_http_headers` carrying a launch token), `auto-compact-local` (pre-turn, mid-turn and manual compaction with the custom provider name), `remote-v2` (the same with provider name `OpenAI`) and `refusals` (usage-limit 429, gateway 503, 401 and throttle answers). Expect 33 HTTP requests and 7 managed hosts.

Codex puts the git checkout around its working directory (remote URL, commit, dirty flag) into request metadata when a background lookup finishes in time, so the private-root location is an input: the two runs above measure inside and outside a checkout. `analyze` scrubs ports, private and checkout paths, the operator's user, home and host names, the OS version, the timezone, git remote/commit and UUIDs, then evaluates 25 named checks and exits nonzero if any measured fact no longer holds. Its JSON keeps every scrubbed request, including the raw body. The fake provider's `status` plan, added for the refusal scenario, is opt-in; `probe.py` scenarios do not use it.
# Shipping gateway conformance (local macOS only)

This is a separate test from the direct fake-provider probe. It runs Codex through
the harness's sealed `HostLauncher` and host transport, a wire observer, the **shipping**
`ck-thalamus` executable, and a fake ChatGPT Responses endpoint. A private daemon
supervises the gateway and fake Claustrum/routing modules. The gateway and daemon
are published with `ckdev_binary` before launch, never executed under a `ck-` name
or from a build directory. There is no real account, real vault or provider quota.

From the repository root, on a Mac with the pinned daemon source available:

```sh
export THALAMUS_SUBCONSCIOUS_ROOT=/absolute/path/to/private/subconscious-checkout
# The subconscious checkout must have no local changes, with HEAD at the daemon
# revision recorded in this Thalamus repository's Cargo.toml metadata table.
bash probes/codex/run_conformance.sh
```

The script resolves Codex at `$(command -v codex)`, verifies **exactly**
`codex-cli 0.144.0` and refuses other versions before starting the rig. It builds
the harness test driver and passes its artifact path as
`THALAMUS_CODEX_DRIVER_BIN`; the integration test stages that executable too.
The script verifies that the binary lists the exact ignored driver test
`gateway::conformance::real_codex_gateway_conformance_driver` before launching the rig.
`python3` must be on PATH. The exact ignored integration test is:

```sh
THALAMUS_CODEX_BIN="$(command -v codex)" \
THALAMUS_CODEX_DRIVER_BIN=/absolute/path/to/built/thalamus_harness_codex-libtest \
cargo test --locked -p thalamus-module --features codex-conformance --test credential_wire_vectors \
  real_daemon_tests::codex_conformance::real_codex_gateway_conformance \
  -- --ignored --exact --nocapture
```

The integration test supplies the driver's private observer, management-bridge and
gateway ports and its evidence directory. It checks ordinary turns, a real builtin
tool-call follow-up, manual **local** compaction and its replacement history,
registration/admission and request-gate refusals, credential failures, a relayed
`usage_not_included` plan error after ciphertext, a single
fresh-token retry, and limit switching before versus after reasoning ciphertext.
Vault outage/freshness/account faults are injected at a forced 401 reread, after
the warm lease was evicted. No production account refresh is attempted.

The observer records incoming Codex bytes before fault injection; the fake backend
compares every forwarded body to the actual gateway input as bytes, not parsed
JSON. It compares the exact ordered passthrough header name/value list, including
duplicate values, except the specified transport removals and credential
replacements. It separately verifies exactly one valid account bearer and account
header; changed passthrough ordering is a failure, not normalized away.
Backend authorization is validated **in memory**, then redacted before writing
`upstream.jsonl`. SSE responses come from the fake backend, not the observer.

Gateway captures, decisions, daemon/module logs, Codex private roots, observed
requests and `proxy.status` are scanned for the planted secret. The test requires
an active daemon log, checks every owned Codex identity is gone after stop,
checks the operator's Codex config/auth file digests are unchanged, and refuses
port 9999. No connection to that port is made. The test prints private evidence
paths; the script retains build/test and mutation logs under
`.cortexkit/internal-docs/investigations/codex-gateway-conformance/` (not `target/`).

The `codex-conformance-*` checks are Mac-only. To prove one of them guards what it
claims, break the source it covers in a clean worktree with a green baseline:
stage the live source before mutating, record a non-empty diff, install
EXIT/INT/TERM restoration traps, require exactly the named test to fail, then
restore and touch the original and record an empty diff. A compile error does not
count as a red test.

Production activation remains explicit: `AIPROXY_CODEX=1` requires
`AIPROXY_UPSTREAM_CREDENTIALS=1`. The default is off. The production upstream is
fixed to ChatGPT. `AIPROXY_CHATGPT_UPSTREAM_HTTP` is an offline-test override and
accepts only `http://127.0.0.1:<port>` or `http://[::1]:<port>` (not port 9999).
Unknown enablement values and unsafe overrides are named startup errors, even
when the lane is disabled. `proxy.status.codex` reports enablement and sanitized
client status, never credentials. This offline test does not prove that live
ChatGPT accepts the exact Codex identity/body or that one subscription account
can consume another account's reasoning ciphertext. Those need separate
owner-authorized live checks; cross-account ciphertext replay remains refused.
