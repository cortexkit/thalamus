# Codex CLI 0.144.0 — isolated protocol probes

These are **synthetic protocol measurements of the external Codex CLI, not a real-model
evaluation**. They run the CLI directly and do not use a Thalamus host adapter.

## Safety and prerequisites

- Python 3.9+ standard library; installed `codex-cli 0.144.0`; Git for source provenance and a synthetic repository root. No package install.
- The live probe must run on the machine that has that CLI. The captured-evidence verifier can run on Linux without Codex.
- Every Codex invocation, including help/version, has an explicit private `CODEX_HOME`, `HOME`, XDG directories and temporary directory. The child environment is constructed from an allow-list, not copied from the operator. Model URLs are loopback ephemeral ports, keys are dummy strings. No login/logout or real provider request is made.
- The default binary path is `~/.local/bin/codex`. Resolving this symlink may lead into the installed package under `~/.codex/packages`; this reads the executable, **not** the user's config, auth or sessions.
- Never substitute a real provider URL or key. The fixture generates responses, reasoning/compaction ciphertext placeholders and MCP output; these are not valid OpenAI encrypted payloads.
- The `approval` scenario requests escalation for a harmless `printf` but declines it; it does not approve a native shell command. MCP `echo` is a separate Python child with no shell execution.
- Each launched host has its own process group. `finally` releases held HTTP requests, tries to stop and reap the direct children through their `Popen` handles, and shuts down the HTTP listener. If termination times out, it kills only that child. The cleanup path does not signal process groups or processes found by the optional census. SIGINT/SIGTERM take the same cleanup path. Do not use SIGKILL on the Python parent: no program can run `finally` after SIGKILL.

## Reproduce

From this worktree root, using a **new empty output directory** each time:

```sh
python3 --version
python3 probes/codex/probe.py --codex "$HOME/.local/bin/codex" \
  --scenario all --output probes/codex/scratch/my-run
python3 probes/codex/verify.py probes/codex/scratch/my-run
```

The probe logs a version line, check names, HTTP request count, child PIDs and cleanup status. The verifier prints its Python version and runs **12 value-assertion tests** over actual captured HTTP request strings, RPC messages and process cleanup observations. It also checks known limitations (global AGENTS not suppressed by the project-doc limit, skills still enabled when hidden, reconstructed item IDs, stale historical cwd). A failed assertion should be investigated, not normalized into a successful protocol claim.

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

`export.py` copies selected top-level capture files plus the rollout named by the
capture. It drops the redundant parsed HTTP `body`, retains the exact request JSON text
as `raw`, checks the source checkout against the tag, and writes a SHA-256 manifest.
It does not redact the remaining capture data or inspect the rollout. Export only
synthetic captures, and review them for credentials, conversation data, local paths and
host metadata before sharing. Do not commit generated evidence; `scratch/` is ignored.

## Capture map

| Files | Observations |
|---|---|
| `summary.json`, `manifest.json` | Version, source commit, replies/end states, child cleanup and process census, file hashes |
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

- The gateway fixture really forwards a replacement input array to a second handler, changes the upstream Authorization header and returns its SSE to Codex. Acceptance proves no client-side history checksum blocks the rewrite; it does not establish real provider semantics or compaction quality.
- No real ChatGPT/API-key authentication, real encrypted-reasoning validation, real model quota, human TUI, T3 Code installation, remote OS migration, managed enterprise policy injection, hooks or third-party plugins were exercised.
- If the host refuses the optional process census, `cleanup` records the limitation and checks only the direct children. The historical `remaining_process_groups` field lists the PIDs of direct children still alive, not a process-group census.
- Exported evidence is a frozen observation, not proof of today's installed binary. Rerun the live probe after a Codex upgrade. This is an experimental external protocol and needs a version gate.
