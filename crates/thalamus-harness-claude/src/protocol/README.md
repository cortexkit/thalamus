# Stream-json fixtures

`recorded.jsonl` is a capture of every phase defined in
`probes/claude-code/probe.mjs`, using its `fake_provider.mjs` and fake MCP
server: isolation, steer, notices, turnend, permissions, tools, tools_scrub,
compaction, process, cli, modsteer and secrets. The executable was `/opt/homebrew/bin/claude`, reporting **2.1.291**;
the SDK was installed with
`npm install --prefix <private-temp>/sdk --ignore-scripts --no-audit --no-fund
@anthropic-ai/claude-agent-sdk@0.3.291`. Node reported **v26.10.0**.
The capture completed with **ALL_CHECKS_PASSED 66**, **97** fake model requests
and **745** stdout frames, with no real provider quota.

The probe ran from a temporary copy with the imports and plugin path pointing
at this worktree. The only instrumentation added an stdout listener to each
Claude child returned by `spawn`, accumulating UTF-8 chunks and writing complete
LF-delimited lines before the SDK filtered control and lifecycle frames.
The probe itself was otherwise unchanged. Both the probe process and every
Claude child used private `HOME`, `CLAUDE_CONFIG_DIR` and `TMPDIR`; the child
environment was built from scratch by the probe, with the loopback provider
URL and a dummy API key. The operator's Claude configuration was never read.

The 32 representative frames cover every observed top-level type, every system
subtype, all four lifecycle states, both result subtypes and all observed terminal
reasons, both assistant content-block types, all three user content shapes,
the permission ask, and initialization/context-usage/interrupt responses.
`recorded-index.txt` gives their order. Only machine-local worktree and temporary
directory path prefixes were replaced with `/probe/repo` and `/probe/scratch`;
the frame fields, UUIDs, payloads and numeric values were retained.

The smaller fixtures are deliberate extensions, not claimed CLI captures:

- `unknown.json`: an unknown type with fields that would be invalid in a known
  result or message frame, proving the decoder does not validate opaque types.
- `unknown-fields.jsonl`: unknown fields in retained system, assistant, user,
  result and control-request JSON, plus an error control response. `Inbound::Lifecycle`, `ControlRequest` and
  `ControlResponse` in `protocol.rs` project only their named envelope fields;
  their public shapes are fixed by the adapter/runner contract in
  `.cortexkit/internal-docs/investigations/harness-step3-claude-code.md` §7. Control responses retain the entire
  inner envelope.
- `lifecycle-extra.json`: an extra lifecycle field must not hide the UUID/state.
- `unicode.json`: literal UTF-8 U+2028 and U+2029 inside a string, not escaped
  spellings that could conceal Unicode-based line splitting.

## SDK declaration evidence

The source read was the installed package's **0.3.291 `sdk.d.ts`**, SHA-256
`193becad9d69bc4d2ccd22def53fb9bff9e2628e324f7657d9497da9476af541`.
Line citations below refer to that exact file, not a repository declaration or
another SDK version:

| Declaration lines | Codec consequence |
|---|---|
| 380–422, 5034–5040 | Control replies wrap success/error and request ID inside `response`; success payload may be absent. |
| 2507–2519 | Permission answers use `behavior`, camel-case `updatedInput`, or denial `message`. |
| 3611–3634 | Assistant envelopes contain `message`, UUID/session, parent tool-use ID and optional user-message echoes. |
| 3938–3944 | Context control request subtype is `get_context_usage`. |
| 4601–4626 | Interrupt uses subtype `interrupt`; response `still_queued` must survive decoding. |
| 4787–4835, 4983–4994 | Permission request subtype is `can_use_tool`; preserve metadata and opaque request IDs. |
| 5270, 5487, 3888 | `keep_alive`, `stream_event`, `control_cancel_request` remain opaque `Inbound::Other`: the runner's public enum does not model those events, but their data must survive. |
| 5674–5816 | Result subtype and `is_error` are separate; nullable API status, usage, optional terminal reason, and plural/singular UUID echoes. Lines 5707–5713 document the singular fallback. |
| 6230–6318 | User content is string or blocks; priority is `now`/`next`/`later`, optional `client_composed` is literal `true`, UUID/session can be absent. |

`command_lifecycle` does not have a declared exported SDK message type in this
version. Its wire spelling, `command_uuid` and four states come from the captured
stdout frames; the SDK declaration's interrupt documentation at 4605 and 4624
also describes the cancellation lifecycle.
