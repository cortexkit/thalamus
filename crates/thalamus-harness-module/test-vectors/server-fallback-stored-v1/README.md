# OpenCode 2 stored server-fallback fixture

## Provenance and file formats

This is a **real OpenCode 2.2.6 host storage capture with a constructed Anthropic response**, not a hand-written stored-message example and not a live Anthropic fallback. It was generated from repository commit `2985762ef720f3f34bbe6aa338c228933dc25c7f` on a remote Linux runner. OpenCode was never launched on the Mac.

The host was npm's `@opencode/cli-linux-x64-baseline@2.2.6`, with this checkout's built plugin loaded through its real `./server` entry. The probe reused the isolated environment and native-pool seeding approach from `packages/opencode/src/tests/opencode2-e2e.test.ts:262-364,590-618,699-791` and `packages/opencode/src/tests/support/packed-host-install.ts:142-172`. Its HOME, XDG directories, temporary directory and SQLite database were disposable. A loopback Anthropic mock served the constructed stream; the real plugin rewrote it; the real host executed the read tool, stored the message and made the next request through the plugin. No live account or Anthropic API was used.

| File | Contents |
| --- | --- |
| `stream.sse` | Constructed Anthropic SSE: a pre-output Fable 5.2 → Opus 4.8 fallback block, Opus thinking and signature, text, one read-tool call, and terminal per-iteration usage. |
| `rewritten.sse` | Replayed through the real `createStrippedStream` response pipeline, including the server-fallback rewriter and the actual wire-to-host read-tool name mapping. Its reasoning text/signatures and tool name were checked against the real stored message. This is a deterministic replay of the response rewrite, not a packet capture. |
| `opencode2-stored-message.json` | The actual fallback assistant's deserialized SQLite `session_message.data`, with the row's `id` and `type` restored to form the SDK message object. Its `content`, timestamps, tool result, tokens and cost are untouched. Validated against installed `@opencode/schema@2.2.6`. |
| `next-request-messages.json` | An array containing only the fallback assistant message, extracted unchanged from the actual next upstream request's `messages`. The neighboring user/tool-result message, system prompt, tools, headers and request-level fields are intentionally omitted. The real next request also had `fallbacks: "default"`. |
| `SHA256SUMS` | SHA-256 for the five files above, including this README and excluding the checksum file itself. Check with `shasum -a 256 -c SHA256SUMS` or `sha256sum -c SHA256SUMS`. |

The Opus signature is **synthetic**: 512 deterministic bytes encoded as 684 base64 characters, including padding. It has realistic encoding/length, but is not a valid Anthropic signature. The boundary and usage signatures are the plugin's actual custom formats, not base64 or cryptographic authentication. These files are rendering/replay-shape fixtures, not requests that can be authenticated against the real API.

## The actual stored shape and signature locations

OpenCode **2.2.6 uses `type: "assistant"` and an ordered `content` array**, not the older `{ info, parts }` envelope. Do not manufacture a legacy `parts` wrapper around this fixture.

| Index / JSON pointer | Stored content | Signature location | Rendering meaning |
| --- | --- | --- | --- |
| `/content/0` | `reasoning`, text is one U+2060 WORD JOINER (`"\u2060"`) | `/content/0/native/signature`, starting `cortexkit-server-fallback-v1:` | Hidden conversation boundary: Fable 5.2 → Opus 4.8. |
| `/content/1` | `reasoning`, readable Opus thinking | `/content/1/native/signature`, the synthetic base64 string | Ordinary model thinking; preserve text and signature together. |
| `/content/2` | `text` | None | `I will read the project overview first.` |
| `/content/3` | `tool`, `id: "toolu_fixture_read_1112"`, `name: "read"` | None | Completed native read-tool execution, with input and tool-result content in `state`. |
| `/content/4` | `reasoning`, text is two U+2060 WORD JOINERs (`"\u2060\u2060"`) | `/content/4/native/signature`, starting `cortexkit-server-fallback-usage-v1:` | Hidden local per-iteration usage metadata, not replayable thinking. |

The tool's `executed: false` distinguishes a host-executed tool from a provider-executed tool; it does **not** mean the read did not run. The actual tool state is `completed` and includes the file's real synthetic contents. The selected model remains `claude-fable-5-2` on the stored message even though the constructed response's served model is `claude-opus-4-8`.

The boundary's text constant is defined at `packages/opencode/src/server-fallback.ts:9-11`; the usage text/prefix at `packages/core/src/server-fallback-usage.ts:1-3`. Marker thinking/signature SSE frames are emitted by `packages/opencode/src/server-fallback.ts:237-255,339-351,359-397`. The full response pipeline used by OpenCode 2 is `packages/opencode/src/v2/adapter.ts:1931-1968`; the streaming function is `packages/opencode/src/transform.ts:2538-2572,2639-2647`.

## What must survive until the outgoing-request hook?

Preserve **content order**, and distinguish genuine provider state from internal markers:

1. **Ordinary Opus thinking:** preserve the thinking string and signature byte for byte. The host may change the envelope (`reasoning`/`native` → Anthropic `thinking`/`signature`), but must not summarize the thinking, trim it, normalize its Unicode, truncate the signature or attach it to another part. The actual next request retained this fixture's thinking/signature exactly. Installed `@opencode/ai@2.2.6/dist/protocols/anthropic-messages.js:709-725` lowers signed reasoning to a thinking block; `:1078-1088,1121-1128` retains the streamed signature through block completion.
2. **Boundary marker:** preserve its **signature string** and its position as reasoning/thinking. This exact signature is `cortexkit-server-fallback-v1:claude-fable-5-2|claude-opus-4-8`. Its invisible text is not the identity and can be empty. On a server-fallback-enabled request, the plugin discards the marker's text/signature envelope and rebuilds exactly `{ "type": "fallback", "from": { "model": "claude-fable-5-2" }, "to": { "model": "claude-opus-4-8" } }`. It decodes the two models from the signature; it does not recover missing models from display text. See `packages/opencode/src/server-fallback.ts:93-122,134-176,185-202`.
3. **Usage marker:** never send it as Anthropic thinking or fallback state. The plugin removes the whole block before every subsequent send, even if server fallback is disabled. Recognition is by either the exact two-word-joiner text or the usage signature prefix, and removal covers every message role. Preserve its signature if THALAMUS wants the local usage breakdown, but it is not required for conversation replay. See `packages/core/src/server-fallback-usage.ts:5-30` and `packages/opencode/src/server-fallback.ts:142-145`.
4. **Normal text and tool call:** preserve their values, tool-call ID, input and relative order, but not their original SSE chunking or JSON formatting. The host parses the tool's streamed JSON and stores a native tool object; on replay it rebuilds `tool_use`. OAuth also maps the actual wire tool name `mcp_Read` to host name `read` and back. This fixture deliberately retains those real spellings instead of renaming them by hand. See `packages/opencode/src/transform.ts:291-341,467-521` and `packages/opencode/src/v2/adapter.ts:1931-1968`.

There is no requirement to preserve the entire SSE byte stream or the whole serialized JSON message byte for byte. The signature-bearing values and the ordering are what matter. The outgoing fixture has four blocks, in order: **fallback, genuine thinking, text, tool_use**. Neither internal marker signature remains.

## If either half of the boundary marker is missing

- **Text intact, signature missing:** the boundary cannot be reconstructed. At the plugin's Anthropic-body hook, a `thinking` block without a `cortexkit-server-fallback-v1:` signature is not recognized as an internal boundary and is left alone; there is no text-only recovery (`packages/opencode/src/server-fallback.ts:155-172`). In OpenCode 2.2.6's normal Claude conversion, unsigned reasoning is omitted before that hook by `@opencode/ai@2.2.6/dist/protocols/anthropic-messages.js:718-724`; the Claude route requires a signature by default (`:576-595`). Either way, no fallback boundary is restored. Do not strip native signatures while keeping only rendered text.
- **Signature intact, text empty or missing:** the plugin still restores the exact fallback block, provided the hook receives a `thinking` block with that signature and server fallback is enabled. Recognition does not inspect `thinking` text (`packages/opencode/src/server-fallback.ts:155-169`). Signed reasoning with empty text also survives the installed SDK's lowering (`@opencode/ai@2.2.6/dist/protocols/anthropic-messages.js:709-725`). The probe verified both empty and absent `thinking` text directly at the hook helper.
- **Malformed boundary signature or server fallback disabled:** an internal-prefix thinking block is dropped, not sent as fake Anthropic thinking (`packages/opencode/src/server-fallback.ts:106-122,166-172`).

The usage marker has intentionally different loss handling: either its text or its signature prefix is enough to strip it. Do not apply that text-only rule to the conversation boundary.

## SDK/version verification, not just the background note

The current 2.2.6 SDKs were already installed in the checkout. For historical verification, the remote probe separately installed `@opencode/plugin@2.0.22` and `@ai-sdk/anthropic@3.0.111` into a disposable npm prefix, without changing a repository manifest or lockfile. Versioned npm file citations below refer to those exact package installations.

| Version | Evidence and limits |
| --- | --- |
| OpenCode 2.2.6 | **Observed in the real host database:** `content[n].native.signature`. Installed `@opencode/schema@2.2.6/dist/session-message.js:28-34,146-169` defines provider-owned `native` and ordered assistant content. `@opencode/ai@2.2.6/dist/protocols/anthropic-messages.js:709-725,1008-1025,1078-1088,1121-1128` supplies the signature conversion. The schema leaves native keys generic; the actual host capture settles the concrete `signature` key. |
| OpenCode 2.0.22 | Installed `@opencode/schema@2.0.22/dist/session-message.js:30-32,141-149` confirms a reasoning **`state` record**, not `native`. Its Anthropic adapter emits/reads provider-keyed signature metadata at `@opencode/ai@2.0.22/dist/protocols/anthropic-messages.js:399-405,790-817,1166-1216,1432-1437`. The public schema does not define the keys inside stored `state`, and these SDK packages do not include the host persistence bridge. Consequently this verification confirms the state-record contract, but does **not** claim a flat `state.signature` or invent a nested compatibility shim. No 2.0.x stored-message sample was generated. |
| OpenCode 1.19.5 | Installed `@opencode-ai/sdk@1.19.5/dist/gen/types.gen.d.ts:158-171` confirms reasoning `metadata`, a generic record. Exact provider `@ai-sdk/anthropic@3.0.111/src/anthropic-messages-language-model.ts:2257-2283` emits `providerMetadata.anthropic.signature`; `src/convert-to-anthropic-messages-prompt.ts:592-645` reads Anthropic reasoning options and sends the same thinking/signature. The concrete stored `metadata.anthropic.signature` path is documented in `docs/request-rewriting.md:56`; the generic public host SDK itself does not type that provider-specific key. No OpenCode 1 host was launched for this fixture. |

These are different host schemas. Only the attached **2.2.6** message is an observed stored object; do not treat the table as three captured fixtures.

## Does Pi have this shape?

**Not as a built-in server-fallback path.** `ARCHITECTURE.md:85-92` says Pi does not opt into server-side fallback. Verified against `packages/pi/src/convert.ts:79-101,735-810`: its ordinary Anthropic request is constructed without `fallbacks`; `packages/pi/src/stream.ts:915-941,1010-1018` sends that body. Therefore this plugin does not produce these boundary/usage reasoning parts for normal Pi sessions. Pi can still have ordinary signed thinking, which is not the same as these OpenCode markers (`packages/pi/src/convert.ts:297-354`). An arbitrary user `onPayload` hook can modify Pi's body (`packages/pi/src/convert.ts:840-845`), so the statement is about the built-in integration, not every possible custom hook.

The OpenCode fallback design is described at `ARCHITECTURE.md:163-169`. Its model list is not exhaustive at this commit: current code also enables Fable 5.2 (`packages/core/src/model-capabilities.ts:340-358`), as demonstrated by this host's actual request.

## Verification performed

All runtime generation/tests used remote Linux and pinned Bun **1.3.14** placed first on PATH; every command had a timeout of at most 600 seconds.

- Required fast gate: `bash scripts/gate.sh fast` on `linux,4c,net` — `GATE_OK 2985762ef720f3f34bbe6aa338c228933dc25c7f fast`. Includes format, lint, types, wire vectors and build.
- After building Core in the same job: `bun test packages/opencode/src/tests/server-fallback.test.ts packages/core/src/tests/server-fallback-usage.test.ts` on `linux,4c` — **25 passed, 0 failed, 113 assertions**.
- Isolated real `@opencode/cli-linux-x64-baseline@2.2.6` run against the loopback mock — exit 0, actual stored fallback message plus actual next upstream request captured. The read tool completed.
- Extraction validation against the SDK's own Effect 4.1.0 runtime — stored message schema passed; all five content items and three signatures checked; full response-rewrite replay matched stored thinking/signatures and tool name; actual next-request fallback/thinking/tool input checked; seven independent marker restore/strip probes passed.
- No production source, changelog, manifest or lockfile was changed; no repository commit was made. Full Core/OpenCode/Pi suites are left to CI, not run for this report-only task.
