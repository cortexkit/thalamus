# Real Pi head-session fixtures

Recorded on Linux with `@earendil-works/pi-coding-agent` **1.3.0** and **1.4.0**,
Node 24, npm 11, the loopback `probes/pi/mock_provider.py`, and the test-only
`probes/pi/head_fixture_extension.mjs`. Each file is a Pi version-3 session header
plus **24 Pi-written entries**, including an abandoned branch. The extension test
folder contains byte-identical copies; `provenance.json` records npm integrity,
tarball SHA-256, fixture SHA-256, and the final active leaf (`entry-024`, a label).

| npm package | Tarball SHA-256 |
| --- | --- |
| `@earendil-works/pi-coding-agent@1.3.0` | `ae2785e870b81a8c8e1d44510a57b5ee0bfc9e974679ac2faaada4aabee3d3c0` |
| `@earendil-works/pi-coding-agent@1.4.0` | `d155c16ef6fa00960fbf58b2911536e80b05f33700e0b14fbd08967ede0c7428` |

## Regenerate

On the Linux build server, in a network-enabled job (`runon: "linux,net"`):

```sh
python3 probes/pi/make_head_fixtures.py
```

The recorder downloads and checksum-verifies each npm tarball, installs into
`target/scratch`, and runs `pi --mode rpc` with no launch descriptor. HOME, agent
directory, session directory, npm home, and cwd are disposable; the child
environment is constructed without inherited Pi settings, credentials, or proxy
variables. No real Pi home or provider is used. npm transitive dependencies are
resolved at installation time; the two Pi package tarballs themselves are pinned.

The recorder reads the actual journal, checks it against RPC `get_entries`, then
normalizes only session/entry IDs (including references), paths, timestamps, and
elapsed `durationMs`. Entry types, roles, content, details, usage, flags, native
compaction fields, and tree relationships are not rebuilt or converted. All
paths become `/fixture/...`; no real username or email is recorded. Pi-computed
`tokensBefore` is retained, so a different-length scratch cwd can change that
estimate on regeneration. The scenario and part-count expectations are stable;
this is not a claim of identical bytes across arbitrary installation paths.

The sequence exercises:

- string user content through Pi's supported `message_end` save replacement
  (ordinary string RPC prompts otherwise persist as arrays);
- array user content with a real one-pixel PNG;
- assistant thinking (including Pi's `thinkingSignature: "reasoning_content"`),
  text and `toolCall`; a tool result with text, image and non-part `details`;
- a model switch, a custom message, both `!` and `!!` bash execution;
- a tree navigation to `entry-005`, leaving `entry-006..entry-015` abandoned,
  followed by a new branch at `entry-016` (no interactive `/tree` needed);
- `context_edit` and a compaction draft returned by the test extension at
  `turn_end`, followed by another real provider request.

**The compaction draft works on both real releases.** Pi appends `entry-021` with
`fromHook: true`, `firstKeptEntryId: "entry-019"`, its own `tokensBefore` and
`systemMessage`, and the draft's `details.cortexkit`. The next provider request
contains the compaction summary, excludes the discarded `STRING_USER` prefix,
and retains the tail. Pi alone writes the session; the recorder never patches it.

## Entries without `/message/content`, and what Pi sends to the model

Only **`bashExecution` is a recorded message role without `content`**. The other
rows below are journal entry **types**, not message roles. In particular,
`custom_message` has top-level `content`, but no `/message/content`. Counts and
IDs are identical in both recordings. Context participation below assumes an
entry is on the active branch and has not been removed by a cut: the abandoned
branch was sent before navigating away, not in the final post-cut request.

Source references name files **inside the checksum-pinned npm tarballs**, not
Thalamus files. Unless a version pair is given, the line ranges are the same in
1.3.0 and 1.4.0. `SM` = `dist/core/session-manager.js`; `MSG` =
`dist/core/messages.js`; `AS` = `dist/core/agent-session.js`.

| Native kind / IDs (each version) | Stored shape without `/message/content` | Does Pi send it to the model? Source decision |
| --- | --- | --- |
| `message` role `bashExecution`, `entry-012` (`!printf FIXTURE_BASH`) | `command`, `output`, exit/cancellation/truncation fields; `excludeFromContext` is absent | **Yes**, converted to user text describing the command and output, not sent as a raw bash record. `MSG:18-39,77-87`; `SM:162-192` projects message entries. The recorder verifies `FIXTURE_BASH` reaches the next provider request. |
| `message` role `bashExecution`, `entry-013` (`!!printf FIXTURE_EXCLUDED`) | Same shape, plus **`excludeFromContext: true`**; command/output remain persisted | **No**: `MSG:78-81` returns `undefined`, then `MSG:122` filters it out. The recorder verifies `FIXTURE_EXCLUDED` never reaches the following provider request. Persistence: `AS:3120-3176` (1.3.0), `AS:3149-3205` (1.4.0). |
| `custom_message`, `entry-011` | Top-level `customType`, **`content`**, `display`, `details` | **Yes**, projected as runtime role `custom`, then converted to a user message using only its content. `SM:162-192`; `MSG:57-66,88-95`. `display` does not gate model inclusion. The recorder checks its text reaches the provider. |
| `model_change`, `entry-001`, `entry-006` | `provider`, `modelId` | **No message**: settings metadata only. `SM:146-161` collects the model; `SM:162-192` returns no context message for this type. It can affect model selection, not prompt text. |
| `thinking_level_change`, `entry-002` | `thinkingLevel` | **No message**: settings metadata only. `SM:146-161` collects the thinking level; `SM:162-192` has no context-message case. It can affect request settings, not prompt text. |
| `context_edit`, `entry-020` | `targetId`, `replacement: {content: [...]}` | **Not as its own message.** It changes the target entry's projected content (or removes it if replacement is null). `SM:230-280`. Here it replaces `entry-019`'s assistant text. |
| `compaction`, `entry-021` | `summary`, `firstKeptEntryId`, `tokensBefore`, `details`, `fromHook`, `systemMessage` | **Yes, as a projection, not the raw control record**: saved system checkpoint plus runtime `compactionSummary`, converted to user summary text. `SM:162-192`; `MSG:48-55,103-109`. Latest-cut selection and retained tail: `SM:193-229`. `details` is not summary content. |
| `label`, `entry-024` | `targetId`, `label`; `parentId` is the current leaf | **No message**, but it **does become the leaf**, both on append and reload. `SM:1034-1046,815-820,732-753`; `SM:162-192` has no label-to-context case. |
| `session` header | Version, session ID, timestamp, cwd; no message | **No**: `SM:1107-1109` excludes the header from `getEntries`, which feeds context projection at `SM:1084-1089`. |

No other no-content message roles or control entry types occur in these two
recordings. `system`, `user`, `assistant`, and `toolResult` all have content; the
system message's string is empty and its prompt lives in Pi's `sections` metadata.
A `branch_summary` is not recorded: navigation explicitly disables summarization.

## `!!` in RPC mode

The recorder uses Pi's native RPC command, not a forged journal entry:

```json
{"type":"bash","command":"printf FIXTURE_EXCLUDED","excludeFromContext":true}
```

This is the RPC equivalent of `!!printf FIXTURE_EXCLUDED`. Interactive parsing
strips `!!` and sets the exclusion bit in
`dist/modes/interactive/interactive-mode.js:2688-2704` (1.3.0) and `:2647-2663`
(1.4.0). Its bash handler forwards that bit to `executeBash`/`recordBashResult`
at `:5869-5940` and `:5828-5899`, respectively. The RPC path forwards the same bit
in `dist/modes/rpc/rpc-mode.js:439-458` in both releases. Both executions persist
in the journal; only `!!` has `excludeFromContext: true` in these recordings.
`MSG:77-87,122` excludes the entire flagged entry, including command and output,
not merely its output. The normal `!` entry is converted to user text. The driver
checks both outcomes in a real captured request before abandoning that branch.

## Runner contract check

```sh
cargo test -p thalamus-harness-module --features test-support pi_fixtures_match_contract_part_counts -- --nocapture
```

Against the currently pinned runner contract **0.7.22**, the test checks fixed,
independent part counts for every content-bearing message: **15 per version**,
including string user content, the empty system string, two-part user/image and
tool/image content, and three-part assistant thinking/text/toolCall content.
Changing or removing tool-result `details` leaves its count at two.

The current `pi` profile refuses both raw `bashExecution` messages, since Pi has
not stored `/message/content` for them. The test pins the named error
`pi wrapped message content must be a string, array or text_ref` rather than
adding invented content. It also records the same refusal for every other raw
non-message record: **session header, model_change, thinking_level_change,
custom_message, context_edit, compaction, label**. Those refusal assertions describe the
current crate, not a promise that these records have no model-visible effect.
Update the bash case when the contract profile supports native `bashExecution`.

`entry-009` (JSONL line 10 in either version) is a real wrapped `toolResult` with
image data and nested `details`; `entry-012` and `entry-013` supply the distinct
included/excluded bash cases for codec implementations.

## Pi's current leaf, including non-message entries

The following definitions are identical in **both 1.3.0 and 1.4.0**, in the
npm package's `dist/core/session-manager.js` (the `SM` file above):

| Operation | Definition and source lines in each version |
| --- | --- |
| Load/reload | `_setSessionFile` reads the file and calls `_loadEntries` (`SM:665-690`), which calls `_buildIndex` (`SM:717-731`). `_buildIndex` resets `leafId` to null, skips only `type: "session"`, then sets `leafId = entry.id` for **each other entry in file order** (`SM:732-753`, assignment at `:741`). The last non-session entry wins, regardless of its type. |
| Append | `_appendEntry` pushes the entry, indexes it, **advances `leafId` to its ID**, then persists it (`SM:815-820`). `appendLabelChange` creates a label with `parentId: this.leafId` and calls `_appendEntry` (`SM:1029-1056`). A label advances the leaf immediately; it is not just an out-of-tree annotation. Other non-message entry types appended through the same helper can also be the leaf. |
| Branch switch | `branch(branchFromId)` checks only that the ID exists and changes **only the in-memory leaf pointer** (`SM:1155-1166`). `resetLeaf()` changes only that pointer to null (`SM:1167-1174`). Neither appends a record, rewrites the file, or saves the selection. A later append persists a child of that selected leaf (or a new root after reset). |
| Path selection | `buildSessionPath` (`SM:124-145`) returns an empty path for **explicit null** (`:127-129`). Otherwise it looks up the requested leaf and falls back to the last entry if that lookup is absent/invalid (`:130-136`), then walks `parentId` to the root and reverses the path (`:137-144`). Null is not the fallback case. |

Thus a **reload after a branch switch with no new entry loses that selection**:
it selects the last non-session record in the file, not the last message and not
the most recently selected in-memory branch. An explicit null leaf produces an
empty path in memory; it does not persist that selection across reloads.

Both recordings demonstrate this twice:

1. The first navigation selects `entry-005`; appending `entry-016` with
   `parentId: "entry-005"` makes the new branch durable while leaving the old
   entries in the file.
2. At the end, Pi appends the non-message `label` **`entry-024`**, targeting the
   last assistant `entry-023`. Its `parentId` is `entry-023`, and it is immediately
   the current leaf. The recorder navigates back to `entry-005` **without
   appending anything**, then reloads the same file via RPC `switch_session`.
   The leaf returns to **`entry-024`**, not `entry-005` or `entry-023`. The recorder
   asserts that neither switch nor reload added entries. `provenance.json` saves
   these observed IDs under `leaf_observations`, and the contract fixture test
   checks them. The JSONL remains exactly the Pi-written journal apart from the
   documented sanitization; no synthetic branch-selection record is inserted.
