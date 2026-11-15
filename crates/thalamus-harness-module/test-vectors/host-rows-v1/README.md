# Coded host parts on continuation and interruption rows

These samples were recorded from the runner's serializers on Linux using isolated
host homes and a loopback stand-in model. No personal prompt, live account or installed
host was used. The recorder replaces its scratch and repository paths, the environment's
user name in paths, and the environment's host name before writing. The complete folder
is scanned for personal paths, user names, email addresses and machine names.

## OpenCode 2.2.3

`opencode2-entries.json` is the `session.entries` result for the three coded rows,
served to a provider declaring `compaction-host-parts/v1`. The companion
`opencode2-entries-legacy.json` is the same typed page passed through the production
legacy projection and serialized again. Its only difference is the absent host facts;
all message ids, part digests, entry checksums and head fields are identical. A separate
route test checks that an undeclaring provider receives these legacy bytes, including
before this process has sent Setup.

Each `continued_after_*-notice.json` is the actual `compaction.notice` params recorded
by the declaring stand-in provider. A notice can carry neighboring rows too. For each
code, `*-read.json`, `*-display.json` and `*-tag-read.json` are actual `session.read`,
display-row and numbered-part answers from the same session. They decode with
llm-runner 0.8.48's contract types. The read and compaction part key is `text`; the
native synthetic display row calls its single text block `0`.

| Code | How the sampled row was produced |
| --- | --- |
| `continued_after_interruption` | Produced by the real host on a compaction-managed runner session. The stand-in model sent an assistant text chunk and closed its OpenAI Chat SSE response without a finish chunk. The host wrote this row and retried while the original run was still active; the retry request was answered under that run's id. The runner still recorded the run as a permanent `provider.invalid-output` error although the retried reply succeeded. |
| `continued_after_output_limit` | Produced by the real host when the stand-in model ended an answer with `length`. This recording had no runner output cap; a separate real-host test uses a cap of three tokens and confirms the host still stores the row before the module refuses the continuation, with only one upstream request. |
| `continued_after_restart` | Written through the host's own `synthetic` route by the test, never yet observed on a runner session. Killing the server after output began and waiting for its replacement produced no restart row in the observation. |

No runner send wrote these three row ids. A user row of the same words, a runner-delivered
synthetic row of those words, and any other synthetic text are not coded by this rule.
Provider declarations change no model request body bytes in the real-host comparison.

## Claude Code 2.1.318

`claude-code-entries.json` and `claude-code-notice.json` are an actual declaring
provider's page and notice params from the real CLI, not a constructed journal sample.
A model request was held, the run was cancelled, and the next turn merged the stopped
prompt, Claude Code's interrupt marker and the person's later text. Both reads and
compaction identify the marker at part `1`, with code `interrupted`; parts `0` and `2`
remain the person's words. The journal also recognizes the standalone marker without
a trailing line feed. Tests cover that form and `interrupted_for_tool_use` from the same
journal source. The real recording did not produce a tool-use interrupt.

Only the two interrupt codes enter compaction. Image notes remain read host facts but
are not compaction host parts: they stand for an attachment a summary must keep, and
an image-only message must still count as a turn. A longer typed block containing a
marker is not marked. Comparing the declaring and undeclaring CLI fixtures preserves
all raw request body bytes except the isolated homes' independently generated device
id, which the comparison replaces with one fixed value.

`SHA256SUMS` covers every file above and this README, excluding itself. Verify it with
`sha256sum -c SHA256SUMS` or `shasum -a 256 -c SHA256SUMS`. This folder is immutable
once published; later recordings belong in a new versioned folder.
