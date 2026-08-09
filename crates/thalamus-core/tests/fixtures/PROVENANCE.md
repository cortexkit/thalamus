# Fixture provenance

What these were recorded against, so a later reader can tell a calibrated fixture from a
stale one. Nothing in the test suite can detect the difference: a fixture encoding a rule
the provider has since changed keeps passing while describing a provider that no longer
exists.

All bodies here are trimmed extracts of real requests. Payload text inside blocks is
replaced with `(trimmed)`, but every field that decides the shape is untouched: roles,
block types and order, reasoning signatures, and tool ids.

## Verify the bytes that are vendored, not the body they came from

A trim can introduce a shape the original never had. Both merged-reasoning fixtures below
were first cut at a window boundary that left a `tool_result` whose `tool_use` fell outside
the window — an invalid request in its own right, carrying a verdict inherited from a body
that did not contain the defect. It went unnoticed until a later check refused the fixture
that was supposed to be the accepted one.

So a verdict recorded here belongs to the exact file in this directory. When re-trimming,
re-verify; do not carry the old verdict across.

## Recorded verdicts

Observed by replaying each file against the Anthropic Messages API with
`anthropic-version: 2023-06-01` and the beta set the harness sends (including
`interleaved-thinking-2025-05-14` and `redact-thinking-2026-02-12`), on 2026-08-08.

| file | verdict | verified as vendored |
|---|---|---|
| `orphaned_tool_result.json` | HTTP 400 — ``unexpected `tool_use_id` found in `tool_result` blocks … Each `tool_result` block must have a corresponding `tool_use`.`` | yes |
| `paired_tool_arcs.json` | HTTP 200 expected | not yet — see below |
| `merged_reasoning_refused.json` | HTTP 400 — ``​`thinking` or `redacted_thinking` blocks in the latest assistant message cannot be modified. These blocks must remain as they were in the original response.`` | not yet — see below |
| `merged_reasoning_accepted.json` | HTTP 200 expected | not yet — see below |

The three marked "not yet" carry verdicts observed on the untrimmed bodies they were cut
from. Given the trap described above, treat them as expected rather than established until
someone replays the vendored bytes themselves.

Re-verification has been attempted repeatedly and is blocked on quota rather than untried:
ten replays across several hours returned 429 for all three. The throttling is intermittent
rather than absolute -- one replay in that run did get through, which is how
`orphaned_tool_result.json` reached "yes" -- so the remaining three need only a quieter
window, not a different approach. Retry them one at a time rather than as a batch, since a
batch spends the window on whichever file happens to go first.

## How the merged-reasoning mechanism was isolated

A four-arm comparison on one body: as sent (400), minus the offending message (200), with
the same blocks merged into a single message (400, same error), and with a different
message removed instead (400, a different error). The third arm identified the mechanism —
the provider combines consecutive same-role messages into one turn, so merging reproduces
the shape without removing anything.

## What would make these wrong

They encode the provider's refusal criteria at one moment. The provider does not publish
those criteria, so there is no producer to compare against and no way to detect drift from
inside the suite. If a future reader suspects these have aged, the check is to replay each
file against the live API and confirm the verdicts still split the same way.
