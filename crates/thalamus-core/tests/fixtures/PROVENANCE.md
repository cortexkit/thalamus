# Fixture provenance

What these were recorded against, so a later reader can tell a calibrated fixture from a
stale one. Nothing in the test suite can detect the difference: a fixture encoding a rule
the provider has since changed keeps passing while describing a provider that no longer
exists.

All bodies here are trimmed extracts of real requests or discriminating variants built
from those shapes. Payload text inside blocks is replaced with `(trimmed)`, but every field
that decides the shape is untouched: roles, block types and order, reasoning signatures,
and tool ids.

The two `native_in_array_scope` fixtures preserve newer Claude Code shapes observed on
2026-09-11: the top-level system blocks carry no directory while a `role=system` message
inside `messages` does, with its content represented once as text blocks and once as a
string. `legacy_top_level_scope` preserves the older top-level placement. The conflicting,
spoofed, and subagent fixtures are privacy-safe variants of those wire shapes that pin
ambiguity, trust-boundary, and parent/subagent behavior.

## Verify the bytes that are vendored, not the body they came from

A trim can introduce a shape the original never had. Both merged-reasoning fixtures below
were first cut at a window boundary that left a `tool_result` whose `tool_use` fell outside
the window — an invalid request in its own right, carrying a verdict inherited from a body
that did not contain the defect. It went unnoticed until a later check refused the fixture
that was supposed to be the accepted one.

So a verdict recorded here belongs to the exact file in this directory. When re-trimming,
re-verify; do not carry the old verdict across.

## Replay these the way the harness sends them, or the answer is about a different API

A replay is only evidence if it reproduces the conditions the verdict was recorded under.
Three request properties silently change the answer, and each one makes a refused body come
back `200` — the direction that reads as "the fixture is wrong" rather than "the probe is":

- **`model`.** Use the model the body was captured from (`claude-opus-5` for these). A
  different model does not enforce the same reasoning rules.
- **`thinking`.** Send the mode the body carried (`{"type":"adaptive"}` here). Without a
  thinking config the reasoning blocks are not validated at all.
- **`system`.** Include a Claude Code identity block. OAuth-authed traffic without one draws
  a `429` that carries no `ratelimit-*` headers — shape enforcement wearing the appearance
  of a quota limit, which is how this was misread as "blocked on quota" for several hours.

The control that settles it: replace every `signature` with the string `GARBAGE`. Under the
right conditions that is refused; if it comes back `200`, the request is not exercising
reasoning validation and no verdict from that run means anything.

## Recorded verdicts

Observed on 2026-08-09 by replaying each file against the Anthropic Messages API with
`anthropic-version: 2023-06-01`, beta `oauth-2025-04-20,interleaved-thinking-2025-05-14`,
model `claude-opus-5`, and `thinking: {"type":"adaptive"}`. All four verdicts belong to the
exact bytes in this directory.

| file | verdict | verified as vendored |
|---|---|---|
| `orphaned_tool_result.json` | HTTP 400 — ``messages.0.content.2: unexpected `tool_use_id` found in `tool_result` blocks … Each `tool_result` block must have a corresponding `tool_use`.`` | yes |
| `paired_tool_arcs.json` | HTTP 200 | yes |
| `merged_reasoning_refused.json` | HTTP 400 — ``messages.1.content.3: `thinking` or `redacted_thinking` blocks in the latest assistant message cannot be modified. These blocks must remain as they were in the original response.`` | yes |
| `merged_reasoning_accepted.json` | HTTP 200 | yes |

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
