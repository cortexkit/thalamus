# Fixture provenance

What these were recorded against, so a later reader can tell a calibrated fixture from a
stale one. Nothing in the test suite can detect the difference: a fixture encoding a rule
the provider has since changed keeps passing while describing a provider that no longer
exists.

## merged_reasoning_refused.json / merged_reasoning_accepted.json

Trimmed extracts of two real request bodies from one conversation, sent minutes apart, with
the verdicts observed by replaying each body against the live API using the exact headers
the harness had sent.

| | verdict |
|---|---|
| `merged_reasoning_refused.json` | HTTP 400 — ``​`thinking` or `redacted_thinking` blocks in the latest assistant message cannot be modified. These blocks must remain as they were in the original response.`` |
| `merged_reasoning_accepted.json` | HTTP 200 |

Recorded 2026-08-08 against the Anthropic Messages API, `anthropic-version: 2023-06-01`,
with the beta set the harness sends (including `interleaved-thinking-2025-05-14` and
`redact-thinking-2026-02-12`).

The refusal was isolated to one message by a four-arm comparison on the same body: as sent
(400), minus the offending message (200), with the same blocks merged into a single message
(400, same error), and with a different message removed instead (400, a different error).
The third arm is what identified the mechanism — the provider combines consecutive
same-role messages into one turn, so merging reproduces the shape without removing
anything.

Both files are trimmed to a six-message window around the seam and carry a placeholder
system block. The reasoning blocks retain their original signatures, and the surrounding
tool arcs are intact, because both are load-bearing for the shape under test.

### What would make them wrong

They encode the provider's refusal criteria at one moment. The provider does not publish
those criteria, so there is no producer to compare against and no way to detect drift from
inside the suite. If a future reader suspects these have aged, the check is to replay both
bodies against the live API again and confirm the verdicts still split the same way.
