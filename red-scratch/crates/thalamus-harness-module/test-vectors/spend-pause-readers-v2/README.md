# Spend-pause reader samples, version 2

Version 1 had `awaits` in `run-result.json`. The contract allows `awaits` on `run.result`
only once a run has ended (§6.1.1), so it is gone there; the other three bodies are
unchanged.

These bodies use `llm-runner` 0.10.69. When the spending owner cannot yet approve
the next model request, the run stays open with reason `spend_limit`. All four
projections carry the same limit and approval card. The card field is absent if
the denial names no card.

- `run-status.json`: reply body for `run.status`.
- `run-result.json`: reply body for `run.result`.
- `run-paused.json`: `event` member of a `session.subscribe` control frame.
- `session-head.json`: reply body for `session.head`; the limit is alongside
  `last_run_state`, not inside it.

The examples come from a stand-in run in the reader projection test, with
generated identifiers replaced consistently. Verify the JSON files with
`shasum -a 256 -c SHA256SUMS` from this directory.
