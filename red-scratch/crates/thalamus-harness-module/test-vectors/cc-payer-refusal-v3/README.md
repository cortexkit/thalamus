# Claude Code refusal and retry payer sample

Captured with real Claude Code 2.1.331 on Linux, Thalamus build `afdbc10a7d44f4c49000beec0e2438b6d353da89`,
and a loopback Anthropic stand-in (no signed-in account or real usage).

- Refused request: `payer_record.seq = 1`, `req_sample_refused` (`stop_reason: refusal`).
- Answered retry: `payer_record.seq = 2`, `req_sample_retry` (`stop_reason: end_turn`).

Both requests appear in `claude-session/config/projects/-scratch-project-r/77cbfee8-116b-4f0c-bb5c-0de8a6010682.jsonl`. The refusal row joins
to assistant message `msg_sample_refused` with `requestId: req_sample_refused`; the retry
row joins to assistant message `msg_sample_retry` with `requestId: req_sample_retry`.
Both are `main` payer rows. The refusal row's `outcome: completed` means the
response was delivered in full, not that the model answered the prompt.
By contract, these rows have NULL `usage_json`: Astrocyte gets
their usage from the matching assistant entry, joining by request id.

The capture replaces `machineID` and `userID` with 64 zeroes in `.claude.json`,
omits startup backups, and normalizes scratch paths in the journal and
`claude-session/roots.json` to `/scratch`. To replay elsewhere, point a working
copy of that roots entry at the copied config tree.
`payer-rows.json` contains the session declaration and its two payer records,
with every database column (including `usage_json` as stored text). Verify the
capture with `sha256sum -c SHA256SUMS` from this directory.
