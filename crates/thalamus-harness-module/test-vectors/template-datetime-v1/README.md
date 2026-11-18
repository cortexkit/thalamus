# Datetime template reader samples v1

These are recorded runner replies from OpenCode 2.3.0, hosted Pi 1.5.2 and
Claude Code 2.1.326, each talking to a local stand-in model. The `role.describe`
replies advertise `template_datetime` on all three hosts. The OpenCode 2
`session.read` reply is a one-message page with display facts: the stored notice
is marked `notice: true` and its text is exactly `Now: Wed 18 Nov 22:52Z`.

The plan granted the sender template `clock_notice`, with text `Now: {now}` and
slot `now: {"type":"datetime","format":"utc_minute"}`. The sender passed
`1795042320` as `now` and used `idle_start`. The page's message timestamps are
recording times, not the Unix seconds supplied to the slot.

| File | Operation |
|---|---|
| `role-describe-opencode2.json` | OpenCode 2 `role.describe` |
| `role-describe-pi.json` | Hosted Pi `role.describe` |
| `role-describe-claude-code.json` | Claude Code `role.describe` |
| `session-read-opencode2.json` | OpenCode 2 `session.read`, `limit: 1`, `include_display_facts: true` |

To record again, set up the three pinned real hosts. Build `ck-thalamus-harness`
with `--features test-support` and point `THALAMUS_TEST_HOLDER_IMAGE` at that
binary so the tests can launch the host holder. Run the three
`sends_a_datetime_notice` tests from a clean commit with
`THALAMUS_TEMPLATE_DATETIME_RECORD_DIR` pointing to a scratch folder. Use a new
sample version if publishing a new recording: the generated IDs and times are
expected to change. Verify this version with `sha256sum -c SHA256SUMS` from this
folder.
