# Claude Code steer frames v1

Captured with real Claude Code 2.1.331 on Linux and Thalamus build `b69d95b7af9132d9ba754e3b9903c4dc42f29e7b`,
using a loopback model and synthetic messages. Each steer landed as a separate
message in the same running turn.

- `steer-N/read-entry.json`: the `session.read` entry with `include_display_facts: true`.
- `steer-N/stored-message.json`: the same entry's native `message` as served,
a `role: system` message that retains Claude Code's wrapper.
- `head.txt`: the 52 UTF-8 bytes before the words, including its newline.
- `tail.txt`: the 232 UTF-8 bytes after the words, starting with two newlines.
- `SHA256SUMS`: SHA-256 digests of all the other files in this directory.

The steers, in order, contain one line, multiple lines with a blank line,
non-ASCII text, a copy of the opening line, a copy of the closing paragraph,
and slash-prefixed words. The host's command guard is not present in the
served message. No fields were removed from the read entries.

To record a fresh set, run the ignored `real_claude_code_records_steer_frame_samples`
test with `THALAMUS_STEER_SAMPLES` pointing at an empty directory and
`THALAMUS_STEER_SAMPLES_BUILD_COMMIT` set to the full build commit.
