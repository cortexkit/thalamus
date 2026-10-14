# Hook-cut fixtures

Three consecutive `/v1/messages` requests Claude Code 2.1.282 sent through the gateway
during a live compaction-hook probe (gateway ingress captures 13659, 13660 and 13661):

- `13659.json`: the last request before a `session.compact` hook cut the history.
- `13660.json`: the first request after the cut. The hook returned a boundary message
  followed by the transcript from the cut onward, and this is exactly that array.
- `13661.json`: the request after that.

The `messages` value of each file is the captured bytes, unchanged. Everything else is
reduced to what decoding needs: the model, a one-line system block naming a working
directory, `max_tokens` and `stream`. The real system prompt, tools and metadata were
dropped because nothing under test reads them.

What the captures show, and the tests rely on: the kept messages in 13660 are
byte-identical to their counterparts in 13659 except one. The message that was newest in
13659 (index 12) carried Claude Code's cache marker in block form, and comes back in
13660 (index 4) as a plain string. The probe's boundary text is its own; the tests replace
that one string with the gateway's boundary before sending.
