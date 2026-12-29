# A provider's safety rules refused the answer

The reply to `run.status` after a turn that the provider's safety rules ended, one file per
agent program. The real programs ran it on Linux, each against a stand-in for its provider
that sent the provider's own refusal:

| File | Program | What the stand-in sent |
|---|---|---|
| `antigravity.run-status.reply.json` | Antigravity 1.6.1 | Gemini's `finishReason: SAFETY` |
| `claude-code.run-status.reply.json` | Claude Code 2.1.358 | `stop_reason: refusal` with the category `bio` |
| `opencode2.run-status.reply.json` | OpenCode 2.6.7 | HTTP 400 with the code `cyber_policy` |
| `pi.run-status.reply.json` | Pi 1.12.0 | `stop_reason: refusal` with the category `bio` |

What a reader can rely on in all four:

- `state` is `error`, and `error.class` is `permanent`: the same request gets the same refusal.
- `error.provider_code` is `content_filter`. `provider_detail_code` has the provider's or the
  program's own word and differs.
- `error.detail.causes[0].code` is `content_refused`. `values.about` is `biology`, `security`
  or `other`.
- `error.message` is written for people.

`finish` is `content_filter` or `error`, by what the program reports, so it doesn't tell a
safety refusal from another error. `started` says whether the model had begun to answer.
