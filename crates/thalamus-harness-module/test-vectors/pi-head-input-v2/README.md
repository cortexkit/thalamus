# Pi head samples, version 2

Three `session.head` reply bodies of scratch Pi sessions, one for each kind of input facts that Pi
can give about a model.

| File | Pi's input facts for the session's model | `input` member |
|---|---|---|
| `pi-image-session-head.json` | `["text", "image"]` (`vision-model`) | `attachments: yes`, Pi's modalities, the five image MIME types |
| `pi-text-session-head.json` | `["text"]` (`text-model`) | `attachments: no`, `modalities: ["text"]`, `mime_types: []` |
| `pi-unknown-session-head.json` | unlisted (`mystery-model`) | `attachments: unknown`, with no `modalities` or `mime_types` |

New since version 1, on every Pi chat:

- `retention_policy` and `retention_state`, as the other harnesses serve them: a Pi chat's owner can
  now say how long the chat is kept, and end it.
- `service_tier`, the speed the chat runs at.

The `model` member names the session's model; the `sender` member is the owner's grant. Nothing else
in the bodies varies with the input facts.

The sessions run on one runner whose Pi is a stand-in for its RPC, with fixed incarnations, a fixed
clock and scratch model names, so a new recording has the same bytes. `SHA256SUMS` covers the bodies
and this README. To record again, on Linux:

```sh
THALAMUS_RECORD_PI_HEAD_INPUT_DIR=target/pi-head-input \
  cargo test --locked -p thalamus-harness-module --features test-support --lib pi_head_input
```
