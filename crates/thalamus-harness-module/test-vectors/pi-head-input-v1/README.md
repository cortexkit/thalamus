# Pi head input samples, version 1

Recorded on Linux from Thalamus commit `f744f496e77d70be9566db791535ddd3ab7b111a`.
Production code is unchanged from that commit: this change adds only the recorder
(`runner::tests_pi_head_input`) and these vectors. Each file is one scratch Pi
session's `session.head` reply body, pretty-printed from the exact dispatch bytes,
with the three sessions on one runner driven by the RPC stand-in (`FakePi`). They
use no installed session, real account, or live model service, and hold no personal
data: fixed incarnations, a fixed clock, and scratch model names. `SHA256SUMS` covers
the three bodies and this README.

| File | Pi's input facts for the session's model | `input` member |
|---|---|---|
| `pi-image-session-head.json` | `["text", "image"]` (`vision-model`) | `attachments: yes`, Pi's modalities, the five image MIME types |
| `pi-text-session-head.json` | `["text"]` (`text-model`) | `attachments: no`, `modalities: ["text"]`, `mime_types: []` |
| `pi-unknown-session-head.json` | unlisted (`mystery-model`) | `attachments: unknown`, with no `modalities` or `mime_types` |

The `model` member names the session's model; the `sender` member is the owner's
grant. Nothing else in the bodies varies with the input facts.

What changed from before: commit `2b8536ac` ("respect Pi model input restrictions")
made `session.head` take a Pi model's input facts from Pi itself. Before it, the
head always served the five image MIME types and hardcoded the modalities, so the
same text-only session's head read:

```json
"input": {
  "attachments": "no",
  "mime_types": ["image/png", "image/jpeg", "image/jpg", "image/gif", "image/webp"],
  "modalities": ["text"]
}
```

claiming image types a text-only model cannot take. That shape is derived exactly
from the pre-`2b8536ac` `PiHeadHost::model_input`, and the older
`host-retry-waits-v1/pi-session-head.json`, recorded from a real hosted Pi before
that commit, still shows it. A model Pi lists nothing for likewise read
`attachments: unknown` with the same five MIME types and no `modalities`, where it
now reads just `attachments: unknown`. The image case is byte-identical before and
after when Pi lists exactly `["text", "image"]`, which the old code hardcoded for
any image model; the new code serves whatever list Pi gives.
