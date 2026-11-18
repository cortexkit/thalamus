# OpenCode 2 attest reader samples, v1

Recorded from the committed runner implementation at
`cdd578fb77703a1a3a2f9b74c87f3fe28f0b641b`, using real OpenCode **2.3.0** on Linux
(`probes/opencode-linux/fetch.sh`; binary SHA-256
`2e0e4656521ca56e5ba16a00d48429958b8105b3fa6466710a4350e68759381f`) and the loopback
stand-in model. The installed host, live accounts and personal conversations were not
used. Every text is synthetic.

These are the runner's actual request and reply bytes as `dispatch` took and returned
them, not constructed reader mocks.

## Why these samples

An OpenCode 2 user row has neither `parts` nor `content`: the stored row is
`{id, type: "user", text, files?, skills?, metadata?, time}`. The model sees the text of
each skill attached to the row, then the row's own text (when not empty), then its
files, in that order. That is the list
`cortexkit_role_llm_runner::serializer_profile::opencode_v2_projected_content` returns
for the entry's `message`, and a `tag_read` answer's `part` is a zero-based index into
it. A reader resolves a citation by projecting `entry.message` and taking the unit at
`part`.

## Cases

One session holds all three rows. A later turn's tool call (key
`<message id>/call_probe`) was made by a request that showed each row's text under its
number, and each `tag_read` cites the number on the row's own text.

| Case | Row | `part` | Projected unit at `part` |
| --- | --- | --- | --- |
| `text-only` | text only | **0** | `{"type":"text","text":"ATTEST_TEXT_ONLY plain words."}` |
| `text-and-photo` | text plus a 1x1 PNG attached as a file | **0** | `{"type":"text","text":"ATTEST_WITH_PHOTO look at this photo."}` |
| `skill-then-text` | a skill carrying text, then the row's own text | **1** | `{"type":"text","text":"ATTEST_AFTER_SKILL the row's own words."}` |

In `skill-then-text` the unit at 0 is the skill's text,
`{"type":"text","text":"ATTEST_SKILL synthetic skill instructions."}`.

The recording test asserts each `part` above, that the projection's unit at that index
is the row's text, that the `tag_read` entry equals the `session.read` entry, and that
the message has no `parts` or `content` member.

## Files

For each case `<case>`:

| File | What it is |
| --- | --- |
| `<case>.tag-read.request.json` | `session.read {tag, call_key}`: the citation the call made |
| `<case>.tag-read.reply.json` | Its `{entry, part}` answer |
| `<case>.read.request.json` | `session.read {from_ordinal, limit: 1, include_display_facts: true}` for the same entry |
| `<case>.read.reply.json` | That page; its one message is the entry `tag_read` serves, display facts included |

Notes for readers:

- A plain `session.read` (and so `tag_read`) serves a photo in the default media mode:
  the file stands as a text placeholder,
  `{"type":"text","text":"[media not shown: kind=image ...]"}`, not the stored base64.
  The projection still lists it after the row's text, so the text stays part 0.
- The two rows the runner sent carry `metadata.cortexkit_delivery`, `sender`,
  `send_id`, `run` and `delivered_as`. The skill row was put on the server by import
  (below), so it has no `metadata` and none of those send facts.

### How the skill row was made

In OpenCode 2.3.0 a skill reaches a user row only through a prompt's `skills`
attachments (`{id, mention?}`): the server looks each id up in its skill registry and
stores `{id, name, text}`, where `text` is what the skill prepared for the model. A
module-launched server loads no external skills, so the only ids it can resolve are
OpenCode's built-in skills (`opencode` and `report` in OpenCode's source), whose text
is OpenCode's documentation or the recording machine's diagnostics. So the test puts the row on the real server through OpenCode's
own `POST /api/experimental/session/import`, with a synthetic skill
(`{"id":"attest-fixture","name":"attest-fixture","text":"ATTEST_SKILL ..."}`). The
server decodes it with its user-row schema and stores it, and the runner reads it back
from the server like any other row; the session is then started and adopted, and the
two other rows are sent by the runner as ordinary prompts.

## Personal data

The message, run, session and incarnation ids and timestamps are from the isolated test
session. No path, credential, device id, account id, user name, machine name, email
address or personal message is included. The recorder refuses a body holding a home or
temporary folder path or an email address before writing it. No field needed
post-recording scrubbing.

## Reproducing a new recording

On a networked Linux builder, from the committed source tree:

```sh
bash probes/opencode-linux/fetch.sh /tmp/oc2
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
THALAMUS_OC2_ATTEST_SAMPLES="$PWD/attest-new-recording" \
THALAMUS_OPENCODE2_BIN=/tmp/oc2/opencode \
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only \
  -E 'test(real_opencode2_attest_cites_user_rows_by_their_projected_part)'
```

The named test is
`runner::tests_opencode2_real::attest::real_opencode2_attest_cites_user_rows_by_their_projected_part`.
Ids, numbers and timestamps differ between recordings. Publish later recordings in a new
versioned folder rather than changing this sample set.

`SHA256SUMS` covers the twelve JSON files and this README, excluding itself. Verify
with `sha256sum -c SHA256SUMS` (Linux) or `shasum -a 256 -c SHA256SUMS` (macOS).
