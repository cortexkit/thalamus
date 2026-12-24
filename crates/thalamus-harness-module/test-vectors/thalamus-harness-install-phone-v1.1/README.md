# thalamus-harness-install-phone-v1.1

What changed since v1: `sign_ins` of the `opencode` row is an empty list. An OpenCode Zen key
no longer needs OpenCode, because CortexKit offers no model that runs on it there.

What a paired phone gets when it asks a computer for its agent programs. Recorded on Linux
x86-64 from Thalamus's real `harness.status`, `harness.install` and `harness.remove` wire
handlers, on a route with the stamps of a phone that proved it runs the released app
(`principal` `reserved:callosum`, harness `fed-phone:<fingerprint>`, `peer_build:
"production"`).

Each case has a `.params.json` request and a `.reply.json` body: `{"result": ...}` for a
RESPONSE frame, `{"code": ..., "message": ...}` for an ERROR frame. The bodies are the same as
a program on the computer gets. The folder `thalamus-harness-install-v1.2` beside this one shows a
program's row in every state: not installed, installing, installed, failed.

| Case | What it shows |
|---|---|
| `status` | Every program's row. `can_install` says whether the computer can install it, `download_bytes` how much it downloads. |
| `install` | The person confirmed. The reply comes at once with `state: "installing"`; ask `harness.status` how far it is. |
| `install-again` | The same request once more while it runs: the same install, no second download. The person is asked again unless the computer's safety level lets a tap on the phone count. |
| `install-declined` | The person said no (`operator_declined`). Nothing was started. |
| `install-unconfirmed` | The question couldn't be answered, here because it ran out of time (`operator_presence_unavailable`, with the reason in `detail`). Nothing was started. |
| `remove-refused` | A phone can't remove a program (`caller_forbidden`). |

A paired phone without the proof, a paired computer and a paired app get `caller_forbidden`
for all three operations.

The answer to the question is the daemon's. In these files the recorder plays the daemon, so
the `message` texts of `install-declined` and `install-unconfirmed` are examples. Go by `code`.

Check the files with `sha256sum -c SHA256SUMS`. To record them again, run the test
`a_paired_phone_reads_the_status_and_installs_once_the_person_confirms` with
`THALAMUS_HARNESS_INSTALL_PHONE_VECTOR_OUTPUT` set to a folder that doesn't exist yet.
