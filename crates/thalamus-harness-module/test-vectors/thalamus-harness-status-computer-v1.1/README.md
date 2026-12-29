# thalamus-harness-status-computer-v1.1

What changed since v1: `path` starts with `~` in a home folder.

What the app on a paired computer gets when it asks another computer for its chat programs.
Recorded on Linux x86-64 from Thalamus's real wire handlers, on a route with the stamps of a
paired computer (`principal` `reserved:callosum`, harness `fed-app:<fingerprint>` with 32
lowercase hex digits, no `peer_build`). Everything in it is made up.

Each case has a `.params.json` request and a `.reply.json` body: `{"result": ...}` for a
RESPONSE frame, `{"code": ..., "message": ...}` for an ERROR frame.

| Case | What it shows |
|---|---|
| `status` | `harness.status` with one row per program. Claude Code is ready, Antigravity is there but doesn't start (`failed`, with `reason_code` and `causes`), OpenCode and Pi are missing (`not_installed`). |
| `install-refused` | A computer can't install a program (`caller_forbidden`). |
| `remove-refused` | Nor remove one. |
| `choose-folder-refused` | Nor choose the folder of a restored chat (`agent_streams.choose_folder`). |
| `restore-refused` | Nor bring chats back (`agent_streams.restore`). |

The rows are the ones that the computer's own apps get, but `path` and `reason` have `~` instead
of the home folder, whose name is that of the person's account on that computer. A phone gets the
same. The rest of a path stays, so that an app notices when the person's own program is another
one than it asked them about. `can_install` says what the computer itself could do; an app on another computer
can't use it.

Thalamus 0.1.4 and older refuse a computer `harness.status`, too, with `caller_forbidden`. From
0.1.5 on it is answered.

Check the files with `sha256sum -c SHA256SUMS`. To record them again, run the test
`a_paired_computer_only_reads_the_status` with `THALAMUS_HARNESS_STATUS_COMPUTER_VECTOR_OUTPUT`
set to a folder that doesn't exist yet.
