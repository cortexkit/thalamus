# session-export-v1

What Thalamus's runners write and answer for `session.export {session_ref}`, the op
Prefrontal core calls to move a head it holds into Broca. Recorded from real hosts with
a loopback stand-in model:

- `opencode2/`: module `thalamus-harness`, OpenCode 2.2.3, by
  `runner::export::tests_opencode2_real::real_opencode2_head_exports_for_broca`;
- `pi/`: module `thalamus-pi`, Pi 1.5.0, by
  `pi_head::open::tests::export::real_pi_head_exports_for_broca`.

Both tests record with `THALAMUS_RECORD_DIR` set to this folder (relative to the
repository root).

| File | What it is |
|---|---|
| `opencode2/export.json` | OpenCode 2's own export of the session (`GET /api/experimental/session/{id}/export`, its `data` member byte for byte): `{info, messages}` |
| `opencode2/export.sends.json` | its side file |
| `opencode2/reply.json` | the answer: `{path, sha256, messages, newest_mid, tag_floor}` |
| `pi/export.jsonl` | a copy of the Pi head's journal, up to its last complete line |
| `pi/export.sends.json` | its side file |
| `pi/reply.json` | the answer: `{path, sha256, bytes, newest_mid, tag_floor}` |

Each session ran the same story, with Magic Context (a scripted stand-in) as its
compaction provider, so its requests showed part numbers:

1. the owner's first turn (`send_id` `first`), whose model called `bash`;
2. a plan sender's reminder (`ride`) riding that call's result;
3. the owner's steer into a running turn (`steer`): the first turn on OpenCode 2, the
   `held` turn on Pi;
4. the owner's second turn (`second`), with `client_message_id` `cmid-2` (on OpenCode 2
   also speaking for agent `agent-7`);
5. a plan sender's `note` template, `NOTE 3`, starting a run of its own (`note-3`),
   marked `notice`;
6. one more owner turn (`busy` on OpenCode 2, `held` on Pi), while which the export
   was refused `session_busy`.

A send left waiting for a tool result refused the export `session_not_held` before it
was answered: on OpenCode 2 it was withdrawn and has no row; on Pi it is the `ride`
send, which went out with the first turn.

The side file is a JSON array, one row per send, oldest first. A send that wrote a
message is listed by `mid`, a send that rode a tool result by the carrying call's
`call_key` with the `text` it carried. Rows carry `send_id` (the caller's id), `sender`
(the sending module's id), `client_message_id` and `marks` when the send had them,
`template` for a send rendered from a plan template, and `delivered_as`: `queue`,
`steer`, `idle_start` or `tool_result`.

Changed from what the runner wrote, so the sample holds no machine's paths: each test's
scratch folder is written as `/scratch` and the repository's folder as `/repo` (Pi's
system entry names its documentation there). `path` in each reply names the file as it
would sit in Broca's import folder under a data home of `/data`, and `sha256` (and Pi's
`bytes`) are taken over the files as recorded here, so each reply checks against its
file.

`SHA256SUMS` lists every file except itself.
