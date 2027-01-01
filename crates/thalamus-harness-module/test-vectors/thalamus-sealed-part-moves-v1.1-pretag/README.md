# Moves of sealed parts, before the contract's release

The requests and answers of `agent_data.*` when a chat with sealed older messages moves to another
computer, as this module sends and takes them. The chat's session is one reference
(`pi-session`), and the part that holds its older messages is another (`thalamus-sealed-part`,
whose `ref` is the part's `locator`).

New in v1.1: `prepare` names the sealed part's format `broca-sessions/23` instead of `/26`. That is
the newest format that the module itself writes; what it reads goes further.

They follow agent-data 0.5.3 and the runner contract 0.10.78, section 9.31.7, neither of which is
published yet. A later folder replaces this one when they are; the files here don't change.

| Files | What they show |
|---|---|
| `move-*` | One whole move, in the order of its calls. `prepare`, `export` and `release` go to the computer that the chat leaves, `diverged`, `import` and `activate` to the other one. |
| `missing-key-*` | `import` on a computer that lacks a storage key of the part. Nothing was written. |
| `part-differs-*` | `import` where the receiver has other files under the names that arrive. |

A `-request` file is the whole body of a call. A `-reply` file is the body of its answer: `result`,
or the refusal itself with its `code`.

All identities are made up. Names, digests and offsets that differ from run to run have fixed
stand-ins: `aaaa…` is the live session, `…b0` the part's container, the digests that end in `e3` and
`e4` are those of the two streams, and every `endOffset` is 4096.

`SHA256SUMS` lists the digest of every file. The tests in
`src/runner/harness_move/tests/sealed_carried.rs` compare what the module does with these files.
They write new ones into the folder that `THALAMUS_SEALED_PART_SAMPLES_DIR` names.
