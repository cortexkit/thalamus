# thalamus-harness-install-v1.4

What is added to `thalamus-harness-install-v1.2`: the rows of a person's own OpenCode, for an
app that offers to use it. This folder has only the new cases. The cases of v1.2 stay as they
are, and its README says how all of them are recorded. A
row has the same JSON members as in v1.2, and `state` the same values. What is new is
`source: "person"` on an `opencode` row, which v1.2 said never happens.

CortexKit finds an OpenCode 2 (2.3.2 or later) that the person installed. It starts and
downloads nothing until OpenCode is needed: by a chat or an import in it, by an OpenCode Zen
key in the vault, or by `harness.install`. It then downloads the four sign-in plugins, never
a second OpenCode, and from then on lists OpenCode's models.

| Case (in order) | Method | Reply |
|---|---|---|
| `opencode-own-found` | `harness.status` | OpenCode 2.6.7 can run and isn't used yet: `not_installed`, with `source`, `path`, `version` and `label` of the person's copy. `download_bytes` is the size of the plugins alone. |
| `opencode-own-install` | `harness.install` | Starts the download of the plugins. |
| `opencode-own-installing` | `harness.status` | The first package has arrived in part. |
| `opencode-own-ready` | `harness.status` | CortexKit uses the person's copy. `version` is the same as before the install. |
| `opencode-own-remove` | `harness.remove` | The plugins are gone, and the person's copy stays: the row is that of `opencode-own-found` again. |
| `opencode-1-only` | `harness.status` | The computer has only an OpenCode 1: `needs_update`, with the sentence for the person in `reason`. `can_install` and `download_bytes` are about a copy of CortexKit's own. |

A chat that is sent while the plugins are being downloaded waits for them for up to a minute.
A download that fails leaves a `failed` row with its `reason_code`, and is tried again.

An import from OpenCode is refused with `harness_broken` when only an OpenCode 1 is there, and
its message says what to do first. An app shouldn't offer an install for that refusal.

The test's file is called `opencode.exe` on Linux too, because it searches with the file names
of Windows. That keeps the folders of the computer that runs it out of the search.

## Verify or record

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib harness_management_install_v1_4_vectors_match_recorded_wire_bodies
(cd crates/thalamus-harness-module/test-vectors/thalamus-harness-install-v1.4 && sha256sum -c SHA256SUMS)
```

`THALAMUS_HARNESS_OWN_OPENCODE_VECTOR_OUTPUT` names a new folder to record into. Don't write
over this set.
