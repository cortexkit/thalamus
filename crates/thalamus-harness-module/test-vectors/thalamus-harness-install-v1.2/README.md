# thalamus-harness-install-v1.2

What changed since `thalamus-harness-install-v1.1`, which stays as it was. A reader of v1.1
can read these bodies:

- `can_install`, on every row: whether the current version list has a version for this
  computer that CortexKit can install. It is `false` on every row while there is no current
  list, for a harness without managed installs (Pi), and where the list names only versions
  this build is too old for. A row can be `ready` and have it `false`.
- OpenCode can be installed and removed like Claude Code and Antigravity. Its row takes the
  states, counts and members that theirs have. A person's own OpenCode is never found, so
  `source` is `thalamus`, or `config` where the deployment file names a program.
- An OpenCode install downloads the program and the packages of its four sign-in plugins.
  `download_bytes`, `received_bytes` and `total_bytes` count all of them together, and
  `total_bytes` is there from the first reply on.
- `update_available` is also `true` when only the plugins are newer. `version` then stays the
  same before and after the update.

New cases: all `opencode-` ones, and `status-no-list`.

Management replies for Desktop and `ck setup`, recorded on Linux x86-64 from
Thalamus's real `harness.status`, `harness.install` and `harness.remove` wire handlers.
Each case has a `.params.json` request and a `.reply.json` body: `{"result": ...}`
for a RESPONSE frame or `{"code": ..., "message": ...}` for an ERROR frame.
The recorder sends the requests over the module control connection as a direct
operator, the caller that a person's own tools are, and approves confirmation when asked. These files omit frame headers and
the intervening confirmation exchange. The recorder pretty-prints JSON and maps
the test's temporary directory to `/fixture`, including inside messages. The
other reply values and omissions are unchanged.

The list reader verifies synthetic envelopes using its existing public test
signer and test root. Artifact requests go only to a loopback test server. Probe
executables are fixture scripts, install records and configuration live in
temporary directories, and no real host, user's installation or setting, or
live signing key is used.

## Status and explicit paths

| Case | Method | Reply |
|---|---|---|
| `status-not-installed` | `harness.status` | No candidate for any of the four harnesses. |
| `status-ready` | `harness.status` | Ready private Claude Code, personal Antigravity, and a Pi that is configured without a program for the module to start. |
| `status-no-list` | `harness.status` | The version list has expired: nothing can be installed. |
| `explicit-missing` | `harness.status` | The configured Claude Code executable does not exist. |
| `explicit-not-a-file` | `harness.status` | The configured executable path is a directory. |
| `explicit-probe-failed` | `harness.status` | The configured executable exists but its version probe fails. |
| `explicit-known-broken` | `harness.status` | The probe works, but the verified list labels the version `known_broken`. |

## One install, a join, and a retry

Claude Code starts with a known-broken personal copy. The first server response
is held before headers, then held again after sending half of a four-byte body.
The completed body fails the artifact digest check. The retry gets HTTP 503
before it receives artifact bytes. A job's failure is a status row, not an ERROR
reply to `harness.install`.

| Case (in order) | Method | Reply |
|---|---|---|
| `download-start` | `harness.install` | Starts a job, with `received_bytes: 0` and no `total_bytes`. |
| `download-before-headers` | `harness.status` | Polls the job while response headers are still held. |
| `download-joined` | `harness.install` | Returns the same running job row, without starting another transfer. |
| `download-in-progress` | `harness.status` | Polls at `received_bytes: 2` of `total_bytes: 4`. |
| `download-failed` | `harness.status` | The digest mismatch leaves a `failed` row with the last counts and the path and label of the known-broken personal copy. |
| `download-failed-poll` | `harness.status` | Another poll sees the same failure. |
| `download-retry` | `harness.install` | Starts a new job, clearing the failure and resetting the counts. |
| `download-failed-before-transfer` | `harness.status` | The retry fails with zero bytes and no `total_bytes`. |
| `download-too-long-start` | `harness.install` | Starts another job. |
| `download-too-long` | `harness.status` | The response announces five bytes and the list says four, so it is refused before its body: `checksum_mismatch`. |

## OpenCode and its sign-in plugins

The list names one program of 129,000,000 bytes and eight packages of 2,000,000 bytes each,
some of them for several plugins. The test server sends smaller files than that. In the first run the
program is one of the listed digest and the second download is held after 100 bytes, then
goes on with a wrong file. The second run ends well, and the third installs the same program
with newer plugins.

| Case (in order) | Method | Reply |
|---|---|---|
| `opencode-before` | `harness.status` | `not_installed`, with `can_install` and the size of all downloads. |
| `opencode-install` | `harness.install` | Starts a job, with `received_bytes: 0` of all bytes. |
| `opencode-in-progress` | `harness.status` | The program is there and a part of the first package. |
| `opencode-failed` | `harness.status` | The package isn't the listed one: `checksum_mismatch`. |
| `opencode-ready` | `harness.status` | Installed, in a folder named after the version and the set of plugins. |
| `opencode-install-kept` | `harness.install` | Nothing newer is listed, so the installed copy is the answer. |
| `opencode-update-available` | `harness.status` | A newer list has the same version with newer plugins. |
| `opencode-update` | `harness.install` | Starts the update. The installed copy stays usable. |
| `opencode-remove` | `harness.remove` | Removes the new copy and the one before it. |
| `opencode-refusal-update-required` | `harness.install` | The list names only an OpenCode this build doesn't know. |
| `opencode-too-new` | `harness.status` | The same list: OpenCode has `can_install: false`, the others don't. |

## Failed rows

| Case | Method | Reply |
|---|---|---|
| `failed-disk-full` | `harness.status` | The last job ended with a full disk. The test sets the job's outcome to the error a real download into `/dev/full` returned. |
| `failed-unsafe-path` | `harness.status` | A recorded executable is a symlink. |
| `failed-internal` | `harness.status` | The private install state is unreadable. |

## Refusals and remove

| Case | Method | Condition |
|---|---|---|
| `refusal-invalid-params` | `harness.install` | Unknown harness name. |
| `refusal-unsupported-harness` | `harness.install` | Pi cannot be managed by these operations. |
| `refusal-harness-broken` | `harness.install` | Authoritative explicit path has a known-broken version. |
| `refusal-list-damaged` | `harness.install` | The on-disk record of the highest accepted list sequence is unreadable. |
| `refusal-install-state-damaged` | `harness.install` | The private install state is unreadable. |
| `refusal-unsafe-path` | `harness.install` | A recorded executable is a symlink. |
| `refusal-no-list` | `harness.install` | The synthetic list has expired. |
| `refusal-not-listed` | `harness.install` | The current list omits the requested harness. |
| `refusal-update-required` | `harness.install` | The default requires a newer reader. |
| `refusal-unsupported-platform` | `harness.install` | The default has no artifact for Linux x86-64. |
| `refusal-busy` | `harness.remove` | A selected private version is pinned; confirmation is not requested. |
| `remove-recorded` | `harness.remove` | The pin is gone. Removes the selected and rollback copies, then returns the resulting row. |
| `remove-nothing-recorded` | `harness.remove` | A second remove finds nothing recorded and returns the same row. |

## Verify or record

On the Linux build server, from the repository root, compare the live wire bodies
with the pinned samples and check the checksums:

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib harness_management_install_vectors_match_recorded_wire_bodies
(cd crates/thalamus-harness-module/test-vectors/thalamus-harness-install-v1.2 && sha256sum -c SHA256SUMS)
```

To capture again, point the same test at a new scratch directory (its parent must
exist). Do not write over this pinned set. To pin a new set, copy its README into
the capture directory and then run `sha256sum README.md *.json > SHA256SUMS` there.

```sh
mkdir -p target/scratch
THALAMUS_HARNESS_INSTALL_VECTOR_OUTPUT="$PWD/target/scratch/harness-install-wire" \
  cargo test --locked -p thalamus-harness-module --features test-support --lib harness_management_install_vectors_match_recorded_wire_bodies
```
