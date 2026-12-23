# thalamus-harness-install-v1.1

What changed since `thalamus-harness-install-v1`, which stays as it was. Every change
adds a member to a status row, so a reader of v1 can read these bodies:

- `sign_ins`, on every row: the vault id prefixes of the sign-ins that need the harness.
- `download_bytes`, on a row without a usable program, when the signed list names the size
  of this platform's artifact (its new, optional `bytes` member). A download longer than
  that size is refused.
- `reason_code`, beside `reason` on a `failed` row: `download_failed`,
  `checksum_mismatch`, `disk_full`, `doesnt_start`, `unsafe_path` or `internal`.

New cases: `download-too-long`, `failed-disk-full`, `failed-unsafe-path` and
`failed-internal`.

Management replies for Desktop and `ck setup`, recorded on Linux x86-64 from
Thalamus's real `harness.status`, `harness.install` and `harness.remove` wire handlers.
Each case has a `.params.json` request and a `.reply.json` body: `{"result": ...}`
for a RESPONSE frame or `{"code": ..., "message": ...}` for an ERROR frame.
The recorder sends the requests over the module control connection as a direct
operator and approves confirmation when asked. These files omit frame headers and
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
| `status-ready` | `harness.status` | Ready private Claude Code, personal Antigravity, and configured Pi whose heads attach on their own. |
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
(cd crates/thalamus-harness-module/test-vectors/thalamus-harness-install-v1.1 && sha256sum -c SHA256SUMS)
```

To capture again, point the same test at a new scratch directory (its parent must
exist). Do not write over this pinned set. To pin a new set, copy its README into
the capture directory and then run `sha256sum README.md *.json > SHA256SUMS` there.

```sh
mkdir -p target/scratch
THALAMUS_HARNESS_INSTALL_VECTOR_OUTPUT="$PWD/target/scratch/harness-install-wire" \
  cargo test --locked -p thalamus-harness-module --features test-support --lib harness_management_install_vectors_match_recorded_wire_bodies
```
