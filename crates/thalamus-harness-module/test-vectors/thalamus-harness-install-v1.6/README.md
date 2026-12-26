# thalamus-harness-install-v1.6

## What changed since v1.5

`thalamus-harness-install-v1.5` stays as it was, and all its cases are here unchanged. A
reader of v1.5 can read these bodies.

### New: `connection`

A `failed` row whose `reason_code` is `download_failed` can have one more member,
`connection`: why the download found no connection. Its words are the ones that
`provider_code` of a run's error has for the same causes, so an app can use the sentences it
already has.

| `connection` | What stopped the download | What helps |
|---|---|---|
| `proxy_unreachable` | The proxy that is set on the computer can't be reached or doesn't answer. | Check its address. |
| `proxy_refused` | The proxy doesn't let CortexKit reach the publisher. | Check its address, or ask whoever manages the network. |
| `proxy_wants_sign_in` | The proxy wants a name and password. | Ask whoever manages the network. |
| `tls_untrusted` | The certificate is signed by nobody the computer trusts, as with an antivirus program or a company network that looks into connections. | Put that certificate on the computer's own list. |
| `tls_expired` | The certificate has expired or isn't valid yet. | Check the computer's clock. |
| `tls_wrong_host` | The certificate belongs to another address. | A Wi-Fi may want a sign-in in the browser first. |

Without the member nothing more is known: keep the sentence about the internet connection.
More words can follow, so treat an unknown one like a missing one. `reason` says it for logs,
now for certificates, too. It is no contract.

New cases: all `failed-tls-` and `failed-proxy-` ones.

### `reason_code` can be missing on a failed row of Pi

CortexKit downloads no Pi. When the person's own can't be used, or was changed while
CortexKit copied it, nothing was downloaded that doesn't start, so the row no longer has
`reason_code: "doesnt_start"`. It has none, and `reason` is a sentence for the person that
says what is wrong. Show it. `doesnt_start` keeps its meaning for the other programs, and
for a Pi that the computer's `config.json` names.

New cases: `pi-changed-while-copied` and `pi-needs-newer-node`.

### A download can stand still for longer

A company's gateway can read the whole file before it passes on the first byte. The module
now waits up to five minutes for that, and not 30 seconds. The row is `installing` meanwhile,
as in `download-before-headers`, without a change for minutes.

### `harness.remove` for Pi

The refusal `busy` now means that a chat is working in Pi or that Pi is being set up. A Pi
that does nothing is stopped for the removal, and the reply can take some seconds longer.

### Updates by themselves, and a list that ran out

- **`newer_version`** on a row: the version that the list advises, when it is newer than
  `version`. A person's own Pi has it too, though it never has `update_available`.
- **`waits_for_idle: true`** on the `opencode` row: CortexKit installed `version` by itself, and
  the running OpenCode goes on in the version before it until none of its chats is working. No
  case here has it, since these samples run no OpenCode.
- **Updates by themselves.** CortexKit now keeps its own copies up to date. A row can be
  `installing` without anybody having asked, with the counts of any install. An install of the
  same program joins that job. An update that fails leaves no `failed` row.
- **A list that ran out keeps its judgements.** Up to v1.5, every version was
  `not_verified_yet` from the list's end on, and an install was refused with `no_list`. Now
  `label` and `state` go on following the last list. An install works for 90 days more, then it
  is refused with `list_expired`. Case: `status-list-expired`.
- **New refusals** of `harness.install`: `list_expired` and `clock_wrong`. Show their `message`
  as it is: it is written for the person and names the date. `no_list` is left for a computer
  that never got a list. Cases: `refusal-list-expired`, `refusal-clock-wrong`, and
  `refusal-no-list` and `status-no-list`, which now are of such a computer.
- **New `reason_code`** of a `failed` row: `took_too_long`. The program was started and didn't
  answer in time. Closing other programs and trying again can help. Case:
  `failed-took-too-long`.
- **A `detail.reason` where the confirmation is the matter.** `busy` with `already_asking`: the
  same install waits for the person's answer already (case `refusal-already-asking`).
  `busy` with `too_many_questions`: four other questions are open.
  `operator_presence_unavailable` with `not_answered_in_time`: the question was shown, and
  nobody answered it for 290 seconds. The last two have no case here.
- An OpenCode or a Pi of a later main version runs and is `not_verified_yet`.

## What changed from v1.3 to v1.5

`thalamus-harness-install-v1.3` stays as it was, and all its cases are here unchanged. The
number 1.4 is left out: earlier unreleased builds had a set of that name with other contents.

New is one case, `opencode-1-only-import`: an import from OpenCode on a computer that has only
an OpenCode 1.

- **Before:** it was refused with `harness_broken`. The message told the person to update
  OpenCode and open it once, and an app wasn't to offer an install.
- **Now:** it is refused with `harness_not_installed`, as when there is no OpenCode at all, and
  an app offers the install. The OpenCode 2 that CortexKit installs converts a copy of the
  chosen chats, and the person's OpenCode 1 and its chats stay as they are. See
  `thalamus-import-opencode1-v1`.

The rest of this page is about the changes since `thalamus-harness-install-v1.2`. A reader of
v1.2 can read these bodies, except for the next point.

## New: `not_installed` with `source`, `path` and `version`

A row can be `not_installed` and still name a program: the person's own copy, which works
and which CortexKit doesn't use yet. It then has `source: "person"`, `path`, `version` and
`label`. With `can_install: true`, `harness.install` takes that copy into use. An app offers
"Use my Pi" there, not "Install Pi". Without those members `not_installed` means what it
always meant.

## Changes by program

### OpenCode

- CortexKit finds an OpenCode 2 (2.3.2 or later) that the person installed. So
  `source: "person"` can stand on an `opencode` row. Its README said for v1.2 that this never
  happens.
- `sign_ins` of `opencode` is an empty list: no key needs OpenCode any more.
- It starts and downloads nothing until OpenCode is needed: by a chat or an import in it, or
  by `harness.install`. It then downloads the four sign-in plugins, never a second OpenCode.
  `download_bytes`, `received_bytes` and
  `total_bytes` count the plugins alone then, and `version` is the same before and after.
- A computer with only an OpenCode 1 has a `needs_update` row with a `reason` meant for the
  person. `can_install` and `download_bytes` are about a copy of CortexKit's own there.
- A chat that is sent while the plugins are being downloaded waits for them for up to a
  minute. A download that fails leaves a `failed` row and is tried again.
- An import from OpenCode is refused with `harness_not_installed` when only an OpenCode 1 is
  there. Offer an install for that refusal.

New cases: all `opencode-own-` ones, `opencode-1-only` and `opencode-1-only-import`.

### Pi

- `harness.install` and `harness.remove` take `pi`. Up to v1.2 they refused it with
  `unsupported_harness`. That code is gone from these replies, since no program is refused
  with it any more; older builds still send it. The case `refusal-unsupported-harness` is
  therefore not in this set.
- CortexKit installs no Pi. `harness.install` sets the person's own up: it copies the
  package, downloads the sign-in plugins that the version list names for Pi, and asks Pi for
  its models. `download_bytes`, `received_bytes` and `total_bytes` count the plugins alone.
- While a set-up runs, the row is `installing`. It can lack the counts: before the download
  begins, and while Pi is asked for its models after it.
- `source` stays `person` when Pi is `ready`, and `path` stays the person's own `pi`.
- `harness.remove` deletes CortexKit's copy. The row is then `not_installed` with the
  person's own Pi, as before the set-up.
- `needs_update` for a version that is too old has a `reason` meant for the person.
- Without any Pi, `harness.install` is refused with `harness_not_installed`.

New cases: all `pi-` ones, and `refusal-harness-not-installed`.

## How the samples are made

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
| `status-no-list` | `harness.status` | There never was a version list: nothing can be installed. |
| `status-list-expired` | `harness.status` | The version list ran out 90 days ago: nothing can be installed, and its labels still count. |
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
| `opencode-refusal-update-required` | `harness.install` | The list names only an OpenCode that needs a newer CortexKit. |
| `opencode-too-new` | `harness.status` | The same list: OpenCode has `can_install: false`, the others don't. |

## A person's own OpenCode

The list is that of the section above. The person's program is called `opencode.exe` on Linux
too, because the test searches with the file names of Windows, which keeps the folders of the
computer that runs it out of the search.

| Case (in order) | Method | Reply |
|---|---|---|
| `opencode-own-found` | `harness.status` | OpenCode 2.6.7 can run and isn't used yet: `not_installed` with `source`, `path`, `version` and `label`. |
| `opencode-own-install` | `harness.install` | Starts the download of the plugins. |
| `opencode-own-installing` | `harness.status` | The first package has arrived in part. |
| `opencode-own-ready` | `harness.status` | CortexKit uses the person's copy. |
| `opencode-own-remove` | `harness.remove` | The plugins are gone, and the row is that of `opencode-own-found` again. |
| `opencode-1-only` | `harness.status` | Only an OpenCode 1 is there: `needs_update`, with the reason. |
| `opencode-1-only-import` | `import.prepare` | The same computer: `harness_not_installed`. `detail.subject.harness` is `opencode2`, the name that imports use. Recorded from the import's handler with that program, not over the control connection. |

## A person's own Pi

A script stands in for Node. The list names eight packages of 2,000,000 bytes each for the
four plugins; the test server sends smaller files. The first run holds the first download
after 100 bytes and then goes on with a wrong file. The second run ends well.

| Case (in order) | Method | Reply |
|---|---|---|
| `pi-found` | `harness.status` | `not_installed` with the person's own Pi, `can_install` and the size of the plugins. |
| `pi-install` | `harness.install` | Starts the set-up, with `received_bytes: 0` of all bytes. |
| `pi-in-progress` | `harness.status` | A part of the first package is there. |
| `pi-failed` | `harness.status` | The package isn't the listed one: `checksum_mismatch`. |
| `pi-ready` | `harness.status` | Set up. |
| `pi-install-kept` | `harness.install` | It is set up already, so its row is the answer. |
| `pi-remove` | `harness.remove` | CortexKit's copy is gone, the person's own is named again. |
| `pi-too-old` | `harness.status` | The person's own is Pi 1.5.2: `needs_update` with the reason. |
| `pi-changed-while-copied` | `harness.status` | The last set-up ended because the person's Pi was changed meanwhile: `failed` without `reason_code`. The test sets that outcome. |
| `pi-needs-newer-node` | `harness.status` | The person's own Pi 1.11.0 finds no Node that is new enough: `failed` without `reason_code`. |

## Failed rows

| Case | Method | Reply |
|---|---|---|
| `failed-disk-full` | `harness.status` | The last job ended with a full disk. The test sets the job's outcome to the error a real download into `/dev/full` returned. |
| `failed-took-too-long` | `harness.status` | A downloaded program didn't answer within two minutes. The test sets the job's outcome. |
| `failed-unsafe-path` | `harness.status` | A recorded executable is a symlink. |
| `failed-internal` | `harness.status` | The private install state is unreadable. |
| `failed-tls-untrusted-start` | `harness.install` | Starts a download from a server whose certificate is signed by nobody. |
| `failed-tls-untrusted` | `harness.status` | That download failed: `download_failed` with `connection: "tls_untrusted"`. |
| `failed-tls-expired`, `failed-tls-wrong-host` | `harness.status` | The other two words for a certificate. The test sets the job's outcome to the error that such a download ends with. |
| `failed-proxy-unreachable`, `failed-proxy-refused`, `failed-proxy-wants-sign-in` | `harness.status` | The three words for a proxy, set in the same way. |

## Refusals and remove

| Case | Method | Condition |
|---|---|---|
| `refusal-invalid-params` | `harness.install` | Unknown harness name. |
| `refusal-harness-not-installed` | `harness.install` | Pi is asked for, and there is none on the computer. |
| `refusal-harness-broken` | `harness.install` | Authoritative explicit path has a known-broken version. |
| `refusal-list-damaged` | `harness.install` | The on-disk record of the highest accepted list sequence is unreadable. |
| `refusal-install-state-damaged` | `harness.install` | The private install state is unreadable. |
| `refusal-unsafe-path` | `harness.install` | A recorded executable is a symlink. |
| `refusal-no-list` | `harness.install` | There never was a version list. |
| `refusal-list-expired` | `harness.install` | The synthetic list ran out 90 days ago. |
| `refusal-clock-wrong` | `harness.install` | The computer's clock is 26 days behind the list's `issued_at`. |
| `refusal-already-asking` | `harness.install` | The same install waits for the person's confirmation. |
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
(cd crates/thalamus-harness-module/test-vectors/thalamus-harness-install-v1.6 && sha256sum -c SHA256SUMS)
```

To capture again, point the same test at a new scratch directory (its parent must
exist). Do not write over a pinned set. To pin a new set, copy its README into
the capture directory and then run `sha256sum README.md *.json > SHA256SUMS` there.

```sh
mkdir -p target/scratch
THALAMUS_HARNESS_INSTALL_VECTOR_OUTPUT="$PWD/target/scratch/harness-install-wire" \
  cargo test --locked -p thalamus-harness-module --features test-support --lib harness_management_install_vectors_match_recorded_wire_bodies
```
