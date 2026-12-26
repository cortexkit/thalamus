# thalamus-harness-not-installed-v1.2

What the apps see while a harness has no program that can run, recorded from Thalamus on
Linux x86-64. The programs are fixture scripts, and no installed copy, login or setting of
a real person is used. The recorder pretty-prints the JSON.

Only the `serves-*` files differ from
[v1.1](../thalamus-harness-not-installed-v1.1/):

- `absent` stands beside `harnesses` in each of them (llm-runner 0.10.82). It names every
  harness that no program can run for, with the reason: `not_installed` or `switched_off`,
  or one of this module's own words, as the contract keeps them open. `broken` says that a
  program is on the computer and can't be used, and `harness.status` says why. `not_allowed`
  says that a company's settings keep CortexKit from running it; no file here has it.
- A harness that is switched off now has an empty list. `antigravity` had none before, so
  that routing went on with the last list that it knew.
- `serves-with-broken-program.json` is new.

In these three files only Claude Code is switched on, so the other three always say
`switched_off`.

A refusal is the body of an ERROR frame. Nothing is recorded for a refused request, so the
same request, with the same `send_id` or `request_key`, goes on once a program is there.
`detail.subject.harness` names the harness to install (`opencode2` is `opencode` in
`harness.install`). For `pi`, an install sets up the person's own Pi.

| File | What it is |
|---|---|
| `send-harness-not-installed.json` | `session.send` for a Claude Code chat; no copy is on the computer. |
| `send-harness-broken.json` | The same; the only copy is a version the signed list calls broken. `message` is the list's reason. |
| `host-start-harness-not-installed.json` | `harness.host_start`, no copy. |
| `host-start-harness-broken.json` | `harness.host_start`, a broken copy. |
| `import-prepare-harness-not-installed.json` | `import.prepare` of an OpenCode chat, when the module runs no OpenCode. For Pi, the harness is `pi`. |
| `import-install-harness-not-installed.json` | `import.install`, likewise. An install whose answer is already recorded still gets that answer. |
| `serves-without-program.json` | The `serves` member of `role.describe {"serves": true}`: Claude Code's list is empty, and `absent` says `not_installed`. |
| `serves-with-broken-program.json` | The only copy is a version the signed list calls broken: the same empty list, and `broken`. |
| `serves-with-program.json` | The same after a good copy was found: a list, and Claude Code isn't in `absent`. |
| `settings-describe.json` | The settings schema the module describes itself with. |

`session.fork_prepare` and `session.fork_ask` are refused with the same two bodies. Reads
(`session.head`, `session.read`, `session.history`) and `role.describe` answer as always,
and so does work a chat's running process can take.

To compare the live bodies with these files and check the sums, on Linux from the
repository root:

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib harness_programs::
(cd crates/thalamus-harness-module/test-vectors/thalamus-harness-not-installed-v1.2 && sha256sum -c SHA256SUMS)
```

To record a new set, name a new folder in `THALAMUS_HARNESS_NOT_INSTALLED_VECTOR_OUTPUT`
and run the same tests. Don't write over this set.
