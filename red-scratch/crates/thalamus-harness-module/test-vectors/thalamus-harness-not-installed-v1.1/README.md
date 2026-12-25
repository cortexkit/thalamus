# thalamus-harness-not-installed-v1.1

What the apps see while a harness has no program that can run, recorded from Thalamus on
Linux x86-64. The programs are fixture scripts, and no installed copy, login or setting of
a real person is used. The recorder pretty-prints the JSON.

Only `settings-describe.json` differs from
[v1](../thalamus-harness-not-installed-v1/): it has the new setting
`antigravity.fork_tools`, which lets quick questions about an Antigravity chat use its
read-only tools.

A refusal is the body of an ERROR frame. Nothing is recorded for a refused request, so the
same request, with the same `send_id` or `request_key`, goes on once a program is there.
`detail.subject.harness` names the harness to install. Only `claude-code` and
`antigravity` can be installed with `harness.install`.

| File | What it is |
|---|---|
| `send-harness-not-installed.json` | `session.send` for a Claude Code chat; no copy is on the computer. |
| `send-harness-broken.json` | The same; the only copy is a version the signed list calls broken. `message` is the list's reason. |
| `host-start-harness-not-installed.json` | `harness.host_start`, no copy. |
| `host-start-harness-broken.json` | `harness.host_start`, a broken copy. |
| `import-prepare-harness-not-installed.json` | `import.prepare` of an OpenCode chat, when the module runs no OpenCode. For Pi, the harness is `pi`. |
| `import-install-harness-not-installed.json` | `import.install`, likewise. An install whose answer is already recorded still gets that answer. |
| `serves-without-program.json` | The `serves` member of `role.describe {"serves": true}`: Claude Code's list is empty. |
| `serves-with-program.json` | The same after a copy was found. |
| `settings-describe.json` | The settings schema the module describes itself with. |

`session.fork_prepare` and `session.fork_ask` are refused with the same two bodies. Reads
(`session.head`, `session.read`, `session.history`) and `role.describe` answer as always,
and so does work a chat's running process can take.

To compare the live bodies with these files and check the sums, on Linux from the
repository root:

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib harness_programs::
(cd crates/thalamus-harness-module/test-vectors/thalamus-harness-not-installed-v1.1 && sha256sum -c SHA256SUMS)
```

To record a new set, name a new folder in `THALAMUS_HARNESS_NOT_INSTALLED_VECTOR_OUTPUT`
and run the same tests. Don't write over this set.
