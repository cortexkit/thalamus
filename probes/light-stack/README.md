# Own-interface host surface measurements

These fixtures run **unmodified Pi 1.5.0 and OpenCode 2.2.3 terminal UIs**, not
Pi RPC or an OpenCode `serve` launch. Run only on a networked Linux build server
(`runon: "linux,4c,net"`: four Linux vCPUs with outbound network access), from
this repository's root. No Cargo is needed.

```sh
bash probes/light-stack/prepare.sh pi.py
bash probes/light-stack/prepare.sh pi.py surfaces hook-shutdown execute-shutdown
bash probes/light-stack/prepare.sh pi.py hook-terminate-signal execute-terminate-signal
bash probes/light-stack/prepare.sh opencode.py
bash probes/light-stack/prepare.sh opencode.py followup
bash probes/light-stack/prepare.sh opencode.py final
bash probes/light-stack/prepare.sh opencode.py tool
bash probes/light-stack/prepare.sh opencode.py commands
python3 probes/light-stack/verify.py --redact
```

Allow five minutes per job. `prepare.sh` installs the repository's locked host
dependencies with lifecycle scripts disabled, checksum-verifies the pinned
OpenCode binary with the existing fetcher, and unpacks pinned pure-Python
terminal-emulator wheels (the runner has no pip). The local plugin package has
no dependencies; its `.` and `./tui` exports are loaded by OpenCode itself.

Every host gets a disposable HOME and private configuration/data directories
under the job's temporary directory. Both drivers reuse `probes/pi/mock_provider.py`:
its loopback OpenAI-compatible endpoint records every request and emits fixed
responses. The `HEAD_FIXTURE` marker selects the fixture's registered tool, and
`TOOL_TURN` exercises Pi's built-in bash. Neither driver needs a sign-in or a real
model. `probes/opencode/mock_provider.py` is a standalone executable, not an
importable handler; importing it would start its blocking server.

There is no tmux on the measured runner. `terminal.py` uses Python `pty` and pyte
to record rendered screens, answering terminal discovery requests but never
application dialogs. The drivers send literal keys and save both screen states
and extension/plugin return logs. Pi cases can be selected by name after
`pi.py`; OpenCode modes narrow the interactions to commands, panel/registry,
or tool/compaction observations. The panel owns keyboard focus until the probe's
global Ctrl+G command closes it. Built-in slash completion needs a second Enter
to execute a selected command. A single Enter after a plugin command with
arguments executes that command directly.

Evidence is written to `.cortexkit/internal-docs/investigations/light-stack-*`.
When using `functions.bash`, list each JSON/text artifact in its `return_paths`
option to copy that file from the completed remote job back to this worktree.
Raw PTY bytes remain only in job scratch. Run verification in a job containing
all required captures: ignored files returned to the local worktree are not
uploaded automatically to later jobs. For evidence-only verification, temporarily
stage copies under an unignored directory inside `probes/light-stack/`, copy them
back into the remote investigations directory before invoking `verify.py`, then
remove the local staging directory without committing it. `verify.py` checks recorded observations, not an
exhaustive capability claim. Run its redaction option before carrying earlier
discovery captures out of the worktree: the generated service password is
private fixture authentication, not a real user's credential.

The dated report in that directory distinguishes measured results from APIs shown
only in type declarations, and marks surfaces that were not exercised as unmeasured. A green driver exit means recording completed; it is
**not** a claim that every interaction was supported. In particular, retain the
reported TUI slash-completion failure and the manual-compaction refusal: the mock's
fixed summary did not match OpenCode's required compaction template.
