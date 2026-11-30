# Own-interface host surface measurements

The commands below stage Pi 1.7.0 and OpenCode 2.4.3 and run their terminal UIs,
not Pi RPC or an OpenCode `serve` launch. Observations from the original OpenCode
2.3.0 measurement are historical; the 2.4.3 commands do not reproduce that run.

From the repository root on a networked Linux machine with Node, npm and Python,
run the commands below. The driver uses Python's `pty` and a pinned terminal-emulator
wheel; tmux is not required. No Cargo is needed.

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

`prepare.sh` installs the repository's locked host
dependencies with lifecycle scripts disabled, checksum-verifies the pinned
OpenCode binary with the existing fetcher, and unpacks pinned pure-Python
terminal-emulator wheels. The local plugin package has
no dependencies; its `.` and `./tui` exports are loaded by OpenCode itself.

Every host gets a disposable HOME and private configuration/data directories
under the job's temporary directory. Both drivers reuse `probes/pi/mock_provider.py`:
its loopback OpenAI-compatible endpoint records every request and emits fixed
responses. The `HEAD_FIXTURE` marker selects the fixture's registered tool, and
`TOOL_TURN` exercises Pi's built-in bash. Neither driver needs a sign-in or a real
model. `probes/opencode/mock_provider.py` is a standalone executable, not an
importable handler; importing it would start its blocking server.

`terminal.py` records rendered screens, answering terminal discovery requests but never
application dialogs. The drivers send literal keys and save both screen states
and extension/plugin return logs. Pi cases can be selected by name after
`pi.py`; OpenCode modes narrow the interactions to commands, panel/registry,
or tool/compaction observations. The panel owns keyboard focus until the probe's
global Ctrl+G command closes it. Built-in slash completion needs a second Enter
to execute a selected command. A single Enter after a plugin command with
arguments executes that command directly.

Keep captures in `target/evidence/light-stack/` and never commit them. With all
required captures present, `verify.py --redact` checks the observations and masks
the fixture password in the captured OpenCode `service.json` entries. The reported
count is not a scan for secrets or paths in the rest of the captures. For example,
Pi's capture includes its launch arguments and working directory. Review the files
for local details before sharing them. The verifier checks only the recorded
observations, not everything a host supports.

A green driver exit means recording completed, not that every interaction was
supported. Type declarations alone do not show whether an interaction works.
The original OpenCode 2.3.0 measurement recorded the terminal UI's slash-completion
failure and the manual-compaction refusal: the mock's fixed summary did not match
OpenCode's required compaction template.
