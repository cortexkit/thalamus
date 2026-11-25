# Own-interface host surface measurements

These fixtures run **unmodified Pi 1.6.1 and OpenCode 2.3.0 terminal UIs**, not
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

Evidence is written to `.cortexkit/internal-docs/investigations/light-stack-*`,
a folder git ignores. A build-server job starts from the tracked tree, so it
neither returns those files nor receives them by itself:

- To keep a job's captures, name each JSON or text file among the files the
  job copies back when it ends. Raw terminal bytes stay in the job's scratch
  folder.
- `verify.py` needs every capture present in the job it runs in. To verify
  captures from earlier jobs, copy them into a folder inside
  `probes/light-stack/` that git does not ignore, have the job copy them into
  its investigations folder before it calls `verify.py`, and delete the local
  copies afterwards. Never commit them.

`verify.py` checks the recorded observations; it is not an exhaustive claim
about what a host supports. Run it with `--redact` before a capture leaves the
worktree: each capture holds the password OpenCode generated for the fixture's
own local service. It is no person's credential, but it has no place in a
shared file.

The dated report in that directory distinguishes measured results from APIs shown
only in type declarations, and marks surfaces that were not exercised as unmeasured. A green driver exit means recording completed; it is
**not** a claim that every interaction was supported. In particular, retain the
reported TUI slash-completion failure and the manual-compaction refusal: the mock's
fixed summary did not match OpenCode's required compaction template.
