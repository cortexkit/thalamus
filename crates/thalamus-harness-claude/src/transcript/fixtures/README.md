# Claude Code session captures

These are complete session JSONL files captured on 2026-10-12 from Claude Code
**2.1.291**, driven by Claude Agent SDK **0.3.291** and Node **v26.10.0**.
The provider was `probes/claude-code/fake_provider.mjs`, not Anthropic: all
44 model requests went to the loopback fake and consumed no quota. The probe
finished with `ALL_CHECKS_PASSED 24`.

Reproduce from the repository root on a machine with the installed binary and
the probe's SDK available:

```sh
scratch=$(mktemp -d)
mkdir -p "$scratch/home" "$scratch/config" "$scratch/tmp"
HOME="$scratch/home" CLAUDE_CONFIG_DIR="$scratch/config" TMPDIR="$scratch/tmp" \
  CC_KEEP=1 CC_BIN=/opt/homebrew/bin/claude \
  node probes/claude-code/probe.mjs --only steer,modsteer,compaction
```

The probe creates a separate private HOME, configuration, project and temporary
directory for every session, with a dummy API key and an environment built from
scratch. The command above also runs the probe itself under `$scratch/home`,
separate from the per-session HOMEs. Its before/after check of Claude configuration
file names, sizes and modification times therefore reads only that private HOME,
not the operator's configuration. `CC_KEEP=1` retains the session files under the
temporary directory for copying; it is not needed by the Rust tests.

Each session's scratch root became `<probe>` and any repository root became
`<repo>`. The commit attribution in the attachments uses a reserved example email.
UUIDs, parent links, timestamps, other content, unknown fields, bookkeeping rows
and ordering are unchanged.
The large prompt snapshots are retained because removing them would remove
links from the real parent chain.

| File | Session UUID | JSONL lines | Coverage |
| --- | --- | ---: | --- |
| `steer-and-next.jsonl` | `97a123ac-7084-4363-aaba-856f505752af` | 76 | Busy steer, folded `next`, streaming steer, queue and idle sends |
| `mod-append.jsonl` | `53f68228-edd8-485c-8fa4-a1e2f6e16ce2` | 26 | Mod append as an `isMeta:true` user row, followed by mod queue submission |
| `manual-cut.jsonl` | `170e7fd8-a261-4894-bfc2-d58fa09e90e9` | 54 | Declined manual compact followed by a manual cut and another turn |

The folded send UUID is `682db5c7-3325-443e-a05e-91ed0083c95b`; the attachment
row storing its prompt is `17278b12-084e-44e3-adf4-f2cef572c14e`. The mod reported
its appended user row under ref `70c223e2-c174-4d37-a19b-df77f94037d3`.
The manual-cut boundary is
`1deffc21-927e-4b7d-b900-414ede1b0ced` (143 pre-tokens, 97 post-tokens).
That cut writes a new retained chain and has no preservation metadata. Separate
synthetic tests exercise both SDK-documented preservation forms, including the
ordered UUID list that supersedes the segment representation.
