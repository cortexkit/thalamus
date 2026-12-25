# Claude Code resume-scale probe

Run from the repository root on x64 Linux with Python 3 and GNU time. The fetch
needs npm registry access; the probe uses private scratch directories, a dummy
API-key string, and a model stand-in bound to `127.0.0.1`. It does not read an
installed Claude Code config or any real transcript.

```sh
bash probes/claude-code-linux/fetch.sh target/claude-code-resume-scale/bin 2.1.332
PYTHONDONTWRITEBYTECODE=1 python3 probes/claude-code-resume-scale/probe.py \
  --claude target/claude-code-resume-scale/bin/claude \
  --out target/claude-code-resume-scale/run all
```

Use a fresh `--out` directory for a full rerun. The probe creates it owner-only
and refuses an existing output root that is not an owner-only directory owned
by the invoking user. `capture` writes the real
session-file and request samples without timing large files. `measure` runs
the scale cases (limit by repeating `--case 10k`, `--case 60k`, `--case 180k`, or
`--case 180k-large`). `journal` runs the journal comparisons. Each mode captures
its own seed if one does not already exist in `--out`. The seed is the native
transcript of the first synthetic conversation. `CLAUDE_CODE_ELEGANT_MEADOW=1`
enables Claude Code's request journal so the capture includes the journal rows
used by the comparison.

The probe makes a real `/compact` with a synthetic summary and captures a tool
round-trip through the echo MCP server. Scale runs expand the observed
conversation pattern using fresh UUIDs. They preserve the links from the
pre-compaction history through the boundary and summary to the new turns that
follow, without carrying old rows into the post-compaction tail.
Case counts are stored user/assistant rows, not merged API messages. In the
captured pattern, eight rows represent six logical messages because two
assistant messages each span thinking and another content block.
Each case checks a separate preflight and then makes three fresh processes and
transcripts. The reported wall time starts just before spawn through GNU time
and ends when the stand-in has parsed the headers of the first `/v1/messages`
POST. The probe also records the time with its body drained. The size is the
HTTP JSON body size, not the output, headers, or transcript size.

`measurements.json` includes all trials, preflight, summaries, and hashes of
both the first 90% and the entire old prefix after each resume. The pre-run
hash reads every byte outside the timed interval, so this is not a cold-cache
benchmark. Large synthesized transcripts are removed after inspection. The
journal tests retain their small fixtures and evidence in `hashes.json` and
`journal.json`, including digests checked against the real capture and the
`base` values Claude Code writes after resume.
