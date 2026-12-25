# OpenCode 2 omitted parts

These wire samples come from `real_opencode2_recounts_after_an_unrun_tool` against OpenCode 2.4.2, with a loopback model and a stand-in compaction provider declaring `compaction-omitted-parts/v1`. The prompts, tool, and provider names are test data; the message ids and timestamps were generated during the run. The samples contain no personal data or credentials.

- `entries.json`: the full `session.entries` page after the interrupted tool settles. The tool remains at its stored position with `omitted: true` and no `tag` or `tokens`. The next user part takes tag 2, immediately after tag 1.
- `notice.json`: the compact `compaction.notice` after settlement. It reports `transcript_changed` from ordinal 2 and resends the affected reply and the renumbered user entry. The provider had read the abandoned tool as `running` before resuming the session.
- `setup.json`: the next `compaction.setup` after the module restarts. It names a newer entry than the page because the next prompt has already landed. The declaration is read from the provider's catalog, not included in Setup.

To capture a fresh set, use the repository's real-host test recipe with OpenCode 2.4.2 and set `THALAMUS_OMITTED_PARTS_SAMPLES` to a writable output directory. Run the named test alone. Compare shape rather than bytes across runs: each run generates new message ids and timestamps. `SHA256SUMS` pins the files published here.
