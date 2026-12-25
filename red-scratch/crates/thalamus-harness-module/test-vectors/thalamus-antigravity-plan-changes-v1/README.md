# Antigravity plan changes v1

Antigravity chats take plan changes under the `immediately` rung. A change goes on the
running agent at the next run's start, before the prompt. The process and the
conversation id stay the same. The tools change through the module's plan-tool server: the
agent is told on each MCP connection and lists them again. The system text changes in the
gateway, which renders the applied plan's text over the text the session started with.
With these, Antigravity declares `session_change`, `plan_view` and `reply_method`, beside
`plans`. Each JSON file is a pretty-printed body with a trailing newline.

| File | Body | Reader |
| --- | --- | --- |
| `role-describe.json` | `role.describe` for an Antigravity session. It now declares `session_change`, `plan_view` and `reply_method`, and the ops `session.plan_view`, `session.refresh`, `session.refresh_policy` and `session.flush_prefix`. `implementation_version` is the build's. | Chat Views, prefrontal and other llm-runner callers. |
| `session-baseline.json` | `session.baseline` of a session admitted with the tools `echo` and `gone`. `rungs.tools` and `rungs.system_text` list only `immediately`. | prefrontal, before it sends a `session.refresh`. |
| `session-refresh-deferred-refused.json` | The refusal of a `session.refresh` under `on_prefix_rebuild`: `rung_unsupported`, naming the surface and the rung. | prefrontal. |
| `session-refresh-policy-deferred-refused.json` | The refusal of a `session.refresh_policy` that moves the waiting change to `on_prefix_rebuild`: the same refusal. | prefrontal. |
| `session-plan-view.json` | `session.plan_view` at generation 0. The tools are in the frozen plan's order (`gone`, then `echo`, set directly in the record so that the order isn't the names' order), which is the order the agent declared them to the model in the run before. `newest_step.at_ms` is when the gateway forwarded that run's request. | Chat Views. |
| `session-plan-view-pending.json` | The same view after an `immediately` change was accepted and before the next run: still generation 0, with `pending.generation` 1. There are no `pending.notes`, because Antigravity tells the model nothing before a change applies. | Chat Views. |
| `session-plan-view-applied.json` | The view after the next run took the change: generation 1, the changed system text, the change's tools in its order, and that run's `newest_step`. | Chat Views. |

`reply_method` is not in these bodies: these sessions' plans name none. Readers handle it
as on the other hosts: `plan_view.reply_method`, and `session.read` with
`include_reply_method: true`.

The samples come from the real Antigravity 1.5.29 agent on Linux x86-64. The agent ran
offline, with the module's gateway forwarding to a loopback Cloud Code stand-in
(`probes/antigravity-linux/stand-in.py`). A synthetic provider served the plan, and test
routes stood in for the compaction provider. No Google account, credential or network was
used. The digests and times belong to that run.

## Record on Linux

Fetch the pinned agent once in a networked job (`bash probes/antigravity-linux/fetch.sh
<dir> x64`), then, offline:

```sh
tar xzf <dir>/cli_linux_x64.tar.gz -C "$TMPDIR/agx"
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
THALAMUS_TEST_HOLDER_IMAGE=$PWD/target/debug/ck-thalamus-harness \
THALAMUS_ANTIGRAVITY_BIN="$TMPDIR/agx/antigravity" \
THALAMUS_RECORD_ANTIGRAVITY_PLAN_CHANGES="$out" \
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only -E 'test(/plan_view_follows_the_agents_tool_order/)'
```

Run `sha256sum -c SHA256SUMS` from this folder to verify the published bytes.
