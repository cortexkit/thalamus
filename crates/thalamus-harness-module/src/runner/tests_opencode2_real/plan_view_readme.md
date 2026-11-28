# session-plan-view-v1

What an app reader reads through `session.plan_view` (llm-runner __LLM_RUNNER_VERSION__), recorded on
Thalamus `__COMMIT__`. The real hosts are OpenCode __OPENCODE_VERSION__ and Claude Code __CLAUDE_CODE_VERSION__,
with loopback stand-in models and fixture tool providers; no account is used.

Each case has a `.params.json` file containing the exact request params and a
`.reply.json` file containing the exact wire body: `{"result": ...}` for an answer,
or the refusal object for an ERROR frame. The recorder uses the wire's reply-body
encoder and does not pretty-print, redact or otherwise rewrite those bytes.
The session is route-bound and is not a request parameter; all params here are `{}`.

| Case | Source and reply |
|---|---|
| `01-opencode2-in-force` | Real OpenCode 2 after its first model request: generation 0, joined system text, tools from `aft` and `prefrontal-core` in offered order, schemas and estimated token counts, and `newest_step.at_ms`. |
| `02-opencode2-pending` | The same session after a second request told the model of generation 1: generation 0 stays in force; `pending.notes` lists the system-change text then the `bash` removal sentence, exactly as offered. |
| `03-opencode2-applied` | The same session after `session.flush_prefix` rebuilds the request prefix with the pending plan, followed by another request: generation 1, changed system text, no `bash`, no pending change, and a new `newest_step`. |
| `04-claude-code-in-force` | Real Claude Code through the module's gateway after its first model request: generation 0, the plan's system text, tools from two providers in offered order, schemas, estimates and `newest_step`. |
| `05-no-plan` | Real OpenCode 2 runner, before the test session's first send: `no_plan`, not an empty plan. No host call is needed for this read. |
| `06-awaiting-plan-applied` | Unit-test stand-in host: the fixture starts a plan, then removes `registrations_generation` from its stored session record, simulating a record predating per-generation provider tracking. The real runner dispatch refuses `transient` with `detail.cause: "awaiting_plan_applied"`. The same test applies a change and verifies the read recovers. |

The no-plan case follows contract section 4.9: a session with no applied plan is
refused `no_plan`. It uses the unknown session branch of `Runner::plan_view`
(`readable_snapshot(...).ok_or_else(no_plan)`), before admission creates its record.
The not-ready case comes from
`providers_recorded_for_another_plan_refuse_the_read_until_the_next_change` in
`tests_plan_view.rs`, not a real-host timing race.

Deliberately absent: `system.items`, `applied_at_ms`, and `newest_step.reply_mid`
(the runner does not retain those facts), transport headers, whole model requests,
provider credentials, host-native tools, and Claude Code's own system blocks and
`DeferredToolPlaceholder`. Token counts are estimates (`exact: false`), not billing.
The gateway may rename tools after planning; the reply says `as_planned: true`.
This set covers OpenCode 2 and Claude Code; Pi is covered by
`real_hosted_pi_plan_view_follows_request_tool_order`.

The case bodies include `newest_step.at_ms`, but no session ids, machine paths or
account data. The recorder checks for private content, including temporary/runtime
paths and personal names, and refuses the whole set rather than redacting it.
`SHA256SUMS` covers every file but
itself. The host-free decoder test uses the pinned crate's `PlanViewRequest` and
`PlanView`; `wire::read_reply::<PlanView>` also checks the success envelope. Refusal bodies
are checked as JSON because the role crate has no public refusal-body decoder.

## Recording again

Run on a networked Linux machine from the repository root at the commit above. Use a
new relative recording folder (publish a new version, never replace a published
set). Recording intentionally uses one test process, with one thread: the two host
tests and unit fallback share one exclusively new folder. Nothing is written until
the OpenCode 2 test finishes and all six expected cases are present; the final
file check also catches a filtered-out finalizer. Checksums are written once.

```sh
bash probes/opencode-linux/fetch.sh target/scratch/plan-view-hosts/oc2
bash probes/claude-code-linux/fetch.sh target/scratch/plan-view-hosts/cc
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
recording=target/scratch/plan-view-new
THALAMUS_OPENCODE2_BIN="$PWD/target/scratch/plan-view-hosts/oc2/opencode" \
THALAMUS_CLAUDE_CODE_BIN="$PWD/target/scratch/plan-view-hosts/cc/claude" \
THALAMUS_TEST_HOLDER_IMAGE="${CARGO_TARGET_DIR:-$PWD/target}/debug/ck-thalamus-harness" \
THALAMUS_PLAN_VIEW_RECORD_DIR="$recording" \
cargo test --locked -p thalamus-harness-module --features test-support --lib -- \
  --include-ignored --test-threads=1 --nocapture \
  providers_recorded_for_another_plan_refuse_the_read_until_the_next_change \
  plan_view_is_what_the_model_was_sent
test -f "$recording/SHA256SUMS"
```
