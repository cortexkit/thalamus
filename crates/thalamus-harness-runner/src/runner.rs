//! The module's `llm-runner/v1` surface, shared by its hosts: OpenCode 2, Claude Code and
//! Pi sessions, each served the profile of its own harness.
//!
//! Every op is a `{method, params}` request on a session-bound management route; the
//! session is the route bind's `(harness, project_root, session)`, keyed by its
//! `session_ref` (contract §14.1), never a request field. The runner keeps its own
//! records in the `harness_runner` store namespace and drives the private host through
//! the existing manager ([`host::Host`]): it launches the host at admission with the
//! frozen bootstrap and plan, delivers prompts through the receipt ledger, and reads
//! the host's own history for pages, run outcomes and the event stream.
//!
//! What it declares is exactly what [`describe`] lists. A request for anything else is
//! refused with the contract's own code, and a refusal writes nothing.
pub mod attachments;
pub mod billing;
mod billing_owner;
pub mod cache_policy;
pub use cache_policy::claude_code_marker_ttl_ms;
pub mod catalog_trust;
pub mod causes;
mod unfetched;
pub(crate) use unfetched::INVALID_ANSWER;
pub mod connection;
pub mod effort_catalog;
pub mod key_providers;
pub mod lost_login;
pub use crate::neutral::rides::ThinkingMode;
pub mod answer_notes;
pub mod closed;
pub mod compaction;
mod send_clock;
mod steady_clock;
// Test-only crash points for the conformance kit; see the module's doc.
mod admission;
pub mod agent_data;
mod answer_check;
pub use answer_check::AnswerCheckRequest;
mod awaited_account;
pub mod call_identity;
mod call_records;
pub use call_records::ResultJoin;
pub(crate) use call_records::{CallAnswer, NewCall};
#[cfg(feature = "runner-crash-hooks")]
pub(crate) mod crash_hook;
pub mod cut_steps;
pub mod daemon_upgrade;
pub mod delivery;
pub mod descriptor;
mod directives;
mod dispatched_calls;
mod event_publish;
pub mod events;
pub mod export;
mod forget_sessions;
pub mod harness_move;
pub mod import;
pub mod person_store;
pub mod restart_pause;
pub mod shutdown_tools;
// Fork answers on hosts that declare the llm-runner `fork_answer` capability.
pub mod answers;
mod deferred_interrupts;
pub mod fork;
mod head_selection;
mod held_elsewhere;
pub mod held_ends;
mod history;
mod history_intake;
mod hook_groups;
mod hook_times;
pub mod host;
pub(crate) mod host_drain;
pub use host_drain::CALLS_SETTLE_WITHIN;
mod ended_scope;
pub mod from_backup;
pub(crate) use send::newer_scope;
pub(crate) mod hold;
pub use hold::OP as SESSION_HOLD;
mod follows_folder;
pub mod host_journal;
pub mod host_parts;
pub mod host_retry;
mod kept_part_ops;
pub use kept_part_ops::KeptPartFileService;
mod kept_parts;
pub use kept_parts::KeptPartFacts;
mod host_wait;
mod idle_processes;
pub mod io_phase;
mod later_scope;
mod lifecycle;
pub mod lineage;
mod live_waits;
pub mod media;
pub mod media_limits;
pub mod model_change;
pub use model_change::ModelRequest;
mod model_change_costs;
mod model_names;
mod model_unavailable;
pub mod move_hosts;
mod notices;
pub mod outbox;
mod outline;
mod output_refs;
pub mod pi_attach;
pub mod pi_model;
pub mod pi_replay;
pub mod plan;
pub mod plan_notes;
mod plan_pause;
pub mod plan_view;
mod plan_wait;
pub mod program_refusal;
pub mod promote;
pub mod provider_names;
pub(crate) mod provisional_reply;
pub mod read;
pub mod reattach_evidence;
mod record_patch;
pub mod recovery;
pub(crate) mod reply_method;
mod reply_model;
mod restart;
mod service_tier;
pub(crate) mod turn_end_stamp;
#[cfg(any(test, feature = "test-seams"))]
pub use restart::{RestartOfferGate, RESTART_OFFER_GATES};
mod tool_discovery;
/// Whether restart recovery parks a session whose relaunch got `reply` instead of
/// retrying it, for host tests that check a refusal is final.
#[cfg(any(test, feature = "test-seams"))]
pub fn recovery_refusal_is_permanent(reply: &serde_json::Value) -> bool {
    recovery::Failure::refusal(reply).permanent
}
pub mod recovery_reads;
pub mod request_rides;
pub(crate) mod request_size;
pub mod restored;
pub mod retention;
pub(crate) mod returning;
mod rich_ui;
pub mod routing;
pub mod run_params;
mod run_request_facts;
mod scenario_copy;
mod selected_turn;
pub mod send;
pub mod spend_check;
pub(crate) mod spend_holds;
pub(crate) mod spend_limit;
pub mod spend_resume;
pub(crate) mod spend_wait;
#[cfg(all(any(test, feature = "test-seams"), unix))]
pub use send::SEND_RECORDED_BARRIER;
pub(crate) mod send_events;
pub mod session_change;
pub use session_change::HOST_TOOLS;
pub use session_change::{MidRunApplied, Riding};
mod joined_sends;
pub mod serves;
mod session_lock;
pub mod signed_floor;
mod start_holds;
mod steer_rows;
pub mod step_asks;
pub mod step_events;
pub mod step_pictures;
#[cfg(any(test, feature = "test-support", feature = "test-seams"))]
pub mod test_queue;
pub use step_events::causes::Facts as StepCauseFacts;
mod step_transform;
pub(crate) use step_transform::in_force;
pub(crate) use step_transform::post_tool;
pub use step_transform::pre_tool;
mod persistent;
pub mod steps;
mod stop_all;
pub(crate) mod stopped_reply;
pub use stopped_reply::StoppedReply;
#[cfg(any(test, feature = "test-seams"))]
pub use stopped_reply::KEEPS_STOPPED_REPLIES;
mod refusals;
pub mod store;
pub use refusals::STORE_DAMAGED;
mod tag_read;
mod temperature;
pub use store::session_parts::Shared;
pub(crate) mod block_order;
#[cfg(any(test, feature = "test-seams"))]
pub mod length_refusal_support;
#[cfg(any(test, feature = "test-seams"))]
pub mod stand_in;
pub mod structured;
pub mod subscribe;
mod sweep;
#[cfg(any(test, feature = "test-seams"))]
pub mod test_account_wait_samples;
#[cfg(any(test, feature = "test-seams"))]
pub mod test_datetime;
#[cfg(any(test, feature = "test-seams"))]
pub mod test_providers;
#[cfg(any(test, feature = "test-seams"))]
pub mod test_senders_refresh;
#[cfg(any(test, feature = "test-seams"))]
pub mod tests;
#[cfg(test)]
mod tests_folder_gone;
#[cfg(test)]
mod tests_idle_heads;
#[cfg(any(test, feature = "test-seams"))]
pub mod tests_intake_cost;
#[cfg(test)]
mod tests_isolation;
#[cfg(test)]
mod tests_restored_use;
#[cfg(test)]
mod tests_runner_costs;
#[cfg(any(test, feature = "test-seams"))]
pub mod tests_sweep_cost;
#[cfg(test)]
mod tests_sweep_sets;
#[cfg(test)]
mod tests_switched_off;
pub mod thinking;
pub(crate) mod turn_events;
#[cfg(any(test, feature = "test-seams"))]
pub use tests::fakes as test_fakes;
/// Build the publisher's event bodies for comparison with the payer-runs rows.
#[cfg(feature = "test-seams")]
pub use turn_events::notices_without_run_records as test_turn_notices;
#[cfg(test)]
mod tests_dispatch_size;
#[cfg(test)]
mod tests_fill_reading;
#[cfg(test)]
mod tests_head_tools;
#[cfg(test)]
mod tests_hooks_at_acceptance;
#[cfg(test)]
mod tests_image_types;
#[cfg(test)]
mod tests_live_waits;
#[cfg(test)]
mod tests_message_marks;
#[cfg(test)]
mod tests_model_unavailable;
#[cfg(test)]
mod tests_notices;
#[cfg(test)]
mod tests_persistent;
#[cfg(test)]
mod tests_post_tool;
#[cfg(test)]
mod tests_pre_tool;
#[cfg(test)]
mod tests_pre_user_replace;
#[cfg(test)]
mod tests_protocol_gaps;
#[cfg(all(test, feature = "test-support"))]
mod tests_reply_method;
#[cfg(test)]
mod tests_result_cut;
#[cfg(test)]
mod tests_ride_refs;
#[cfg(test)]
mod tests_steer_before_start;
#[cfg(test)]
mod tests_stopped_reply;
#[cfg(test)]
mod tests_tag_read;
#[cfg(test)]
mod tests_temperature;
#[cfg(all(test, feature = "test-support"))]
mod tests_turn_end_stamp;
#[cfg(test)]
mod tests_turn_end_word;
#[cfg(all(test, feature = "test-support"))]
mod tests_window_writer_cost;
pub mod tool_calls;
pub mod tool_result;
pub mod turn_notes;
mod unowned;
pub mod usage;
pub mod user_commands;
mod window;
pub mod window_ingest;

pub use dispatched_calls::DispatchMark;
pub use lineage::{Undo, UndoWitness};
pub use retention::{backfill_removals, replay_removal};
pub use subscribe::Subscription;

use crate::native_tools::{Provider, Registration};
use crate::neutral::reply_text::{Cleaning, Replies};
pub use cortexkit_role_llm_runner::{
    baseline::Baseline, capabilities as groups, describe::Major, errors, ops, send::Delivered,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
pub use store::Store;
use subc_protocol::{scope::ScopeStamp, BindIdentity, Principal};
use thalamus_harness::{
    contract::{DeliveryId, SessionHandle},
    ledger::ReceiptChange,
};

pub type Error = crate::Error;

/// Every delivery the runner makes carries this prefix, which is how the module tells
/// the runner's deliveries from a tool provider's notices.
pub const DELIVERY_PREFIX: &str = "llmr:";
/// The default and largest `session.read` byte caps. The largest leaves room under the
/// 4 MiB transport frame for the page envelope.
pub const MAX_BYTES_DEFAULT: u64 = 1024 * 1024;
pub const MAX_BYTES_MAXIMUM: u64 = 3 * 1024 * 1024;
/// A loaded host may persist an asynchronous prompt long after the confirming read
/// timed out. Keep that uncertainty bounded without declaring the prompt never sent.
pub const DELIVERY_RECONCILE_WAIT_MS: u64 = 120_000;
/// How long after that a message can still turn up in the harness's history and be recorded as
/// landed late. Then the send is over: while its deadline is open it counts as a waiting send,
/// and a chat with one can't be moved and never rests.
pub const LATE_LANDING_WAIT_MS: u64 = 600_000;
/// The retention limits this runner states in its `role.describe` answer: the longest
/// retention a send may ask for, and how soon after expiry deletion completes.
pub const RETENTION_MAX_SECONDS: u64 = 365 * 24 * 60 * 60;
pub const RETENTION_DELETE_WITHIN_MS: u64 = 5 * 60 * 1000;
/// The harness operation that starts a head with its plan and model before any message
/// (llm-runner §9.5.1); `session.adopt` then confirms that plan. It is not one of the
/// role's ops: a runner advertises it only by listing it in `role.describe.extensions`.
pub const HOST_START_EXTENSION: &str = cortexkit_role_llm_runner::ops::HARNESS_HOST_START;
/// How long `session.adopt` waits for the host to report its changes before it answers
/// with the history committed so far. A host with nothing new reports in milliseconds, so
/// most adoptions still answer with the whole history; a head moved in with tens of
/// thousands of messages takes minutes to take in, and core gives a head call 120 s.
const ADOPT_CATCH_UP_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

use cortexkit_role_llm_runner::run::interrupt_reasons::{
    HOST_EXITED, HOST_INTERRUPTED, RUNNER_CRASH, RUNNER_SHUTDOWN,
};

/// A committed outcome ends any hand-back owed for the delivery and wakes the runner's
/// watcher to take up the change without waiting out the one-second sweep interval.
fn wake_on_outcome(
    wake: Arc<tokio::sync::Notify>,
    provider: Option<std::sync::Weak<dyn Provider>>,
) -> thalamus_harness::ledger::ReceiptListener {
    Arc::new(move |change: &ReceiptChange| {
        if change.receipt.state.reports_outcome()
            && change
                .receipt
                .request
                .delivery_id
                .0
                .starts_with(DELIVERY_PREFIX)
        {
            if let Some(provider) = provider.as_ref().and_then(std::sync::Weak::upgrade) {
                crate::native_tools::settle_person_steer(
                    &provider,
                    &change.receipt.request.session.0,
                    &change.receipt.request.delivery_id.0,
                );
            }
            wake.notify_one();
        }
    })
}

/// The capability groups this runner declares.
pub const GROUPS: &[&str] = &[
    groups::OUTPUT_REFS,
    groups::APP_READERS,
    groups::SENDER_SUCCESSION,
    groups::READ_DISPLAY_FACTS,
    groups::CALL_IDENTITY,
    groups::TRANSCRIPT_READS,
    groups::HOST_HISTORY,
    groups::HISTORY_DISPLAY,
    groups::CLIENT_MESSAGE_ID,
    groups::RUN_OPS,
    groups::RUN_STATUS,
    groups::HELD_CALLS,
    groups::RUN_CANCEL,
    // A sender the current plan names with `interrupt` may cancel the session's run, now
    // only (`cancel`).
    groups::RUN_CANCEL_BY_INTERRUPT,
    groups::QUEUE,
    groups::STEER,
    groups::INTERRUPT,
    groups::RETRACT,
    groups::STREAMING,
    groups::LIVE_EVENTS,
    groups::RUN_CAUSE,
    groups::SUBSCRIBE_LANES,
    groups::SESSION_OUTLINE,
    groups::PLANS,
    // A preset-less `system_text` item is forwarded unchanged when its provider declares
    // `system-text-default/v1` in the daemon catalog, and refused by name otherwise.
    groups::SYSTEM_TEXT_DEFAULT,
    groups::RETENTION,
    // Acceptance makes a pending send available to later eligible requests.
    // A result already rendered before staging can never carry that send.
    groups::DELIVERY_ORDER,
    groups::SEND_STATUS,
    groups::RUN_TOOL_CALLS,
    groups::RUN_USAGE,
    groups::TURN_DIRECTIVES,
    groups::INTERRUPT_REASON,
    groups::USER_COMMANDS,
    groups::ATTACHMENTS,
    groups::ADOPT,
    // The session's spend, counted once per step as it is stored (`store::session_usage`).
    groups::SESSION_USAGE,
    // The caller's own send grant, from the session's plan.
    groups::HEAD_SENDER,
    // Mid-session plan changes. Each session has its own OpenCode server, so a change to
    // its tools restarts that server on the new plan at a run boundary
    // (`session_change`).
    groups::SESSION_CHANGE,
    // A tool change restarts the session's own OpenCode server between runs. If that
    // restart fails, the runner relaunches on the plan in effect (or parks the session if
    // that fails too); for a `required` change, a send at that boundary ends with
    // `host_relaunch_failed` instead of running on the old definitions.
    groups::REFRESH_RELAUNCH,
    // Each run copies the rich UI stamp its plan's system-text answers declare when it
    // starts, and serves it on its replies, `run_started` and the head (`rich_ui`).
    groups::RICH_UI_STAMP,
    // An ended run's `run.status` and `run.result` carry the normalized reason its last
    // model step finished with, from OpenCode's stored AI SDK reason.
    groups::FINISH_REASON,
    // A sent user message's display row names the sending module from its
    // `message_started` on: the runner names a send's message before OpenCode writes it,
    // and holds a user message's start until that message is stored.
    groups::MESSAGE_SENDERS,
    // A send's display marks are kept with its record and served beside its sender,
    // whatever host stores the message.
    groups::MESSAGE_MARKS,
];

/// The role ops served, which are exactly the ops of [`GROUPS`] plus the required ones.
pub const OPS: &[&str] = &[
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
    ops::ROLE_DESCRIBE,
    ops::SESSION_BASELINE,
    ops::SESSION_SEND,
    ops::SESSION_SEND_STATUS,
    ops::SEND_STATUS,
    ops::SESSION_READ,
    ops::SESSION_HISTORY,
    ops::SESSION_OUTLINE,
    ops::SESSION_HEAD,
    ops::RUN_RESULT,
    ops::RUN_STATUS,
    ops::RUN_CANCEL,
    ops::SESSION_RETRACT,
    ops::SESSION_SUBSCRIBE,
    ops::RUN_TOOL_CALLS,
    ops::SESSION_USER_COMMAND,
    ops::SESSION_USER_COMMAND_STATUS,
    ops::SESSION_UPLOAD_BEGIN,
    ops::SESSION_UPLOAD_APPEND,
    ops::SESSION_UPLOAD_STATUS,
    ops::SESSION_UPLOAD_COMMIT,
    ops::SESSION_MEDIA_READ,
    ops::SESSION_ADOPT,
    ops::SESSION_REFRESH,
    ops::SESSION_REFRESH_POLICY,
    ops::SESSION_FLUSH_PREFIX,
];

/// Pi's optional groups, each declared once both its host and extension halves serve
/// it on real Pi. Core adopts a person-started head with the plan it answered at attach
/// and sends it turns in the default queue delivery; `plans` and `adopt` are what core
/// checks at attach. Reads serve the apps and Magic Context; run and send status let
/// any owner follow a turn.
pub const GROUPS_PI: &[&str] = &[
    groups::TOOL_ROUTES,
    // Plan notes on Pi go out through anthropic-auth, which places them in the request
    // it signs (pi-extension/thalamus/head/plan-notes.ts hands them over).
    groups::PLAN_NOTES,
    // Groups the shared runner serves on Pi as on the other hosts, proved on real Pi
    // (`pi_hosted/tests/real/shared_groups.rs`), whose readers passed the recorded samples.
    groups::HEAD_SENDER,
    groups::HEAD_BACKUP,
    groups::TURN_DIRECTIVES,
    groups::RICH_UI_STAMP,
    groups::SYSTEM_TEXT_DEFAULT,
    groups::RUN_USAGE,
    groups::SESSION_USAGE,
    // Delivery groups proved on real Pi (`pi_hosted/tests/real/delivery_groups.rs`), whose
    // readers passed the recorded samples.
    groups::RETRACT,
    groups::RETRACT_OWN_SEND,
    groups::INTERRUPT,
    groups::USER_COMMANDS,
    groups::STREAMING,
    groups::RETENTION,
    // The owner ends a chat with `session.release`, or its policy does. Once the chat is
    // idle its Pi is stopped through its holder. A chat the module started keeps its folder
    // under `pi-sessions` until Astrocyte has read the journal in it, and then its records
    // and the folder go together. A listed head's journal belongs to the person who listed
    // it and stays; the head isn't started again until its owner adopts the chat anew
    // (`pi_hosted::released`).
    groups::SESSION_RETENTION,
    // A run's step limit stops Pi's turn; its output cap reaches anthropic-auth through
    // the routing handle, which lowers the request's `max_tokens` before signing.
    groups::MAX_STEPS,
    groups::MAX_OUTPUT_TOKENS,
    // `generation.temperature` holds for the run of the send that names it
    // (`runner::temperature`).
    groups::TEMPERATURE,
    // A session its first send starts with `tools: []` is offered an empty surface, on
    // every run and across plan changes: the extension switches every tool off and stops a
    // request that would declare one (`head/tools.ts`). A listed head is started by its
    // Pi's attach, never by a send, so there is no first send to carry `tools`.
    groups::NO_TOOLS,
    groups::PLANS,
    groups::ADOPT,
    groups::QUEUE,
    groups::ATTACHMENTS,
    // Photos sent without words are stored alone: the extension drops the empty text Pi
    // would put before them (`head/input.ts`).
    groups::MEDIA_ONLY_SEND,
    // `media: "media_refs"` reads serve each message as an inline read does, except that
    // an image carrying its bytes becomes, in place, the `media_ref` a descriptors read
    // serves for it, taken from the record made when Pi's journal entry was stored.
    // Readers fetch the bytes with `session.media_read`, from the journal.
    groups::MEDIA_REFS,
    groups::SEND_STATUS,
    groups::RUN_STATUS,
    // What a run waits for, calls that providers hold included, reads the same on
    // `run.status`, `session.head` and the stream (`runner::live_waits`).
    groups::RUN_AWAITS,
    groups::HELD_CALLS,
    groups::RUN_OPS,
    groups::TRANSCRIPT_READS,
    groups::HOST_HISTORY,
    groups::HISTORY_DISPLAY,
    groups::APP_READERS,
    groups::SENDER_SUCCESSION,
    groups::READ_DISPLAY_FACTS,
    // A send's `client_message_id` (the app's own id for the message it writes) is kept
    // with the send's record and served beside the message's sender, from the same
    // per-message send facts as on OpenCode 2; nothing of it reaches Pi's journal.
    groups::CLIENT_MESSAGE_ID,
    // Pi records each step's `stopReason`; an ended run reports it normalized through
    // the contract's `pi-ai` source.
    groups::FINISH_REASON,
    // Each finished model step is announced on the live bus once Pi's journal entry for
    // it is stored, with its model, token counts and times (`runner::step_events`).
    groups::STEP_EVENTS,
    // A run's structured result, through the plan's `submit_result` tool or the final
    // message's text (`runner::structured::journal`). Pi writes a reply before it runs
    // its calls, so calls after the submit in that reply are skipped, as on OpenCode 2.
    groups::STRUCTURED_OUTPUT,
    groups::SUBMIT_STREAMED_SIBLINGS,
    // Pi names a message only when it stores it, so a reply's live text goes out under a
    // `live_id` until then, to subscribers that ask for it.
    groups::LIVE_EVENTS,
    groups::RUN_CAUSE,
    groups::SUBSCRIBE_LANES,
    groups::SESSION_OUTLINE,
    groups::LIVE_IDS,
    // A sent user message's row names its sender from its `message_started` on: the
    // runner holds that start until Pi has stored the message and the extension has
    // reported which delivery, if any, wrote it.
    groups::MESSAGE_SENDERS,
    // Beside each sender, on reads with display facts and raw history, the `send_id` its
    // send carried, as on OpenCode 2.
    groups::SEND_IDS,
    // A steer joins the running turn: Pi takes it as a delivery its extension claims
    // and hands to Pi's model loop as a steer.
    groups::STEER,
    // A person's message queued behind the running turn joins that turn on
    // `session.promote`, as Pi's RPC `steer` (`runner::promote`).
    groups::SEND_PROMOTE,
    // A run is cancelled over Pi's RPC `abort`, by its owner or by a sender the plan
    // names with `interrupt` (an app's Stop). Untaken steers get their own successor
    // run before the host clears and replays them.
    groups::RUN_CANCEL,
    groups::RUN_CANCEL_BY_INTERRUPT,
    // Plan-named senders, plan templates and ordered delivery lists, narrowed to
    // `tool_result`, the turn-note mode, `steer` and `idle_start`
    // (`note_taking_delivery_modes`): a `tool_result` send lands when the extension asks
    // before the request that first sends a tool result, which then carries it after that
    // result (`Runner::land_request_rides`). A turn-note send (`turn_system_cleared`, or
    // `turn_system` while `TURN_SYSTEM_CLEARED` is off) lands at the same request as
    // a turn note, which the session's Anthropic auth plugin places after that result,
    // once it has reported that the request's model takes notes (`runner::turn_notes`).
    groups::DELIVERY_ORDER,
    groups::TEMPLATE_DATETIME,
    // Mid-session plan changes. Pi is the person's own process and can't be restarted,
    // but its extension can register tools, choose the offered set and replace the
    // system text at any point: at the start of the first run after a change is due (its
    // policy's point reached: at once for `immediately`, at the next cut or rebuild
    // otherwise), the extension installs it in place, reads it back, and only a verified install puts
    // it in effect (`Host::reinstalls_in_place`). That in-place reinstall is this
    // runner's relaunch, so every relaunch rule applies: a failed install keeps the plan
    // in effect and records `pending_failure`, and a failed `required` change stops the
    // starting run, which ends `error` with `host_relaunch_failed`.
    groups::SESSION_CHANGE,
    groups::TOOL_VERSIONS,
    groups::REFRESH_RELAUNCH,
    // Each new tool call's key is `<Pi session id>/<assistant entry id>/<call id>`, since a
    // model may reuse a call id in a later step. The extension sends that key when it runs
    // a plan tool in the module, so the schema pin recorded at dispatch is found by it; a
    // call an older extension ran is found by its call id alone.
    groups::CALL_IDENTITY,
    // `run.tool_calls` lists a run's calls rebuilt at each read from its stored replies'
    // `toolCall` blocks and the `toolResult` entries Pi stored for them, keyed as above
    // (`runner::tool_calls`). Nothing about a call is stored for the list.
    groups::RUN_TOOL_CALLS,
    // A send that rode a tool result is served as a notice on the `toolResult` entry that
    // carried it, from the ride record the runner keeps, and announced live when it lands.
    groups::NOTICES,
    // A send may say whose words it carries (`speaks_for`) or that it is the module's own
    // automatic message (`notice`); the marks are kept with the send's record.
    groups::MESSAGE_MARKS,
    // A send may carry both marks at once, an agent's words relayed as an automatic
    // message, and name the agent (`speaks_for.name`); the name is kept with the mark and
    // served wherever the mark is, and a compaction provider that declares
    // `compaction-entry-speaks-for/v1` gets the mark on the message's entry.
    groups::NOTICE_WITH_SPEAKS_FOR,
    // The scope owner may mark its notice as carrying the person's own words (`keep`),
    // kept with the send's marks and served beside `notice`, and on the compaction entry,
    // so a compaction provider never drops it on its own.
    groups::NOTICE_KEEP,
    // `session.read {tag, call_key}` answers the message a part number named in the
    // model request that made one of the session's calls, from the numbers each request
    // showed and the call's own record (`runner::tag_read`).
    groups::TAG_READ,
    groups::TAG_READ_HISTORY,
    // A send may name its run's model, and a plan's `model` selects the model of later
    // runs; until one does, the selection is the model Pi reported at attach. Before a
    // run's first prompt goes out, the module has Pi switch to the run's model over RPC
    // (`set_model`, and `set_thinking_level` for a variant) while Pi is idle, as OpenCode
    // 2 switches its session's model (`runner::head_selection`). Speed is declared
    // separately, only when enabled (`runner::service_tier`).
    groups::HEAD_SELECTION,
    // The person's steer hands back the waiting calls of providers that can hand back
    // (`native_tools::call_yield`): the call ends on its interim content, the steer goes
    // in at the next step boundary, and the call's later result arrives as a notice from
    // the provider naming it.
    groups::CALL_YIELD,
    // An urgent message (`yield: true` from a sender entry the scope owner's plan
    // marks `yields`) hands them back the same way, with reason `urgent_notice`.
    groups::NOTICE_YIELD,
    // Either message also lets go a call that its provider holds, for example until a person
    // approves it (`native_tools::held_release`).
    groups::HELD_RELEASE,
    // A run whose session's scope has ended waits a minute for a later epoch of it, and then
    // ends with a reason of its own (`crate::scope_epochs`).
    groups::SCOPE_END_WAIT,
    // `session.stop_all` ends the turn as an immediate Stop does, then asks every tool
    // provider of the plan to stop what it runs for the session (`runner::stop_all`).
    groups::STOP_ALL,
    // Every account routing admits for a run here is one the runner asked for itself
    // (`route.account_for`, through the relay Pi's auth plugin calls), and the runner
    // tells routing what blocks it (`crate::routing::Relay`): `account_limit_exhausted`
    // from the auth plugin's limit report, `transient_backoff` when a run ends on a
    // transient failure or on a rate limit no limit report covered, and
    // `credential_refused` for a refused API key.
    groups::ADMISSION_REPORTS,
    // An interrupted run's reason is recorded with the run when it is sealed, by the
    // same code for every host (`runner::events`), and served on `run.result`,
    // `run.status` and the head. The contract also requires this group of a runner that
    // declares `restart_survival`, which a hosted Pi head's describe does while its host
    // is kept across a restart ([`Runner::describe_restart_survival`]).
    groups::INTERRUPT_REASON,
    groups::FORK_ANSWER,
    groups::PLAN_VIEW,
    // The plan's display-only end-of-turn word: kept with the plan in force and served on
    // `session.plan_view` (`runner::plan_view`); never sent to the model or matched.
    groups::TURN_END_WORD,
    // A tool result's pictures are listed under its call on an exact read that asks for
    // `tool_media: "refs"`; the bytes stay in the host's store and `session.media_read`
    // serves them.
    groups::TOOL_MEDIA_REFS,
    // A reply's output references, resolved once it is stored against the part numbers its
    // own request showed. A call's result is read from the entry Pi stored for it
    // (`runner::output_refs`).
    groups::OUTPUT_REFS,
    // The runner cuts every result itself, whichever host runs, and saves what it cuts
    // (`native_tools::saved_outputs`).
    groups::SAVED_OUTPUT,
];
/// `description` (a host's `role.describe`) with `restart_survival` declared. The
/// contract accepts that capability only beside `interrupt_reason` and `live_events`,
/// so every host whose sessions can be kept across a restart lists both in its groups;
/// a describe that lacks one is refused whole by the reader, not just the capability.
pub fn with_restart_survival(description: Value) -> Value {
    with_group(
        description,
        cortexkit_role_llm_runner::capabilities::RESTART_SURVIVAL,
    )
}
/// `description` of a harness whose installed program can ask a model for persistent
/// reasoning ([`persistent`]).
pub fn with_persistent_reasoning(description: Value) -> Value {
    with_group(
        description,
        cortexkit_role_llm_runner::capabilities::PERSISTENT_REASONING,
    )
}
fn with_group(mut description: Value, group: &str) -> Value {
    description["capabilities"]
        .as_array_mut()
        .expect("describe capabilities")
        .push(json!(group));
    description
}
/// Whether OpenCode 2 and Pi sessions name their turn notes `turn_system_cleared`, the
/// llm-runner contract's name since 0.8.29 for a template reminder sent as a system
/// message the provider clears at the next user message (`runner::turn_notes`).
///
/// On: these sessions' `delivery_order_modes` and the owner's head grant list
/// `turn_system_cleared` and not `turn_system`, so a note lands, and is served, as
/// `turn_system_cleared`. A send listing `turn_system` goes out by the next mode it lists,
/// as on a model that takes no notes, and one listing only `turn_system` is refused
/// (`delivery_unsupported`). A note that landed as `turn_system` on a build with it off
/// keeps that name and its listing. Off, these sessions list and land `turn_system`.
///
/// The core module, app readers and compaction provider all decode this description
/// with llm-runner 0.8.30 or later. Those versions skip an unknown delivery mode and
/// keep the rest, so declaring `turn_system_cleared` takes no feature away from them.
///
/// Rollback: with it on, send records store the name `turn_system_cleared`, which a build
/// before llm-runner 0.8.29 can't decode. A build that ships with it on may roll back only
/// to a build that decodes the name (llm-runner 0.8.29 or later).
pub(crate) const TURN_SYSTEM_CLEARED: bool = true;

/// Whether reads mark the parts of a user message that the host wrote, not the person
/// (llm-runner 0.8.33's host facts, `runner::host_parts`): a session.read with display
/// facts lists them as `host_parts`, a display row marks them `host` (with `host_code` for
/// a known marker), and a `tag_read` answer resolving to one says `host`. Marked are only
/// the parts the runner knows the host wrote: Claude Code's interrupt markers and image
/// notes, and on OpenCode 2 a tag that resolves into a native `synthetic` message.
///
/// Host facts are on because the core module, app readers and compaction provider all
/// apply them before quoting or displaying a user's words. With host facts off, no read,
/// display row, `tag_read` answer or live frame carries a host fact, and every reply
/// matches the bytes from before host facts existed. The facts are computed at each
/// read and never stored, so switching them off needs no migration and leaves nothing
/// a rollback build can't read.
pub(crate) const HOST_PARTS: bool = true;

/// Whether reads, display rows, `tag_read` answers and live frames expose assistant facts
/// from stored server fallback markers: `model_fallback` (the requested and answering
/// model) and the reply's `host_parts`. On because Chat Views, Agent Coordination, the
/// phone and desktop apps and the compaction views that quote message parts have all
/// passed the paired samples (`shared-thalamus-server-marker-display-v1`).
///
/// The facts are never served under a history version a reader already holds: a
/// session recorded before they were served gets them only after one write raises its
/// history version and marks its record (display rule 7, `store::display_rules`), and
/// only a session in which a read found such a reply is raised. Off, no reply carries
/// them and every byte is as before. Nothing about them is stored but the mark, which a
/// rollback build ignores.
const SERVER_FALLBACK_DISPLAY: bool = true;

/// The delivery list mode OpenCode 2 and Pi turn notes land as: `turn_system_cleared`
/// when `cleared` (the switch [`TURN_SYSTEM_CLEARED`]), `turn_system` otherwise.
fn turn_note_mode(cleared: bool) -> &'static str {
    if cleared {
        cortexkit_role_llm_runner::delivery_order::modes::TURN_SYSTEM_CLEARED
    } else {
        cortexkit_role_llm_runner::delivery_order::modes::TURN_SYSTEM
    }
}

/// The delivery list modes Pi heads and OpenCode 2 sessions take (runner contract
/// `delivery_order_modes`), with turn notes named as `cleared` says. Both hosts' plugins
/// append a `tool_result` send to the tool result it rode, and hand a turn note to the
/// session's Anthropic auth plugin, which places it after that result.
fn note_taking_delivery_modes(cleared: bool) -> Vec<String> {
    [
        "tool_result",
        turn_note_mode(cleared),
        "steer",
        "idle_start",
    ]
    .map(str::to_owned)
    .to_vec()
}
pub const OPS_PI: &[&str] = &[
    ops::SESSION_RETRACT,
    ops::SESSION_USER_COMMAND,
    ops::SESSION_USER_COMMAND_STATUS,
    ops::ROLE_DESCRIBE,
    ops::SESSION_BASELINE,
    ops::SESSION_ADOPT,
    ops::SESSION_SEND,
    ops::SESSION_SEND_STATUS,
    ops::SEND_STATUS,
    ops::RUN_STATUS,
    ops::RUN_RESULT,
    ops::SESSION_READ,
    ops::SESSION_PLAN_VIEW,
    ops::SESSION_HEAD,
    ops::SESSION_RELEASE,
    ops::SESSION_HISTORY,
    ops::SESSION_OUTLINE,
    ops::SESSION_SUBSCRIBE,
    ops::RUN_CANCEL,
    ops::SESSION_REFRESH,
    ops::SESSION_REFRESH_POLICY,
    ops::SESSION_FLUSH_PREFIX,
    ops::RUN_TOOL_CALLS,
    // A Thalamus-specific op outside the llm-runner contract, for moving a held head to Broca.
    export::SESSION_EXPORT,
    ops::SESSION_STOP_ALL,
    ops::SESSION_PROMOTE,
    ops::SESSION_UPLOAD_BEGIN,
    ops::SESSION_UPLOAD_APPEND,
    ops::SESSION_UPLOAD_STATUS,
    ops::SESSION_UPLOAD_COMMIT,
    ops::SESSION_MEDIA_READ,
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
    ops::SESSION_FORK_PREPARE,
    ops::SESSION_FORK_ASK,
    ops::SESSION_FORK_END,
];

/// OpenCode 2's groups: what its host, its plugin and the shared runner serve end to end
/// for a session on an OpenCode 2 server.
pub const GROUPS_OPENCODE2: &[&str] = &[
    groups::TOOL_ROUTES,
    groups::SESSION_RETENTION,
    groups::STRUCTURED_OUTPUT,
    groups::SUBMIT_STREAMED_SIBLINGS,
    groups::PLANS,
    groups::ADOPT,
    groups::QUEUE,
    // A steer joins the running turn as OpenCode 2's own `steer` delivery.
    groups::STEER,
    groups::INTERRUPT,
    groups::INTERRUPT_REASON,
    groups::RETRACT,
    groups::RETRACT_OWN_SEND,
    groups::SEND_STATUS,
    groups::RUN_STATUS,
    // What a run waits for, calls that providers hold included, reads the same on
    // `run.status`, `session.head` and the stream (`runner::live_waits`).
    groups::RUN_AWAITS,
    groups::HELD_CALLS,
    groups::RUN_OPS,
    groups::RUN_USAGE,
    groups::SESSION_USAGE,
    groups::FINISH_REASON,
    // Each finished model step is announced on the live bus once its row is stored, with
    // its model, token counts and times (`runner::step_events`).
    groups::STEP_EVENTS,
    groups::RUN_CANCEL,
    groups::RUN_CANCEL_BY_INTERRUPT,
    // Plan-named senders and ordered delivery lists, narrowed to `tool_result`, the
    // turn-note mode, `steer` and `idle_start` (`note_taking_delivery_modes`): a
    // `tool_result` send rides the next tool result a model request sends
    // (`land_request_rides`), and a turn-note send (`turn_system_cleared`, or `turn_system`
    // while `TURN_SYSTEM_CLEARED` is off) goes out with it as a turn note
    // (`runner::turn_notes`).
    groups::DELIVERY_ORDER,
    groups::TEMPLATE_DATETIME,
    groups::HEAD_SENDER,
    groups::HEAD_BACKUP,
    groups::SENDER_SUCCESSION,
    groups::APP_READERS,
    groups::TRANSCRIPT_READS,
    groups::HOST_HISTORY,
    groups::HISTORY_DISPLAY,
    groups::READ_DISPLAY_FACTS,
    groups::CLIENT_MESSAGE_ID,
    // `session.subscribe` carries typed run, message and tool control events, and a
    // reply's text and reasoning as display deltas while the model writes them, under
    // the reply's message id (`opencode2::driver`). A message's other control events are
    // sent once it's stored.
    groups::STREAMING,
    groups::LIVE_EVENTS,
    groups::RUN_CAUSE,
    groups::SUBSCRIBE_LANES,
    groups::SESSION_OUTLINE,
    // A user message stored from a module's send names that module on its display row.
    // The module lands each delivery before handing its message to the runner, and a
    // stored message's start goes out only once it is stored, so the row is readable
    // with its sender when `message_started` arrives.
    groups::MESSAGE_SENDERS,
    // Beside each sender, on reads with display facts and raw history, the `send_id` its
    // send carried, taken from the same send record (`runner::read`). Every send this
    // runner admits is keyed, so no entry serves a `submission_id` instead.
    groups::SEND_IDS,
    // Each tool call carries its durable key, `<message id>/<call id>`, and the schema pin
    // it ran under, on reads, display rows and live tool events.
    groups::CALL_IDENTITY,
    // `run.tool_calls` lists a run's calls from the call records the runner takes from
    // each reply's tool items as OpenCode 2 stores them (`runner::tool_calls`): a call
    // still running is `indeterminate` until its reply is stored with its result.
    groups::RUN_TOOL_CALLS,
    // A send's uploads go into its prompt as OpenCode 2's inline files, refused by name
    // when the model's listed input kinds lack their type; stored media is read back from
    // the message OpenCode 2 holds.
    groups::ATTACHMENTS,
    // A send may carry uploads and no prompt; OpenCode 2 stores the message with its
    // files and no text.
    groups::MEDIA_ONLY_SEND,
    // `media: "media_refs"` reads (`session.read` and raw `session.history`) serve each
    // message as an inline read does, except that a photo or file carrying its bytes
    // becomes, in place, the `media_ref` a descriptors read serves for it, taken from the
    // same record made when the message was stored (`attachments::media_refs`). Readers
    // fetch the bytes with `session.media_read`.
    groups::MEDIA_REFS,
    // A reply's output references resolve once it is stored, against the part numbers
    // its own request showed the model, recorded when each part was first numbered.
    groups::OUTPUT_REFS,
    groups::SAVED_OUTPUT,
    // Run limits: the plugin sets each request's output cap, a `tools: []` session is
    // offered no tools, and the module counts a run's stored steps, refuses a request
    // past the limit and doesn't run the last allowed step's tool calls.
    groups::MAX_STEPS,
    groups::MAX_OUTPUT_TOKENS,
    // `generation.temperature` holds for the run of the send that names it
    // (`runner::temperature`).
    groups::TEMPERATURE,
    groups::NO_TOOLS,
    groups::TURN_DIRECTIVES,
    groups::USER_COMMANDS,
    groups::RICH_UI_STAMP,
    groups::SYSTEM_TEXT_DEFAULT,
    groups::RETENTION,
    // Mid-session plan changes install in place: the plugin sets each request's tools
    // and system text from the plan in effect, and a change due at a run's first model
    // request is put in effect there once the plugin confirms it. A change the plugin
    // can't install stays pending, and a failed `required` one stops the run with
    // `host_relaunch_failed`.
    groups::SESSION_CHANGE,
    groups::TOOL_VERSIONS,
    groups::REFRESH_RELAUNCH,
    // A change under `notes_until_rebuild` keeps each request's system text and tools as
    // they were, so the prompt cache holds, and the plugin places a plan note after the
    // run's starting user message instead; OpenCode 2.2.3 sends it as a system message
    // to Claude 5 and later on Anthropic Messages, and as a developer item on OpenAI
    // Responses. The full plan applies at the next reconcile point
    // (`runner::plan_notes`).
    groups::PLAN_NOTES,
    // The applied plan's system text and tools, as the plan built them, from what the
    // runner holds (`runner::plan_view`). OpenCode 2 offers the plan's tools in the
    // plan's order, and after an in-place change too.
    groups::PLAN_VIEW,
    // The plan's display-only end-of-turn word, served on `session.plan_view` once its
    // plan applies; never sent to the model or matched against a reply.
    groups::TURN_END_WORD,
    // A plan's `model` selects the model of later runs, as does a model a person picks in
    // the server's own interface; a send may name its run's model. OpenCode 2 keeps the
    // model on the session, so a run-starting delivery switches it first
    // (`runner::head_selection`). Speed is declared separately, only when enabled.
    groups::HEAD_SELECTION,
    // A send that rode a tool result is served as a notice on the message holding that
    // result, from the ride record the runner keeps, and announced live when it lands.
    groups::NOTICES,
    // A send may say whose words it carries (`speaks_for`) or that it is the module's own
    // automatic message (`notice`); the marks are kept with the send's record.
    groups::MESSAGE_MARKS,
    // A send may carry both marks at once, an agent's words relayed as an automatic
    // message, and name the agent (`speaks_for.name`); the name is kept with the mark and
    // served wherever the mark is, and a compaction provider that declares
    // `compaction-entry-speaks-for/v1` gets the mark on the message's entry.
    groups::NOTICE_WITH_SPEAKS_FOR,
    // The scope owner may mark its notice as carrying the person's own words (`keep`),
    // kept with the send's marks and served beside `notice`, and on the compaction entry,
    // so a compaction provider never drops it on its own.
    groups::NOTICE_KEEP,
    // `session.read {tag, call_key}` answers the message a part number named in the
    // model request that made one of the session's calls, from the numbers each request
    // showed and the call's own record (`runner::tag_read`).
    groups::TAG_READ,
    groups::TAG_READ_HISTORY,
    // While a moved head's first history intake runs (the first adoption's report of the
    // history its host already held), `session.head` carries `history_intake: "running"`:
    // reads serve the stored prefix, and a send is accepted at once but its run starts
    // once the whole history is stored (`Runner::intakes`).
    groups::HISTORY_INTAKE,
    // The person's steer hands back the waiting calls of providers that can hand back
    // (`native_tools::call_yield`): the call ends on its interim content, the steer goes
    // in at the next step boundary, and the call's later result arrives as a notice from
    // the provider naming it.
    groups::CALL_YIELD,
    // An urgent message (`yield: true` from a sender entry the scope owner's plan
    // marks `yields`) hands them back the same way, with reason `urgent_notice`.
    groups::NOTICE_YIELD,
    // Either message also lets go a call that its provider holds, for example until a person
    // approves it (`native_tools::held_release`).
    groups::HELD_RELEASE,
    // A run whose session's scope has ended waits a minute for a later epoch of it, and then
    // ends with a reason of its own (`crate::scope_epochs`).
    groups::SCOPE_END_WAIT,
    // `session.stop_all` ends the turn as an immediate Stop does, then asks every tool
    // provider of the plan to stop what it runs for the session (`runner::stop_all`).
    groups::STOP_ALL,
    // A person's message queued behind the running turn joins that turn at its next step
    // on `session.promote`, as OpenCode 2's own `steer` delivery (`runner::promote`).
    groups::SEND_PROMOTE,
    // A fork answers side questions against the head's last served request in an empty
    // child session of the head, which shares the head's prompt cache: the plugin
    // rebuilds the head's request, checks it against the digest recorded when it was
    // served, and appends the fork's questions (`runner::fork`).
    groups::FORK_ANSWER,
    // Every account routing admits for a run here is one the runner asked for itself
    // (`route.account_for`, through the relay OpenCode 2's auth plugin calls), and the
    // runner tells routing what blocks it (`crate::routing::Relay`):
    // `account_limit_exhausted` from the auth plugin's limit report, `transient_backoff`
    // when a run ends on a transient failure or on a rate limit no limit report covered,
    // and `credential_refused` for a refused API key.
    groups::ADMISSION_REPORTS,
    // A tool result's pictures are listed under its call on an exact read that asks for
    // `tool_media: "refs"`; the bytes stay in the host's store and `session.media_read`
    // serves them.
    groups::TOOL_MEDIA_REFS,
];
pub const OPS_OPENCODE2: &[&str] = &[
    ops::ROLE_DESCRIBE,
    ops::SESSION_BASELINE,
    ops::SESSION_SEND,
    ops::SESSION_SEND_STATUS,
    ops::SEND_STATUS,
    ops::SESSION_READ,
    ops::SESSION_PLAN_VIEW,
    ops::SESSION_HISTORY,
    ops::SESSION_OUTLINE,
    ops::SESSION_HEAD,
    ops::SESSION_RELEASE,
    ops::RUN_RESULT,
    ops::RUN_STATUS,
    ops::RUN_CANCEL,
    ops::SESSION_RETRACT,
    ops::SESSION_SUBSCRIBE,
    ops::SESSION_USER_COMMAND,
    ops::SESSION_USER_COMMAND_STATUS,
    ops::SESSION_ADOPT,
    ops::SESSION_REFRESH,
    ops::SESSION_REFRESH_POLICY,
    ops::SESSION_FLUSH_PREFIX,
    ops::SESSION_UPLOAD_BEGIN,
    ops::SESSION_UPLOAD_APPEND,
    ops::SESSION_UPLOAD_STATUS,
    ops::SESSION_UPLOAD_COMMIT,
    ops::SESSION_MEDIA_READ,
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
    ops::RUN_TOOL_CALLS,
    // A Thalamus-specific op outside the llm-runner contract, for moving a held head to Broca.
    export::SESSION_EXPORT,
    ops::SESSION_STOP_ALL,
    ops::SESSION_PROMOTE,
    ops::SESSION_FORK_PREPARE,
    ops::SESSION_FORK_ASK,
    ops::SESSION_FORK_END,
];

/// Claude Code's groups: what its host serves end to end for a session it starts as its
/// own headless `claude` process. Plan tools run through the module's MCP server and the
/// plan's system text replaces Claude Code's own. A prompt goes in as a stdin line
/// (`idle_start`), a steer as a stdin line Claude Code folds into the running turn, and a
/// run is stopped with Claude Code's interrupt; a person's text that Claude Code would take
/// for one of its own commands goes in marked and reaches the model and every reader as
/// sent (`claude_code::stream::prompt_text`). The host reports each turn's end from
/// Claude Code's `result` event, and reads serve the messages of Claude Code's own model
/// requests from its session file. Compaction uses a separate role: when the plan names
/// a provider, the gateway renders main-thread requests from the session's applied view.
///
/// A head starts as OpenCode 2's does: `harness.host_start` applies the plan and
/// registers the session with no process and no turn, `session.adopt` makes its first
/// adopter with that plan the owner, and the first send starts `claude`. The plan's named
/// senders and ordered delivery lists (`delivery_order`, narrowed to
/// `CLAUDE_CODE_DELIVERY_MODES`) are admitted by the shared runner, and each sender's
/// grant is served on `session.head` (`head_sender`); its named readers are admitted to
/// reads (`app_readers`).
pub const GROUPS_CLAUDE_CODE: &[&str] = &[
    groups::TOOL_ROUTES,
    groups::SESSION_RETENTION,
    groups::SEND_IDS,
    groups::CALL_YIELD,
    groups::NOTICE_YIELD,
    // Either message also lets go a call that its provider holds, for example until a person
    // approves it (`native_tools::held_release`).
    groups::HELD_RELEASE,
    // A run whose session's scope has ended waits a minute for a later epoch of it, and then
    // ends with a reason of its own (`crate::scope_epochs`).
    groups::SCOPE_END_WAIT,
    groups::STRUCTURED_OUTPUT,
    groups::SUBMIT_STREAMED_SIBLINGS,
    groups::PLANS,
    groups::ADOPT,
    groups::QUEUE,
    groups::STEER,
    groups::SEND_STATUS,
    groups::RUN_STATUS,
    // What a run waits for, calls that providers hold included, reads the same on
    // `run.status`, `session.head` and the stream (`runner::live_waits`).
    groups::RUN_AWAITS,
    groups::HELD_CALLS,
    groups::RUN_OPS,
    groups::RUN_CANCEL,
    groups::RUN_CANCEL_BY_INTERRUPT,
    groups::DELIVERY_ORDER,
    groups::TEMPLATE_DATETIME,
    groups::HEAD_SENDER,
    groups::HEAD_BACKUP,
    groups::APP_READERS,
    groups::TRANSCRIPT_READS,
    groups::HOST_HISTORY,
    groups::HISTORY_DISPLAY,
    // Reads carry what Claude Code's session file records beside each message: a reply's
    // finish (from its `stop_reason`), its completion time and its calls' start and finish
    // times on opt-in display facts, and each step's model and usage, counted once per
    // provider message id for the run and the session.
    groups::FINISH_REASON,
    groups::STEP_EVENTS,
    groups::READ_DISPLAY_FACTS,
    groups::RUN_USAGE,
    groups::SESSION_USAGE,
    // Each call carries its key, `<provider message id>/<tool_use id>`, on reads and
    // display rows, and the schema pin the module's MCP gate dispatched it under while
    // the gate's record of the call is kept.
    groups::CALL_IDENTITY,
    // A run's calls are rebuilt at each read from its stored replies, joined to the
    // gate's records and to the results Claude Code stored (`runner::tool_calls`).
    groups::RUN_TOOL_CALLS,
    // The send-side groups the shared runner serves for every host, each proven on Claude
    // Code. A send still queued in the runner can be retracted until the host's `deliver`
    // hands it over (its ledger transition, just before the stdin write); from then on it
    // has started. A plan sender may name its predecessor, whose keyed sends it retries and
    // reads. A send's `client_message_id` and display marks are kept with its record and
    // served on the message it landed as. A send may ask for wake directives, parsed from
    // its completed run's stored final reply. A run copies the plan's rich UI stamp, served
    // on its replies' display rows, on `session.head` and on opted-in reads. A sender granted
    // `interrupt` stops the running turn with Claude Code's interrupt and starts its own
    // message. A run sealed by a module shutdown records why. User commands go to the
    // provider that declares them and never to Claude Code, whose own commands never run.
    groups::RETRACT,
    groups::RETRACT_OWN_SEND,
    groups::SENDER_SUCCESSION,
    groups::CLIENT_MESSAGE_ID,
    groups::MESSAGE_MARKS,
    groups::NOTICE_WITH_SPEAKS_FOR,
    groups::NOTICE_KEEP,
    // The gateway already records the numbers each rendered request showed. A citation
    // uses the citing call's provider-message/tool-use key to read that request's number,
    // not a later view's numbering (`runner::tag_read`).
    groups::TAG_READ,
    groups::TAG_READ_HISTORY,
    groups::TURN_DIRECTIVES,
    groups::RICH_UI_STAMP,
    groups::INTERRUPT,
    groups::INTERRUPT_REASON,
    groups::USER_COMMANDS,
    // `session.subscribe` carries typed run, message and tool control events, and an
    // answer's text and reasoning as display deltas while the model writes them, read
    // from each response as it streams through the module's gateway, under the provider
    // message id the stored answer carries (`claude_code::host`). Claude Code stores an
    // answer only once the next request is sent, after its calls ran, so its message and
    // call events go out together when it is stored (`runner::subscribe`), and a run's
    // end only once its last rows are stored. A response that is never stored (cut and
    // retried, say) has its words withdrawn by a display reset.
    groups::STREAMING,
    groups::LIVE_EVENTS,
    groups::RUN_CAUSE,
    groups::SUBSCRIBE_LANES,
    groups::SESSION_OUTLINE,
    // A user message stored from a module's send names that module on its display row:
    // the host lands each delivery before handing its message to the runner, so the row
    // is readable with its sender when `message_started` arrives.
    groups::MESSAGE_SENDERS,
    // The owner's plan changes. The module's gateway renders every model request from the
    // plan last applied: the plan's system text in the one `system` block holding the
    // text Claude Code was launched with, and each plan note after its run's starting
    // message, joined to Claude Code's own control message when one stands there
    // (`claude_code::gateway::render`). A change waits for its reconcile point, told
    // meanwhile in plan notes. A due change whose tool names the process already lists
    // applies in the first request of the run that reaches the point: the gateway renders
    // the new definitions and the tool lane runs calls on them. One that adds a tool goes
    // on the process before the next run (Claude Code re-lists its tools, or is started
    // again with `--resume`), since it can call only names it listed. A tool the waiting
    // change removes is refused at the module's per-call gate from acceptance on.
    groups::SESSION_CHANGE,
    groups::PLAN_NOTES,
    // A provider's compatible new tool version, found by background catalog discovery,
    // applies at a reconcile point as a change that keeps the tool names does. Each call
    // names the tool's version and schema digest it was offered under (its `tp2` pin), and
    // a provider that has moved to a new major version refuses it, raising `tool_changed`.
    groups::TOOL_VERSIONS,
    // The applied plan's system text and tools (`runner::plan_view`): the gateway forwards
    // the plan's tools in the plan's order, under the plan's names.
    groups::PLAN_VIEW,
    // The plan's display-only end-of-turn word, served on `session.plan_view` once its
    // plan applies; never sent to the model or matched against a reply.
    groups::TURN_END_WORD,
    // A send that rode a tool result is served as a notice on the user message holding
    // that result, from the ride record the runner keeps, and announced live when it
    // lands. The gateway lands it before it forwards the request that first sends the
    // result, and renders it into every request from that record
    // (`claude_code::gateway::render`); Claude Code's session file never holds it.
    groups::NOTICES,
    // A send may name its run's model by its full id, with an effort level Claude Code
    // names as its variant, and a plan's `model` selects the model of later runs. Before a
    // run's prompt goes to stdin, the module writes the run's model and effort where the
    // mod's `turn.step` hook reads them, and the hook sets them on each of the run's model
    // requests, with no relaunch. The gateway holds a request that doesn't carry them, and
    // its run ends `error` (`claude_code::host`). Only the standard tier is taken: no
    // `service_tier`.
    groups::HEAD_SELECTION,
    // Run limits, held by the module rather than by Claude Code. Each model request's
    // `max_tokens` is the session's output cap, with a fixed thinking budget lowered to
    // fit under it as OpenCode 2 does (`claude_code::gateway::render`). A
    // `tools: []` session's Claude Code starts with no tool, and the gateway serves its
    // main requests, which then offer none. The gateway numbers a run's steps as their
    // responses come whole: the MCP gate refuses a call of the run's last allowed step
    // unrun, and the gateway holds the request after that step and stops the turn, so the
    // run ends `max_steps` (`claude_code::host`). A provider's default system text is the
    // plan's text like any other.
    groups::MAX_STEPS,
    groups::MAX_OUTPUT_TOKENS,
    // `generation.temperature` holds for the run of the send that names it
    // (`runner::temperature`).
    groups::TEMPERATURE,
    groups::NO_TOOLS,
    groups::SYSTEM_TEXT_DEFAULT,
    // `session.stop_all` ends the running turn as an immediate Stop does: Claude Code's
    // interrupt, which also stops each of the run's calls still out in the module's tool
    // lane by its key (`claude_code::mcp::ModuleLane::stop_calls`). Once the turn's end is
    // stored, every tool provider of the plan is asked to stop what it runs for this
    // session (`runner::stop_all`). Other sessions of the module, of any harness, go on.
    groups::STOP_ALL,
    // A person's message queued behind the running turn joins that turn on
    // `session.promote`, as a stdin line Claude Code takes in after the current tool
    // result (`runner::promote`).
    groups::SEND_PROMOTE,
    // Forks are answered by the gateway from the head's kept requests, never by Claude
    // Code itself (`runner::fork::claude_code`).
    groups::FORK_ANSWER,
    // A send's uploads go into its stdin prompt after its text, each as an image or
    // document block holding the upload's bytes (`claude_code::stream::media_block`); a
    // type outside those blocks is refused by name when the send is accepted. A send may
    // carry uploads and no prompt; the first message of the request that carries its
    // files is where it landed (`claude_code::journal`). Reads serve a message's media as
    // Claude Code stored it: a marker in its place on a default read, the `media_ref` of
    // the record made when the message was stored on a `media_refs` read. Like every read
    // of the message, `session.media_read` takes the bytes from Claude Code's session file
    // (the image Claude Code sent, after any downscale of its own), checked against the
    // digest taken when the message was stored; the runner keeps no copy.
    groups::ATTACHMENTS,
    groups::MEDIA_ONLY_SEND,
    groups::MEDIA_REFS,
    // A send may set how long the session is kept after its last activity. Once that
    // has passed, the runner erases what it holds of the session at once, so every read
    // answers `expired`, and stops its Claude Code process. The session's folder, Claude
    // Code's session file in it, is the copy Astrocyte bills from: it is marked done in
    // `roots.json` and deleted only once Astrocyte's acknowledgement lists it and an
    // hour has passed since it was marked done (`claude_code::billing`), checked again on
    // every retention sweep, after a module restart as well.
    groups::RETENTION,
    // The gateway uses the account selected through the routing relay. It reports account
    // limits and matching company-gateway credential refusals to routing; a subscription
    // auth failure follows its own vault handling instead (`crate::routing::Relay`).
    groups::ADMISSION_REPORTS,
    groups::DECISION_ACCOUNTS_ONLY,
    // A tool result's pictures are listed under its call on an exact read that asks for
    // `tool_media: "refs"`; the bytes stay in the host's store and `session.media_read`
    // serves them.
    groups::TOOL_MEDIA_REFS,
    // A reply's output references, resolved once it is stored against the part numbers its
    // own request showed. A call's result is read from the message after it in Claude Code's
    // session file (`runner::output_refs`).
    groups::OUTPUT_REFS,
    groups::SAVED_OUTPUT,
];
pub const OPS_CLAUDE_CODE: &[&str] = &[
    ops::ROLE_DESCRIBE,
    ops::SESSION_BASELINE,
    ops::SESSION_SEND,
    ops::SESSION_SEND_STATUS,
    ops::SEND_STATUS,
    ops::SESSION_READ,
    ops::SESSION_PLAN_VIEW,
    ops::SESSION_HISTORY,
    ops::SESSION_OUTLINE,
    ops::SESSION_HEAD,
    ops::SESSION_RELEASE,
    ops::RUN_RESULT,
    ops::RUN_STATUS,
    ops::RUN_CANCEL,
    ops::SESSION_ADOPT,
    ops::RUN_TOOL_CALLS,
    ops::SESSION_RETRACT,
    ops::SESSION_USER_COMMAND,
    ops::SESSION_USER_COMMAND_STATUS,
    ops::SESSION_SUBSCRIBE,
    ops::SESSION_REFRESH,
    ops::SESSION_REFRESH_POLICY,
    ops::SESSION_FLUSH_PREFIX,
    ops::SESSION_STOP_ALL,
    ops::SESSION_PROMOTE,
    ops::SESSION_FORK_PREPARE,
    ops::SESSION_FORK_ASK,
    ops::SESSION_FORK_END,
    ops::SESSION_UPLOAD_BEGIN,
    ops::SESSION_UPLOAD_APPEND,
    ops::SESSION_UPLOAD_STATUS,
    ops::SESSION_UPLOAD_COMMIT,
    ops::SESSION_MEDIA_READ,
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
];
/// The delivery modes Claude Code sessions take, as OpenCode 2's: a prompt that starts a
/// turn, a steer into the running one, and a send carried by the next tool result a model
/// request sends for the first time. The module's gateway lands that send before it
/// forwards the request, then appends a `tool_result` send's text to the result in every
/// later request, and places a `turn_system` send as a system message right after the
/// message holding the result while the request's model takes such messages
/// (`runner::plan_notes::note_form`), appending it to the result otherwise.
const CLAUDE_CODE_DELIVERY_MODES: &[&str] = &["tool_result", "turn_system", "steer", "idle_start"];

/// The agent runs one prompt at a time and takes no message during a turn. A steer still
/// joins the running run: the module's gateway keeps the model request that follows the
/// running tool call from going out, and the host ends the agent's turn there and sends the
/// steer as the next prompt of the same run (`antigravity::host::steers`). The calls running
/// then are asked to hand back, so that request comes sooner.
pub const GROUPS_ANTIGRAVITY: &[&str] = &[
    groups::TOOL_ROUTES,
    groups::PLANS,
    groups::ADOPT,
    groups::STRUCTURED_OUTPUT,
    groups::SUBMIT_STREAMED_SIBLINGS,
    groups::QUEUE,
    groups::STEER,
    groups::SEND_STATUS,
    groups::RUN_STATUS,
    // What a run waits for, calls that providers hold included, reads the same on
    // `run.status`, `session.head` and the stream (`runner::live_waits`).
    groups::RUN_AWAITS,
    groups::HELD_CALLS,
    groups::RUN_OPS,
    groups::RUN_CANCEL,
    groups::RUN_CANCEL_BY_INTERRUPT,
    groups::DELIVERY_ORDER,
    groups::TRANSCRIPT_READS,
    groups::HOST_HISTORY,
    groups::HISTORY_DISPLAY,
    groups::READ_DISPLAY_FACTS,
    // Each call carries its key, `<step id>/<call id>`, on reads, display rows and live tool
    // events, and the schema pin the module's MCP lane dispatched it under. A plan call's
    // start waits for that dispatch, which records the call's start time; the lane records
    // its finish time when the provider answers.
    groups::CALL_IDENTITY,
    // The plan's named readers (Chat Views, say) are admitted to the session's reads by
    // the shared runner, as on every other host: the head, the journal's raw and display
    // pages, a run's status and the live subscription. Any other module is refused, and a
    // reader is never a sender.
    groups::APP_READERS,
    // The owner's plan changes. A change goes on the running agent at the start of the run
    // that reaches its reconcile point, before the prompt (`antigravity::host`): its tools
    // through the plan-tool server, which tells the agent on each MCP connection and waits
    // until every connection has listed them again, and its system text through the gateway,
    // which renders it over the text the session started with in every request, byte for
    // byte (`antigravity::gateway::system`). Neither the agent's process nor its
    // conversation starts again. Whether the run's first request reaches the point is
    // foretold before the prompt, since the agent reads its tool list then
    // (`antigravity::host::run_start`); a change never applies inside a run (no
    // `mid_run_apply`), and until its point every request keeps the bytes it had.
    groups::SESSION_CHANGE,
    // `notes_until_rebuild` is taken, but no note is ever written: a request to Google has no
    // place inside the chat for a text with the plan owner's authority, as for Gemini on
    // OpenCode 2 and Pi (`runner::plan_notes::note_form`). The change waits for its point, a
    // tool it removes is refused at the module's per-call gate from acceptance on, and one it
    // adds arrives with the change.
    groups::PLAN_NOTES,
    // A provider's compatible new tool version, found by background catalog discovery, goes
    // on the agent at a reconcile point as a change of tools does: its definition through the
    // plan-tool server and its descriptions through the gateway
    // (`antigravity::gateway::tools`). Each call names the version and schema it was offered
    // under (its `tp2` pin), and a provider that has moved to a new major version refuses it,
    // raising `tool_changed`.
    groups::TOOL_VERSIONS,
    // The applied plan's system text and tools (`runner::plan_view`): the agent declares
    // the plan's tools in the plan's order, under the plan's names, and the gateway
    // reports each planner request it forwards as the plan's newest step.
    groups::PLAN_VIEW,
    groups::TURN_END_WORD,
    // A plan's model and effort hold from the next run on: the host starts the agent
    // again on the new route, resuming the same conversation (`antigravity::host`).
    groups::HEAD_SELECTION,
    // Each model request whose reply the agent stored, with Google's own counts: the
    // gateway sees the request, and the journal names the response its step came from.
    groups::STEP_EVENTS,
    // What the steps cost, summed per run and per session from the same counts.
    groups::RUN_USAGE,
    groups::SESSION_USAGE,
    // An automatic message (a finished command, a worker's result) says it is one, whose
    // words it carries, and whether compaction must keep it. The runner keeps the marks
    // beside the send, so the agent has no part in them.
    groups::MESSAGE_MARKS,
    groups::NOTICE_WITH_SPEAKS_FOR,
    groups::NOTICE_KEEP,
    // A send can go to the model with a plan tool's result: the module's tool server puts it
    // at the end of the answer, and the agent stores and repeats it from then on
    // (`antigravity::host::notes`). Reads take it off the tool's words again and name it as a
    // notice of its sender.
    groups::NOTICES,
    // The module's tool server answers a call its provider hands back with the interim
    // result, as it does for Claude Code, and the late result comes as a notice.
    groups::CALL_YIELD,
    groups::NOTICE_YIELD,
    // Either message also lets go a call that its provider holds, for example until a person
    // approves it (`native_tools::held_release`).
    groups::HELD_RELEASE,
    // A run whose session's scope has ended waits a minute for a later epoch of it, and then
    // ends with a reason of its own (`crate::scope_epochs`).
    groups::SCOPE_END_WAIT,
    groups::CLIENT_MESSAGE_ID,
    // The shared runner serves these on every host; each is proven on the real agent
    // (`antigravity::host::tests_real::parity`).
    //
    // A waiting message can be withdrawn until the agent has it: a steer from when a model
    // request is held for it, any other send from when its prompt goes to the agent. A
    // person's queued message joins the running turn on `session.promote`, as a steer does.
    // An interrupting send stops the turn with the agent's own cancel.
    groups::RETRACT,
    groups::RETRACT_OWN_SEND,
    groups::SEND_PROMOTE,
    groups::INTERRUPT,
    groups::INTERRUPT_REASON,
    // `session.stop_all` stops the turn, which cancels its tool calls in the module's tool
    // server, and then asks each tool provider of the plan to stop its work for the session.
    groups::STOP_ALL,
    groups::SEND_IDS,
    groups::HEAD_SENDER,
    groups::HEAD_BACKUP,
    groups::SENDER_SUCCESSION,
    groups::TEMPLATE_DATETIME,
    groups::SYSTEM_TEXT_DEFAULT,
    groups::RICH_UI_STAMP,
    // Words reach readers as the agent streams them, under the id of the step that will
    // store them. A prompt lands on its step before that step is indexed, so its row names
    // its sender when `message_started` arrives.
    groups::STREAMING,
    groups::LIVE_EVENTS,
    groups::RUN_CAUSE,
    groups::SUBSCRIBE_LANES,
    groups::SESSION_OUTLINE,
    groups::MESSAGE_SENDERS,
    // A run's calls are rebuilt at each read from the agent's stored steps, joined to the
    // tool server's records (`runner::tool_calls`).
    groups::RUN_TOOL_CALLS,
    // Google's reason, read by the gateway from the response each step stores.
    groups::FINISH_REASON,
    // The tool server refuses the calls of the run's last allowed step unrun, and the
    // gateway keeps the request that would follow them, so the run ends `max_steps`.
    groups::MAX_STEPS,
    // The gateway lowers each planner request's output limit to the run's, or to routing's for
    // the run's account, never above the agent's own. A reply Google ends at the limit reaches
    // the agent as one that ended normally, since the agent throws away any other; the run
    // says `finish: "length"` from Google's reason (`antigravity::gateway::stream`).
    groups::MAX_OUTPUT_TOKENS,
    // `generation.temperature` holds for the run of the send that names it
    // (`runner::temperature`).
    groups::TEMPERATURE,
    // The agent declares three tools of its own in every request. The gateway takes them out
    // of every request of a session started with `tools: []`, its tool server lists none to
    // the agent, and a call the model makes anyway is refused unrun. A run that asks for
    // `submit_tool` output is offered `submit_result` alone, as on OpenCode 2 and Claude Code.
    groups::NO_TOOLS,
    // The runner reads the tag from the run's final step as the agent stored it: the model's
    // own words, without the numbers and notes the gateway and the tool server add.
    groups::TURN_DIRECTIVES,
    // The runner relays a command from the session's owner to its provider and keeps the
    // replies itself, so the agent never hears of one. It gets no menu entries.
    groups::USER_COMMANDS,
    // The gateway numbers a request only for a session with a compaction provider, and
    // records every number before the request goes out. A step the agent has emptied since
    // is read from the module's saved copy.
    groups::TAG_READ,
    groups::TAG_READ_HISTORY,
    // The gateway's account comes from routing through the runner, which reports an account's
    // limits and backoffs itself.
    groups::ADMISSION_REPORTS,
    groups::DECISION_ACCOUNTS_ONLY,
    // A session that expires or is released is erased with its folder: the agent's own
    // files and the saved copy of its steps. It is billed by payer rows alone, which stay
    // until Astrocyte has read them, so the folder waits for no reader. Its messages aren't
    // backed up, so a policy asking for that is refused `backup_unsupported`.
    groups::RETENTION,
    groups::SESSION_RETENTION,
    // Forks are answered by the gateway from the head's kept requests, never by the agent
    // itself (`runner::fork::antigravity`).
    groups::FORK_ANSWER,
    // A person's pictures go to the agent with the message they were sent with, and it keeps
    // them as files of the chat's folder. A tool's stay in the step of its result. The runner
    // records each when it takes the step in, and reads name them from there
    // (`runner::step_pictures`).
    groups::ATTACHMENTS,
    // Pictures sent without words go to the agent alone, and it stores a prompt without text.
    groups::MEDIA_ONLY_SEND,
    groups::MEDIA_REFS,
    groups::TOOL_MEDIA_REFS,
    // A reply's output references, resolved once it is stored against the part numbers its
    // own request showed. A call's result is read from its own step, without the notes the
    // tool server put at its end (`runner::output_refs`).
    groups::OUTPUT_REFS,
    groups::SAVED_OUTPUT,
];

/// The delivery modes Antigravity sessions take. The agent has no place for a system text in
/// a running turn, so no `turn_system`.
const ANTIGRAVITY_DELIVERY_MODES: &[&str] = &["tool_result", "steer", "idle_start"];

pub const OPS_ANTIGRAVITY: &[&str] = &[
    ops::ROLE_DESCRIBE,
    ops::SESSION_BASELINE,
    ops::SESSION_SEND,
    ops::SESSION_SEND_STATUS,
    ops::SEND_STATUS,
    ops::SESSION_READ,
    ops::SESSION_PLAN_VIEW,
    ops::SESSION_HISTORY,
    ops::SESSION_OUTLINE,
    ops::SESSION_HEAD,
    ops::SESSION_SUBSCRIBE,
    ops::SESSION_REFRESH,
    ops::SESSION_REFRESH_POLICY,
    ops::SESSION_FLUSH_PREFIX,
    ops::RUN_RESULT,
    ops::RUN_STATUS,
    ops::RUN_CANCEL,
    // A head moved here from OpenCode 2 or Claude Code is started with
    // `harness.host_start` and adopted under its plan, as on those hosts.
    ops::SESSION_ADOPT,
    ops::SESSION_RETRACT,
    ops::SESSION_PROMOTE,
    ops::SESSION_STOP_ALL,
    ops::SESSION_RELEASE,
    ops::RUN_TOOL_CALLS,
    ops::SESSION_FORK_PREPARE,
    ops::SESSION_FORK_ASK,
    ops::SESSION_FORK_END,
    ops::SESSION_UPLOAD_BEGIN,
    ops::SESSION_UPLOAD_APPEND,
    ops::SESSION_UPLOAD_STATUS,
    ops::SESSION_UPLOAD_COMMIT,
    ops::SESSION_MEDIA_READ,
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
    ops::SESSION_USER_COMMAND,
    ops::SESSION_USER_COMMAND_STATUS,
];

/// The capability groups a session on `harness` is checked against: Pi's for Pi heads,
/// OpenCode 2's and Claude Code's for their sessions, and the fallback list, [`GROUPS`],
/// for any other harness name.
pub fn groups_for_harness(harness: &str) -> &'static [&'static str] {
    if harness == crate::runner::host::PI {
        GROUPS_PI
    } else if harness == crate::runner::host::OPENCODE2 {
        GROUPS_OPENCODE2
    } else if harness == crate::runner::host::CLAUDE_CODE {
        GROUPS_CLAUDE_CODE
    } else if harness == crate::runner::host::ANTIGRAVITY {
        GROUPS_ANTIGRAVITY
    } else {
        GROUPS
    }
}

/// Whether the runner serving `harness` declares `group`.
pub(crate) fn declares_group(harness: &str, group: &str) -> bool {
    if group == groups::BLOCK_ORDER {
        return block_order_declared(harness, declare_block_order());
    }
    if group == groups::FORK_EFFORT {
        return fork::effort::declared(harness);
    }
    if group == groups::REPLY_METHOD {
        let groups = groups_for_harness(harness);
        return groups.contains(&groups::PLANS) && groups.contains(&groups::PLAN_VIEW);
    }
    if group == stopped_reply::GROUP {
        return stopped_reply::declared(harness);
    }
    if group == groups::ANSWER_CHECK {
        return answer_check::declared(harness);
    }
    groups_for_harness(harness).contains(&group) || hook_groups::declared(harness).contains(&group)
}

/// Copy a host's declared operations or capability groups for `role.describe` or a
/// conformance adapter.
pub fn declared(list: &[&'static str]) -> Vec<&'static str> {
    list.to_vec()
}

/// [`declared`] as the owned strings `role.describe` takes.
fn as_declared(list: &[&'static str]) -> Vec<String> {
    declared(list).into_iter().map(str::to_owned).collect()
}

pub fn declared_host_groups(harness: &str) -> Vec<&'static str> {
    declared_host_groups_with_block_order(harness, declare_block_order())
}

// Keep this on only while every host this runner declares it for announces each block of a
// reply (`block_started`) as it streams, no later than the block's first words and without
// skipping a position. The ordered lane sends words only once every block up to theirs has
// started, so one missing start holds back all later words until the whole reply is
// stored, and readers see the reply arrive in one piece. The module's
// `the_ordered_feed_keeps` tests check this on real OpenCode 2, Pi and Claude Code, the
// `ordered_feed` tests on real Antigravity, and `subscribe/ordered.rs` logs each reply whose
// words were held for long.
const DECLARE_BLOCK_ORDER: bool = true;

fn declare_block_order() -> bool {
    #[cfg(feature = "test-support")]
    if std::env::var_os("THALAMUS_TEST_BLOCK_ORDER").as_deref() == Some("1".as_ref()) {
        return true;
    }
    DECLARE_BLOCK_ORDER
}

fn block_order_declared(harness: &str, enabled: bool) -> bool {
    let announces = matches!(
        harness,
        host::OPENCODE2 | host::PI | host::CLAUDE_CODE | host::ANTIGRAVITY
    );
    if !enabled || !announces {
        return false;
    }
    let groups = groups_for_harness(harness);
    groups.contains(&groups::LIVE_EVENTS) && groups.contains(&groups::READ_DISPLAY_FACTS)
}

fn declared_host_groups_with_block_order(harness: &str, enabled: bool) -> Vec<&'static str> {
    let mut capabilities = declared(groups_for_harness(harness));
    if fork::effort::declared(harness) {
        capabilities.push(groups::FORK_EFFORT);
    }
    if block_order_declared(harness, enabled) {
        capabilities.push(groups::BLOCK_ORDER);
    }
    if declares_group(harness, groups::REPLY_METHOD) {
        capabilities.push(groups::REPLY_METHOD);
    }
    if stopped_reply::declared(harness) {
        capabilities.push(stopped_reply::GROUP);
    }
    if answer_check::declared(harness) {
        capabilities.push(groups::ANSWER_CHECK);
    }
    capabilities.extend(hook_groups::declared(harness));
    capabilities
}

fn host_groups(harness: &str) -> Vec<String> {
    declared_host_groups(harness)
        .into_iter()
        .chain([
            groups::SERVES,
            cortexkit_role_agent_data::PROVIDES,
            groups::HARNESS_MOVE,
            // Every harness's plan tool calls pass one lane, which runs the hooks of a call
            // in the order of their phases.
            groups::ORDERED_HOOK_PHASES,
        ])
        .chain(causes::enabled().then_some("causes"))
        .map(str::to_owned)
        .collect()
}

/// What this runner moves between its own harnesses (`role.describe.harness_move`, runner
/// contract §9.29.1). Thalamus moves a head with its own `harness_move` operations, never
/// as a package, so it lists same-runner `within` pairs and no exports or imports. A reader
/// takes a declared member as the whole list, so every pair this runner moves is named.
fn harness_moves() -> cortexkit_role_llm_runner::harness_move::HarnessMove {
    use cortexkit_role_llm_runner::harness_move::{HarnessMove, HarnessPair};
    HarnessMove::new(Vec::new(), Vec::new()).with_within(vec![
        HarnessPair::new(host::OPENCODE2, host::CLAUDE_CODE),
        HarnessPair::new(host::CLAUDE_CODE, host::OPENCODE2),
        HarnessPair::new(host::OPENCODE2, host::ANTIGRAVITY),
        HarnessPair::new(host::CLAUDE_CODE, host::ANTIGRAVITY),
    ])
}

/// What `role.describe` adds while the deployment keeps sealed history: the store that this
/// runner writes and those it reads, and the operations of a move that leaves the sealed
/// messages there. A chat then also goes to another runner and comes from one, as a package.
/// The pairs of this runner's own harnesses stay in `within`. Pi takes a chat only this way.
/// `own_signs` says whether an imported reply may keep its own section signs here.
fn describe_sealed_history(description: &mut Value, own_signs: bool) {
    use cortexkit_role_llm_runner::harness_move::HarnessPair;
    use thalamus_harness_archive::{HARNESSES as STORE, MODEL_RUNNER};
    let reads = vec![STORE.to_owned(), MODEL_RUNNER.to_owned()];
    let formats = closed::formats::readable(&reads, own_signs);
    let member = cortexkit_role_llm_runner::sealed::SealedHistory::new(STORE, reads);
    let member = member.with_formats(formats);
    description["sealed_history"] = json!(member);
    if let Some(moves) = description["harness_move"].as_object_mut() {
        for direction in ["exports", "imports"] {
            moves.insert(
                direction.into(),
                json!([
                    host::OPENCODE2,
                    host::CLAUDE_CODE,
                    host::PI,
                    host::ANTIGRAVITY
                ]),
            );
        }
    }
    if let Some(within) = description["harness_move"]["within"].as_array_mut() {
        within.extend(
            [host::OPENCODE2, host::CLAUDE_CODE]
                .map(|from| json!(HarnessPair::new(from, host::PI))),
        );
    }
    if let Some(groups) = description["capabilities"].as_array_mut() {
        groups.push(json!(groups::SEALED_HISTORY));
        groups.push(json!(groups::SEALED_FIRST));
    }
    if let Some(ops) = description["majors"][0]["ops"].as_array_mut() {
        ops.extend(harness_move::calls::SERVED.iter().map(|op| json!(op)));
    }
}

/// The `role.describe` of the module serving OpenCode 2 sessions.
pub fn describe_opencode2() -> Value {
    describe_opencode2_with(TURN_SYSTEM_CLEARED)
}

const OPENCODE2_FORK_PROVIDERS: &[&str] = &["anthropic", "openai", "google", "google-antigravity"];

/// [`describe_opencode2`] with turn notes named as `cleared` says ([`TURN_SYSTEM_CLEARED`]).
pub fn describe_opencode2_with(cleared: bool) -> Value {
    serde_json::to_value(delivery_describe_for(host::OPENCODE2, cleared))
        .expect("role.describe is JSON")
}

fn describe_opencode2_contract(
    cleared: bool,
    release_expect: bool,
) -> cortexkit_role_llm_runner::describe::RoleDescribe {
    cortexkit_role_llm_runner::describe::RoleDescribe::new(
        vec![Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            as_declared(OPS_OPENCODE2),
            "alpha",
        )],
        env!("CARGO_PKG_VERSION"),
    )
    .with_capabilities(host_groups(crate::runner::host::OPENCODE2))
    .with_harness_move(harness_moves())
    .with_max_bytes(MAX_BYTES_DEFAULT, MAX_BYTES_MAXIMUM)
    .with_session_capabilities_from(groups::source::ADMISSION)
    .with_delivery_order_modes(note_taking_delivery_modes(cleared))
    .with_retention(RETENTION_MAX_SECONDS, RETENTION_DELETE_WITHIN_MS)
    .with_session_retention(retention::describe_limits(release_expect))
    .with_fork_idle_s(fork::FORK_IDLE_S)
    .with_step_events(step_events::policy())
    .with_extensions(vec![HOST_START_EXTENSION.to_owned()])
    .with_step_hooks(STEP_HOOKS.iter().copied())
}

const PI_FORK_PROVIDERS: &[&str] = &["anthropic"];

pub fn describe_pi() -> Value {
    describe_pi_with(TURN_SYSTEM_CLEARED)
}

/// [`describe_pi`] with turn notes named as `cleared` says ([`TURN_SYSTEM_CLEARED`]).
pub fn describe_pi_with(cleared: bool) -> Value {
    serde_json::to_value(delivery_describe_for(host::PI, cleared))
        .expect("Pi role.describe is JSON")
}

fn describe_pi_contract(
    cleared: bool,
    release_expect: bool,
) -> cortexkit_role_llm_runner::describe::RoleDescribe {
    cortexkit_role_llm_runner::describe::RoleDescribe::new(
        vec![Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            as_declared(OPS_PI),
            "alpha",
        )],
        env!("CARGO_PKG_VERSION"),
    )
    .with_capabilities(host_groups(crate::runner::host::PI))
    .with_harness_move(harness_moves())
    .with_max_bytes(MAX_BYTES_DEFAULT, MAX_BYTES_MAXIMUM)
    .with_session_capabilities_from(groups::source::ADMISSION)
    .with_delivery_order_modes(note_taking_delivery_modes(cleared))
    .with_retention(RETENTION_MAX_SECONDS, RETENTION_DELETE_WITHIN_MS)
    .with_session_retention(retention::describe_limits(release_expect))
    .with_fork_idle_s(fork::FORK_IDLE_S)
    .with_step_events(step_events::policy())
    // `pre_user` runs on every prompt the runner writes and every message the person
    // types into Pi (the extension's input hook), as on OpenCode. Pi heads are started by
    // their own Pi attaching, never by `harness.host_start`, so they list no extension.
    .with_step_hooks(STEP_HOOKS.iter().copied())
}

/// The `role.describe` of the module serving Claude Code sessions. A head is started
/// with `harness.host_start`.
pub fn describe_claude_code() -> Value {
    serde_json::to_value(describe_claude_code_contract(true)).expect("role.describe is JSON")
}

const CLAUDE_CODE_FORK_PROVIDERS: &[&str] = &[fork::claude_code::PROVIDER];

fn describe_claude_code_contract(
    release_expect: bool,
) -> cortexkit_role_llm_runner::describe::RoleDescribe {
    let description = cortexkit_role_llm_runner::describe::RoleDescribe::new(
        vec![Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            as_declared(OPS_CLAUDE_CODE),
            "alpha",
        )],
        env!("CARGO_PKG_VERSION"),
    )
    .with_capabilities(host_groups(crate::runner::host::CLAUDE_CODE))
    .with_harness_move(harness_moves())
    .with_max_bytes(MAX_BYTES_DEFAULT, MAX_BYTES_MAXIMUM)
    .with_session_capabilities_from(groups::source::ADMISSION)
    .with_delivery_order_modes(
        CLAUDE_CODE_DELIVERY_MODES
            .iter()
            .map(|m| (*m).to_owned())
            .collect(),
    )
    .with_retention(RETENTION_MAX_SECONDS, RETENTION_DELETE_WITHIN_MS)
    .with_session_retention(retention::describe_limits(release_expect))
    .with_fork_idle_s(fork::FORK_IDLE_S)
    .with_extensions(vec![HOST_START_EXTENSION.to_owned()])
    .with_step_events(step_events::policy());
    // The runner transforms sends before writing them to Claude Code's stdin.
    description.with_step_hooks(STEP_HOOKS.iter().copied())
}

const ANTIGRAVITY_FORK_PROVIDERS: &[&str] = &[fork::antigravity::PROVIDER];

fn describe_antigravity_contract(
    release_expect: bool,
) -> cortexkit_role_llm_runner::describe::RoleDescribe {
    cortexkit_role_llm_runner::describe::RoleDescribe::new(
        vec![Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            as_declared(OPS_ANTIGRAVITY),
            "alpha",
        )],
        env!("CARGO_PKG_VERSION"),
    )
    .with_capabilities(host_groups(host::ANTIGRAVITY))
    .with_harness_move(harness_moves())
    .with_max_bytes(MAX_BYTES_DEFAULT, MAX_BYTES_MAXIMUM)
    .with_session_capabilities_from(groups::source::ADMISSION)
    .with_step_events(step_events::policy())
    .with_delivery_order_modes(as_declared(ANTIGRAVITY_DELIVERY_MODES))
    .with_retention(RETENTION_MAX_SECONDS, RETENTION_DELETE_WITHIN_MS)
    .with_session_retention(retention::describe_limits(release_expect))
    .with_fork_idle_s(fork::FORK_IDLE_S)
    .with_extensions(vec![HOST_START_EXTENSION.to_owned()])
    .with_step_hooks(STEP_HOOKS.iter().copied())
}

/// The description send admission checks a delivery list against for a session on
/// `harness`: which delivery modes the runner takes, with turn notes named as `cleared`
/// says ([`TURN_SYSTEM_CLEARED`], which [`Runner::delivery_describe`] passes).
pub fn delivery_describe_for(
    harness: &str,
    cleared: bool,
) -> cortexkit_role_llm_runner::describe::RoleDescribe {
    service_tier::describe(
        base_delivery_describe(harness, cleared, true),
        harness,
        service_tier::enabled(),
    )
}

fn base_delivery_describe(
    harness: &str,
    cleared: bool,
    release_expect: bool,
) -> cortexkit_role_llm_runner::describe::RoleDescribe {
    if harness == crate::runner::host::PI {
        describe_pi_contract(cleared, release_expect)
    } else if harness == crate::runner::host::OPENCODE2 {
        describe_opencode2_contract(cleared, release_expect)
    } else if harness == crate::runner::host::CLAUDE_CODE {
        describe_claude_code_contract(release_expect)
    } else if harness == crate::runner::host::ANTIGRAVITY {
        describe_antigravity_contract(release_expect)
    } else {
        describe_contract(host::RunLimitSupport::default())
    }
}

/// Whether `method` belongs to this surface. The wire layer asks this before it looks at
/// the route's harness, and answers "unknown management method" for anything it doesn't
/// recognize. So every op a host's list declares has to be recognized here, whichever
/// host it is: an op added to one host's list and not to [`OPS`] would otherwise be
/// offered by `role.describe` and refused by the frame loop.
pub fn serves(method: &str, _params: Option<&Value>) -> bool {
    OPS.contains(&method)
        || OPS_OPENCODE2.contains(&method)
        || OPS_CLAUDE_CODE.contains(&method)
        || OPS_ANTIGRAVITY.contains(&method)
        || OPS_PI.contains(&method)
        || method == HOST_START_EXTENSION
        || method == export::SESSION_EXPORT
        || method == SESSION_HOLD
        || method == model_change_costs::OP
        || kept_part_ops::OPS.contains(&method)
        || fork::OPS.contains(&method)
        || compaction::COMPACTION_RUNNER_OPS.contains(&method)
}

/// The step-transform hooks this runner calls (`role.describe.step_hooks`).
pub const STEP_HOOKS: &[&str] = &["pre_user", "pre_tool", "post_tool"];

/// The `role.describe` answer: a build-level description, the same for every session.
pub fn describe() -> Value {
    describe_with(host::RunLimitSupport::default())
}

/// `role.describe` for a runner whose host enforces the run limits in `limits`: each of
/// the `no_tools`, `max_output_tokens` and `max_steps` groups is declared only while the
/// host enforces it, so an owner never sends a limit that would be refused.
pub fn describe_with(limits: host::RunLimitSupport) -> Value {
    serde_json::to_value(describe_contract(limits)).expect("role.describe is JSON")
}

fn describe_contract(
    limits: host::RunLimitSupport,
) -> cortexkit_role_llm_runner::describe::RoleDescribe {
    let mut capabilities: Vec<String> = GROUPS.iter().map(|g| (*g).to_owned()).collect();
    for (group, enforced) in [
        (groups::MAX_STEPS, limits.max_steps),
        (groups::MAX_OUTPUT_TOKENS, limits.max_output_tokens),
        (groups::NO_TOOLS, limits.no_tools),
    ] {
        if enforced {
            capabilities.push(group.to_owned());
        }
    }
    capabilities.push(groups::SERVES.to_owned());
    capabilities.push(cortexkit_role_agent_data::PROVIDES.to_owned());
    capabilities.push(groups::HARNESS_MOVE.to_owned());
    capabilities.push(groups::ORDERED_HOOK_PHASES.to_owned());
    if causes::enabled() {
        capabilities.push("causes".to_owned());
    }
    cortexkit_role_llm_runner::describe::RoleDescribe::new(
        vec![Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            OPS.iter().map(|op| (*op).to_owned()).collect(),
            "alpha",
        )],
        env!("CARGO_PKG_VERSION"),
    )
    .with_capabilities(capabilities)
    .with_harness_move(harness_moves())
    .with_session_capabilities_from(groups::source::ADMISSION)
    .with_max_bytes(MAX_BYTES_DEFAULT, MAX_BYTES_MAXIMUM)
    .with_steer_receipt(cortexkit_role_llm_runner::describe::steer_receipt::CONFIRM)
    .with_delivery_order_modes(vec![
        "tool_result".into(),
        "steer".into(),
        "idle_start".into(),
    ])
    .with_retention(RETENTION_MAX_SECONDS, RETENTION_DELETE_WITHIN_MS)
    .with_extensions(vec![HOST_START_EXTENSION.to_owned()])
    // The step-transform hooks this runner calls for every session: `pre_user`, on every
    // prompt it writes and every message a person types into its host, `pre_tool`, on every
    // plan tool call before it goes to its provider, and `post_tool`, on every result of a
    // plan tool before it is cut and written. A planner adds a step item only when each hook
    // it subscribes is listed here.
    .with_step_hooks(STEP_HOOKS.iter().copied())
}

/// A refusal: the `{code, message, detail?}` body of an ERROR frame.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct Refusal {
    pub code: String,
    pub message: String,
    pub detail: Option<Value>,
    #[serde(skip)]
    causes: Option<Box<causes::Entries>>,
}
impl Refusal {
    pub fn new(code: &str, message: &str, detail: Option<Value>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            detail,
            causes: None,
        }
    }
    pub fn invalid(field: impl Into<String>) -> Self {
        let field = field.into();
        Self::new(
            errors::INVALID_PARAMS,
            &format!("invalid or unsupported parameter {field}"),
            Some(json!({ "field": field })),
        )
    }
    fn not_owner(owner: Option<&Owner>) -> Self {
        Self::new(
            errors::SCOPE_OWNER_MISMATCH,
            "only the session's owner may do this",
            owner.map(|o| json!({ "owner": o.principal })),
        )
    }
    pub fn transient(message: &str) -> Self {
        Self::new(errors::TRANSIENT, message, None)
    }
    fn expired(expired_at_ms: u64) -> Self {
        Self::new(
            errors::EXPIRED,
            "the session's retention expired",
            Some(json!({ "expired_at_ms": expired_at_ms })),
        )
    }
}
/// Whether something couldn't be stored because this computer has no room left.
fn is_full_disk(error: &(dyn std::error::Error + 'static)) -> bool {
    use cortexkit_store::StoreError;
    use std::io::{self, ErrorKind};
    let full = |error: &io::Error| {
        matches!(
            error.kind(),
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded
        )
    };
    if let Some(error) = error.downcast_ref::<StoreError>() {
        return match error {
            StoreError::Io(error) => full(error),
            error => error.is_storage_full(),
        };
    }
    if let Some(error) = error.downcast_ref::<rusqlite::Error>() {
        return cortexkit_store::sqlite_error_is_storage_full(error);
    }
    error.downcast_ref::<io::Error>().is_some_and(full)
}

impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        if let Some(frozen) = error.downcast_ref::<crate::agent_data::freeze::Frozen>() {
            return frozen.clone().into();
        }
        // A message the harness changed under a served id is refused by name, with only
        // its id, so the caller reads it again under a new lineage instead of retrying.
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error.as_ref());
        while let Some(current) = source {
            if let Some(store::entries::EntryError::ServedBytesChanged { mid }) =
                current.downcast_ref::<store::entries::EntryError>()
            {
                return Self::new(
                    errors::SERVED_BYTES_CHANGED,
                    "a message changed in the harness's store since it was served",
                    serde_json::to_value(errors::ServedBytesChangedDetail::new(mid.clone())).ok(),
                );
            }
            if is_full_disk(current) {
                return Self::new(
                    errors::TRANSIENT,
                    "This computer's disk is full. Free some space, then try again.",
                    Some(json!({"cause": "disk_full"})),
                );
            }
            source = match current.downcast_ref::<rusqlite::Error>() {
                Some(rusqlite::Error::SqliteFailure(_, Some(code)))
                    if code == errors::SESSION_HELD_ELSEWHERE =>
                {
                    return Self::new(
                        errors::SESSION_HELD_ELSEWHERE,
                        "session lives on another computer or is archived",
                        None,
                    );
                }
                Some(rusqlite::Error::ToSqlConversionFailure(inner)) => Some(inner.as_ref()),
                _ => current.source(),
            };
        }
        Self::transient(&error.to_string())
    }
}

/// What the daemon stamped on the route a request arrived on.
#[derive(Clone, Debug)]
pub struct Binding {
    pub identity: BindIdentity,
    pub principal: Option<Principal>,
    pub stamp: Option<ScopeStamp>,
    /// The role versions the consumer declared when it opened the route.
    pub role_versions: Option<BTreeMap<String, String>>,
    /// Only this route's reader has opted in to neutral speaker labels.
    pub neutral_roles: bool,
    pub spend_keys_exhausted: bool,
    /// The daemon marked the session route as an app of the person.
    pub person_app: bool,
}
impl Binding {
    /// Whether the caller opened this route as a compaction provider calling the runner
    /// (`compaction-runner/v1`), whose replies are the bare answer object.
    pub fn serves_compaction_provider(&self) -> bool {
        self.role_versions.as_ref().is_some_and(|roles| {
            roles
                .get(compaction::COMPACTION_RUNNER_ROLE)
                .map(String::as_str)
                == Some(compaction::COMPACTION_RUNNER_VERSION)
        })
    }

    /// Give new sessions on this route `folder`, as a scope owner does through the
    /// scope's folder. A binding without a scope gets a worker scope owned by core.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_folder(&mut self, folder: impl AsRef<std::path::Path>) {
        let stamp = self.stamp.get_or_insert_with(|| {
            ScopeStamp::new(
                Principal::Reserved {
                    module_id: "prefrontal-core".into(),
                },
                "agent-scope",
                1,
                subc_protocol::scope::ScopeKind::Worker,
            )
        });
        stamp.workdir = Some(folder.as_ref().to_string_lossy().into_owned());
    }

    /// The session folder the scope's owner chose. A route's binding names no project,
    /// so a route whose scope gives no folder has none.
    pub fn project_root(&self) -> Option<&std::path::Path> {
        self.stamp
            .as_ref()
            .and_then(|stamp| stamp.workdir.as_deref())
            .map(std::path::Path::new)
    }

    /// The session reference (llm-runner contract §14.1, crate 0.7.0 and later; not
    /// the folder-based `session_ref_v1`): this runner's module id, the harness and the
    /// session, never the project folder, so every spelling of one folder names the
    /// same session. Pi bindings use the separate Pi module identity rather than the
    /// OpenCode module's principal.
    pub fn session_ref(&self) -> Result<String, Refusal> {
        Ok(route_session_ref(self.harness(), &self.identity.session))
    }
    fn harness(&self) -> &str {
        self.identity.harness.as_str()
    }
    /// The caller's daemon-attested module identity. A `direct` or unverified caller
    /// has none and can never be a session's owner.
    pub fn attested(&self) -> Option<&Principal> {
        self.principal
            .as_ref()
            .filter(|p| matches!(p, Principal::Reserved { .. }))
    }

    /// Whether the route's scope stamp names a flow or a run, so the route acts for that
    /// flow or run rather than for the scope's owner.
    fn carried_by_flow_or_run(&self) -> bool {
        self.stamp.as_ref().is_some_and(|stamp| {
            stamp.attributes.flow_id.is_some() || stamp.attributes.run_id.is_some()
        })
    }
}

pub fn route_session_ref(harness: &str, session: &str) -> String {
    crate::move_sessions::session_ref(crate::MODULE_ID, harness, session)
}

/// The project root as the daemon spells it on every route bind (`cortexkit-paths`'s
/// project-root id, the daemon's own function). Every session identity shared with
/// other modules (the session reference in reads, notices and provider routes) is
/// computed from this spelling, so a session admitted as `/var/x` is the same session
/// a provider reads as `/private/var/x`. What the host itself sees (its working
/// directory and plugin binding) keeps the admitted spelling.
///
/// A root the function cannot resolve (a permission error, a symlink loop) or whose
/// resolved spelling is not UTF-8 is refused, never passed on as given: the daemon
/// could not canonicalize it for a bind either, so a session keyed under it would
/// carry an identity no provider can bind to. The refusal is retryable, because a
/// permission or filesystem fault can clear.
pub fn canonical_root(root: &std::path::Path) -> Result<String, Refusal> {
    let unresolved = |reason: &str| {
        tracing::warn!(target: "runner", reason = "project_root_unresolved", detail = reason, "request refused: the project root cannot be resolved");
        Refusal::transient("the session's project root cannot be resolved")
    };
    let id = cortexkit_paths::ProjectRootId::from_path_allowing_missing(root)
        .map_err(|error| unresolved(&error.to_string()))?;
    id.as_path()
        .to_str()
        .map(str::to_owned)
        .ok_or_else(|| unresolved("not_utf8"))
}

/// A session's owner principals: the attested principal of the route that admitted it,
/// and the owner of that route's scope stamp. Either is admitted as the owner, but only on
/// a route outside any flow or run: a route a flow or run carries acts for that flow or
/// run, never as the scope's owner, whoever's principal it attests. Such a route gets
/// only what the plan grants it by name, as a reader or sender.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Owner {
    pub principal: Principal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_owner: Option<Principal>,
}
impl Owner {
    fn admits(&self, binding: &Binding) -> bool {
        !binding.carried_by_flow_or_run()
            && binding.attested().is_some_and(|p| {
                crate::module_identity::same_principal(p, &self.principal)
                    || self
                        .scope_owner
                        .as_ref()
                        .is_some_and(|owner| crate::module_identity::same_principal(p, owner))
            })
    }
}

/// A durable stream position, with an opaque restore identity after the first scrub.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<String>,
    pub wal_seq: u64,
    pub sub_index: u64,
    /// The session the cursor was issued for ([`Cursor::session_of`]). Positions are
    /// numbered per session, so one session's position can name another event in
    /// another session. Absent on cursors issued before it was kept, which are taken to
    /// be the session's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}
impl Cursor {
    pub fn to_head(&self) -> Map<String, Value> {
        match serde_json::to_value(self) {
            Ok(Value::Object(map)) => map,
            _ => Map::new(),
        }
    }

    /// How a cursor names the session `session_ref`: a short digest, so the reference
    /// itself never travels in a cursor a reader stores.
    pub(crate) fn session_of(session_ref: &str) -> String {
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(format!("{session_ref}:cursor"));
        digest[..8].iter().map(|b| format!("{b:02x}")).collect()
    }
}

/// The runner's record of one session lineage.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionRecord {
    pub harness: String,
    pub project_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    live_folder: Option<follows_folder::EpochFolder>,
    pub session: String,
    pub lineage: String,
    pub lineage_no: u64,
    /// Persisted by the session transaction, independently of callers' snapshots.
    #[serde(default)]
    pub history_version: u64,
    /// Host entries the runner must never count or render, even when the host still
    /// keeps them in its own transcript.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    excluded_message_ids: std::collections::BTreeSet<String>,
    /// Those of `excluded_message_ids` that a stop left out, written with them
    /// ([`stopped_reply`]): the unfinished reply of a stopped run, and a harness's own
    /// sentence about the stop. What a restart left behind keeps its ordinal in the window
    /// the compaction provider reads; what a stop left out never has one.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    stopped_message_ids: std::collections::BTreeSet<String>,
    pub owner: Owner,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hold: Option<hold::State>,
    /// True when the daemon stamped this session's own scope as a head scope: the
    /// session is a long-lived agent a person talks to. The routing relay tells the
    /// router so on each account question (`head_turn`), and the router ranks a head's
    /// turn before background work when accounts are busy. The stamp is the only source:
    /// nothing infers it from the host, the plan or the owner. An older build drops the
    /// mark when it rewrites the record; the next send or refresh under the session's
    /// own scope restores it from the daemon's stamp.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub head_scope: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    billing_owner: Option<cortexkit_role_llm_runner::BillingOwner>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    billing_owner_changed: bool,
    /// The manager caller key the private host is launched under.
    pub key: String,
    pub launch: host::Launch,
    #[serde(skip)]
    pub launch_commit: host::LaunchCommit,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<SessionHandle>,
    /// Where the host keeps this session's messages, learned when it launched. Kept
    /// while the host is stopped: the runner reads message bodies from there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<store::harness_content::ContentLocator>,
    /// The private process was stopped without ending its retained native session.
    #[serde(default)]
    pub parked: bool,
    /// A crash-tail reconciliation deferred until this parked host is needed.
    #[serde(default)]
    pub parked_recovery: bool,
    /// The open repaired this session's numbers, because the store was replaced by an older
    /// copy or the computer stopped without a clean stop, and gave it a new history line.
    /// Its host may hold messages the store lacks. A session with work left is recovered at
    /// the start. For any other, this alone starts no host, and it can stay set for days:
    /// the first operation that needs the host takes those messages in before it numbers
    /// or sends anything, and clears this
    /// ([`Runner::finish_restore_recovery`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub restore_recovery: bool,
    #[serde(default)]
    pub registrations: Vec<Registration>,
    /// The plan generation `registrations` were written for: the tools' providers are
    /// known for that plan only. Absent on records written before it was kept, and dropped
    /// by an older build that rewrites the record, which both read as "not known": a
    /// reader that states a tool's provider as fact (`session.plan_view`) serves it only
    /// when this is the generation in force.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registrations_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_identity: Option<String>,
    #[serde(default)]
    pub senders: Shared<Vec<cortexkit_role_llm_runner::delivery_order::PlanSender>>,
    /// The plan's readers (llm-runner `app_readers`), from the latest accepted plan like
    /// `senders`. Absent keeps this runner's own read admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readers: Option<Vec<String>>,
    /// The end-of-turn word of the plan in force (llm-runner `turn_end_word`), served on
    /// `session.plan_view` and nowhere else: display data, never model input. Replaced
    /// whenever a plan applies, by the new plan's word or by none. Absent when that plan
    /// carries none. A build from before the group ignores it on read and drops it when it
    /// rewrites the record, so after such a rollback the view leaves the word out until
    /// the next plan applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_end_word: Option<String>,
    /// The applied plan's display method, never part of a host request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_method: Option<reply_method::ReplyMethod>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    answer_check: Option<cortexkit_role_llm_runner::answer_check::AnswerCheck>,
    pub baseline: Baseline,
    pub admission_send_id: String,
    /// Send members frozen at admission, which later sends must repeat or omit.
    #[serde(default)]
    pub frozen: Shared<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) retention_policy: Option<retention::FrozenPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub released: Option<cortexkit_role_llm_runner::session_retention::Released>,
    /// The owner deleted the unused sealed history that a move left in the source harness.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) release_kept_history: bool,
    pub last_activity: u64,
    #[serde(default)]
    pub launches: u64,
    /// Set once retention expired and the tombstone was written; the lineage serves
    /// `expired` from then on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expired_at: Option<u64>,
    /// The plan's compaction item. The provider's state for the session is kept apart
    /// (`neutral::store`), since its view (the provider's edits over the transcript) can
    /// be several megabytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<crate::neutral::session::Item>,
    /// Old builds ignore the serving facts and may drop them on rewrite.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    serving_facts: Option<Box<effort_catalog::ServingFacts>>,
    /// How many times this admission's lineage was replaced; lineage ids the runner
    /// mints after admission name it, so none repeats.
    #[serde(default)]
    pub lineage_generation: u64,
    /// The model the host reported running this session's prompts with, recorded at
    /// each launch. Absent when the host could not name one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_model: Option<crate::management::OpenModel>,
    /// The model a run whose send names none runs under, on a harness declaring
    /// `head_selection` ([`head_selection`]): the latest switch from the plan or the host.
    #[serde(
        default,
        skip_serializing_if = "head_selection::HeadSelection::is_empty"
    )]
    pub head_selection: head_selection::HeadSelection,
    /// The plan's `render_tags`, frozen with it: whether the session's tags are
    /// rendered to the model. Tags are assigned and served either way.
    #[serde(default)]
    pub render_tags: bool,
    /// A head started by `harness.host_start` that no `session.adopt` has taken over
    /// yet. Host start runs outside the role, so the session has no recorded owner for
    /// adopt: the first caller to adopt it with the applied plan is
    /// recorded as its owner, and a plan other than the applied one is refused
    /// `plan_drift` whoever sends it. Until then `owner` holds host start's caller,
    /// which admits its reads.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub awaiting_adopt: bool,
    /// The first host history read has not reached its end. Older records omit this
    /// member and keep serving their history normally after an upgrade.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub history_intake_open: bool,
    /// This session record's incarnation (llm-runner 0.8): minted when the record is
    /// created, and new whenever a session id's record is discarded and the session
    /// moves in again, so a reader's cached pages from before never bind to it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub incarnation: String,
    /// Why the session ended for good: its host no longer holds it, or its history can
    /// no longer be read. A failed relaunch never sets it (see `relaunch_failure`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_reason: Option<String>,
    /// Why the last relaunch of this session's host failed in a way retrying the same
    /// launch can't fix. llm-runner never lets a runner end a session for a failed
    /// relaunch: the host stays parked, each later send tries the relaunch again, and a
    /// send whose relaunch still fails ends its run `error` with `host_relaunch_failed`
    /// before any model request. A relaunch that succeeds clears it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relaunch_failure: Option<String>,
    /// The host message whose tool results a model request last carried `tool_result`
    /// sends on, on a host whose plugin asks the module for each model request's tools,
    /// system text and the sends that go out appended to a tool result before sending it
    /// (`land_request_rides`): a later request
    /// carrying the same results sends them again, so no other send lands on them then. A
    /// request that carried no send records nothing, so it costs no write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_result_step: Option<String>,
    /// What the session's Anthropic auth plugin reported about turn notes (`turn_system`
    /// delivery, [`turn_notes`]): which models take them, and the model of the newest
    /// model request. Absent until a report or a model request names a model.
    #[serde(default, skip_serializing_if = "turn_notes::Support::is_empty")]
    pub turn_notes: turn_notes::Support,
    /// A head started by `harness.host_start`: a person drives it through `opencode
    /// attach`, so its host is never parked for being idle.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub head: bool,
    /// When this runner began hosting the head (runner clock, ms). A user message its
    /// host created before then is history the head arrived with: it is stored and
    /// numbered, but it is no person's turn on this runner, so it starts no run. `None`
    /// on records from before this was kept, whose user messages all count as turns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hosted_since: Option<u64>,
    /// The owner's pending mid-session change and recent change requests
    /// (`session_change`), absent on a session that never received one. Boxed: session
    /// records are held by value across many nested async calls, and the pending plan
    /// inline would grow each of those futures.
    #[serde(default, skip_serializing_if = "session_change::ChangeState::is_empty")]
    pub change: Box<session_change::ChangeState>,
    /// The plan's step-transform items in effect; each prompt passes their `pre_user`
    /// hooks before it is written. Absent when the plan has none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) step_items: Vec<step_transform::StepItem>,
    /// The user's own permissions in the plan in effect (`plan.user_grants`): which
    /// step-transform provider may replace the results of which tools. Without its grant
    /// here a `replace` is refused, so a record that lost them takes nothing away from the
    /// user's protection.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "step_transform::stored_grants"
    )]
    pub(crate) user_grants: Vec<cortexkit_role_step_transform_provider::grant::UserGrant>,
    /// The calls whose keys another runner minted, imported with the session by
    /// `ck-thalamus-harness move-sessions` ([`call_identity::ImportedCalls`]). Empty for a
    /// session this module has always hosted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub imported_calls: Vec<call_identity::ImportedCalls>,
    /// Whether reads serve this session's server fallback facts (`model_fallback` and an
    /// assistant reply's `host_parts`, display rule 7 in `store::display_rules`). Set when
    /// the record is first written, since every page of a new session is served with
    /// them, or by the write that raises the history version of an older session in
    /// which a read found such a reply ([`Runner::serve_found_server_fallback`]). Until
    /// then reads serve the bytes from before, so the facts never appear under a history
    /// version a reader already holds. The store keeps it once set, whatever a writer's
    /// copy holds (`Tx::put_session`). A build from before it ignores it on read and may
    /// drop it when it rewrites the record; the next read that finds such a reply then
    /// raises the version once more.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) serves_server_fallback: bool,
    /// Whether a module ever replaced text of a message of this session. Until one does, a read
    /// that asks for no display facts and the live stream look nobody up. A build from before
    /// it may drop it: those two then name nobody until the next message is changed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) changed_messages: bool,
    /// The message number after which a reply keeps its own section signs ("§ 433 BGB"), in the
    /// chat, for the compaction provider and in requests ([`reply_text::Replies`]). `None`:
    /// every reply loses them. A chat in a person's own app starts with 0, any other one gets
    /// its number at a step (`Store::begin_own_signs`). Builds without this member can't
    /// recognise such a reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) signs_after: Option<u64>,
    /// Whether a reply was stored that the older rule for section signs would change. The store
    /// sets it with the message (`Tx::note_own_signs`), and only such a chat needs a reader that
    /// keeps a reply as it is served.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) own_signs: bool,
}

struct RequestRoute {
    model: Option<cortexkit_role_compaction::setup::ModelRef>,
    effort_change_cache: Option<bool>,
    run_id: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendState {
    Accepted,
    Retracted,
    Superseded,
    Expired,
}

/// One accepted `session.send`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SendRecord {
    #[serde(default)]
    pub directives: Option<Vec<cortexkit_role_llm_runner::directives::DirectiveName>>,
    pub send_id: String,
    #[serde(default)]
    pub sender: Option<String>,
    pub lineage: String,
    /// Digest of each request member, so a reused `send_id` names the differing field.
    pub fields: BTreeMap<String, String>,
    pub delivery: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordered: Option<delivery::OrderedSend>,
    pub run_id: String,
    pub delivery_id: String,
    pub state: SendState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered: Option<Delivered>,
    pub first: bool,
    pub accepted_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile_deadline_ms: Option<u64>,
    /// The due time and failure of a never-handed send waiting only on its host.
    /// Kept across restarts so recovering a host cannot restart the five-minute wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_wait: Option<host_wait::HostWait>,
    /// Whether the send waits here while its plan's limit is used up ([`plan_wait`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub wait_for_account: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub refuses_limit: bool,
    /// A pending send held for a host update, for startup recovery or for its plan's reset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_awaits: Option<Box<cortexkit_role_llm_runner::awaits::RunAwaits>>,
    /// The prompt, kept only until the host ledger holds it in a receipt, so a crash
    /// between this record and the handoff can still hand it over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// How many bytes the prompt has. It stays when the prompt goes, for the size of the run's
    /// first request ([`request_size`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_bytes: Option<u64>,
    /// The modules that the user allowed to replace text of the message and that did, in that
    /// order (llm-runner `changed_by`): served with the message this send wrote. The runner
    /// keeps nothing of the text from before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_by: Vec<String>,
    /// The caller's own id for the user message this send writes, shown on that
    /// message's display row (the `client_message_id` group).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
    /// The caller's routing decision (`route_decision_id`), for the run this send starts,
    /// even when that run starts later than the send (an ordered send).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_decision_id: Option<String>,
    /// An explicit tier. An absent request stays unresolved until a waiting send lands.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_tier: Option<service_tier::ServiceTier>,
    /// The temperature that the run this send starts gets (`generation.temperature`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    /// Whether the run this send starts reasons against a deadline ([`persistent`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub persistent: bool,
    /// The agent the daemon attributed this send to, even if it starts a run later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// A queued send has no run yet to keep the schema it requested.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_request: Option<structured::Frozen>,
    /// The delivery id whose routing decision was checked before handing over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_checked: Option<String>,
    /// The exact surviving turn this send must stop before it can start its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interrupt_target: Option<send::InterruptTarget>,
    /// Accepting an interrupt against an active run starts its stop, even while the
    /// new run remains pending. This stays true after the stop intent is settled.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interrupt_started: bool,
    /// The model the run this send starts runs under, on a harness declaring
    /// `head_selection`: the send's own model, else the session's selection when the send
    /// was accepted. Its delivery asks the host to run under it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<thalamus_harness::ledger::RunModel>,
    /// Whose words the send carries, or that it is the sending module's own automatic
    /// message (the `message_marks` group): served beside the sender of the message the
    /// send wrote, or of the notice it rode as. Kept here, never in the stored message.
    #[serde(default, skip_serializing_if = "unmarked")]
    pub marks: cortexkit_role_llm_runner::message_marks::MessageMarks,
    /// The send's run was stopped at its start, before any model request reached the
    /// provider, because its host's process didn't offer the plan's tools, and the send
    /// went to the host again as a new run (`Host::redelivers_aborted_start`). It goes
    /// again only once: a run it starts that is stopped the same way ends there.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub redelivered: bool,
    /// Pi's durable successor-turn intent; older builds ignore this optional member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pi_replay: Option<pi_replay::Replay>,
    /// The send's words provably never reached a host and can no longer reach one: it is
    /// answered `not_delivered` with this reason, so its sender may send the words again as
    /// a new send. Written in the same store write that ends the send, which also clears
    /// its kept prompt and retires its ledger request, and always beside `delivered:
    /// not_sent`. A build without this member ignores it and answers from `delivered` as
    /// it always did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_delivered: Option<NotDelivered>,
    /// Whether the send's `notice` mark makes the message it wrote a notice in compaction
    /// entries even when the session's owner sent it (`notice_origins`). Set for a
    /// notice-marked send when it is accepted. A record written before this field
    /// existed never has it, so its message keeps the entry digest it was mapped and
    /// served under: the owner's plain sends map as turns there, marked or not.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub notice_maps: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    reminder: bool,
}

/// Why a send was answered `not_delivered` ([`SendRecord::not_delivered`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotDelivered {
    /// One of llm-runner's `not_delivered` reasons (`send::REASON_*`).
    pub reason: String,
}

fn unmarked(marks: &cortexkit_role_llm_runner::message_marks::MessageMarks) -> bool {
    *marks == Default::default()
}

/// One run: started by a queue or interrupt send (or a steer with no run active), and
/// joined by later steers.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunRecord {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held_calls: Vec<cortexkit_role_llm_runner::run::HeldCall>,
    /// Restart waits are stored alongside the live state so that an older build can
    /// still recover the run as active rather than mistake the wait for an ending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart: Option<restart::Restart>,
    /// The producing run's frozen tag-rendering policy, independent of later plans.
    #[serde(default)]
    pub tag_rendered: bool,
    #[serde(default)]
    pub directives: Vec<cortexkit_role_llm_runner::directives::DirectiveName>,
    pub run_id: String,
    pub lineage: String,
    pub send_id: String,
    /// Delivery authority fixed when this run was recorded. Older runs have no
    /// scope even if their session now has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<crate::management::SessionScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_hold: Option<crate::routing::PlacedHold>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spend_checks: Option<spend_check::Checks>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub refuses_limit: bool,
    /// `pending` until its prompt lands, then `active`, then a terminal state.
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Value>,
    /// Internal run-ending diagnostics; not part of the published result shape.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_detail: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub causes: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_ceiling: Option<cortexkit_role_llm_runner::errors::ContextCeilingDetail>,
    #[serde(default)]
    pub calls: Vec<cortexkit_role_llm_runner::tool_calls::RunToolCall>,
    #[serde(default)]
    pub call_cursors: BTreeMap<String, usize>,
    #[serde(default)]
    pub calls_lineage_changed: bool,
    /// The host id of the user message that started the run, once it landed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_message: Option<String>,
    /// The first stored assistant reply that could be named by a step hint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_reply: Option<String>,
    #[serde(default)]
    pub steers: Vec<String>,
    #[serde(default)]
    pub cancel_requested: bool,
    /// A person asked for the cancel. It holds once said, whatever a later cancel says.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stopped_by_person: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<u64>,
    /// The structured-output result fixed at the run's end. Readers also derive an
    /// absent result for endings written by older builds that did not record one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_output: Option<Value>,
    /// The run's admitted schema bytes and enforcement. Unknown JSON members are
    /// ignored by older builds, so this addition does not raise the store version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_request: Option<structured::Frozen>,
    /// Accepted journal-ordered submits, committed before the execute is answered.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub accepted_submits: Vec<structured::AcceptedSubmit>,
    /// The rich UI stamp of the plan in effect when the run started. A mid-run
    /// apply can stamp later steps but does not change this start stamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rich_ui: Option<cortexkit_role_llm_runner::rich_ui::RichUiStamp>,
    /// Stamp changes in apply order. Older run records omit this list; older readers
    /// ignore it and can still decode the rest of the run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    rich_ui_steps: Vec<rich_ui::StepStamp>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "reply_method::decode_optional"
    )]
    reply_method: Option<reply_method::ReplyMethod>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    reply_method_steps: Vec<reply_method::StepStamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turn_end_stamp: Option<Box<turn_end_stamp::Recorded>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reminded: Option<Box<answer_check::Reminder>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    answered: Option<Box<answer_check::Answered>>,
    /// The caller's routing decision the run was started under (`route_decision_id`),
    /// fixed for the run: routing answers the run's account requests for that decision,
    /// and a send joining the run may not name another one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_decision_id: Option<String>,
    /// The joining-send check compares with the request, not the router's choice.
    #[serde(
        default,
        skip_serializing_if = "service_tier::ServiceTier::is_standard"
    )]
    pub requested_tier: service_tier::ServiceTier,
    /// The first routing answer for a non-standard request. An explicit Standard here
    /// means routing chose no upgrade, rather than that it has not answered yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_tier: Option<service_tier::ServiceTier>,
    /// The temperature that the run's send asked for ([`temperature`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<temperature::Temperature>,
    /// Whether the run reasons against a deadline ([`persistent`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub persistent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routed_limits: Option<run_params::RoutedLimits>,
    /// The run's model, fixed at admission on a `head_selection` harness or recorded
    /// when the host binds the turn. A send joining the run may not name another one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<thalamus_harness::ledger::RunModel>,
    /// The catalog answer fixed before the run starts. A run written by an older
    /// build has no answer, so an effort change rides rather than keeping the cache.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_change_cache: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model_change: Option<Box<model_change::OpenChange>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    model_boundaries: Vec<model_change::Boundary>,
    /// The session cache policy the run renders under ([`cache_policy`]): the session's
    /// latest accepted request as the run starts, fixed then, so a refresh reaches the
    /// next run and never this one. Absent when the run started without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<cortexkit_role_llm_runner::cache::Cache>,
    /// The plan generation whose hooks the run started with: the latest accepted one as the run
    /// starts (`step_transform::in_force`). Absent on a run of a build that didn't record it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_generation: Option<u64>,
    /// The model-catalog trust period the run was admitted in, on a host whose requests
    /// the module checks one by one. Its requests go out only while that period lasts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<catalog_trust::Held>,
}
impl RunRecord {
    pub fn terminal(&self) -> bool {
        !matches!(self.state.as_str(), "pending" | "active")
    }
}

pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RunnerMode {
    Managed,
    Personal,
}

mod personal_chat;
#[cfg(test)]
mod personal_isolation_tests;
pub use personal_chat::{PersonalCatalog, PersonalChat, PersonalListing};
mod personal_request;

pub struct Runner {
    pub(crate) self_ref: std::sync::Weak<Runner>,
    mode: RunnerMode,
    kept_parts: std::sync::OnceLock<Arc<kept_part_ops::Service>>,
    pub store: Store,
    ledger: crate::management::SharedLedger,
    /// Delivery receipts, read without holding `ledger` or the store's writer: a plain
    /// read of a receipt needs neither.
    receipts: thalamus_harness::ledger::Receipts,
    pub hosts: BTreeMap<String, Arc<dyn host::Host>>,
    pub serves: Arc<serves::State>,
    plans: Option<Arc<dyn Provider>>,
    pub billing: std::sync::RwLock<Option<Arc<billing::Billing>>>,
    tracker_catalog: std::sync::OnceLock<billing::TrackerCatalog>,
    locks: Mutex<BTreeMap<String, Arc<session_lock::SessionMutex>>>,
    sweep_skips: Mutex<BTreeMap<String, SweepSkip>>,
    /// The cleanup tasks sweeps started, for tests that wait for them between ticks.
    #[cfg(test)]
    sweep_cleanups: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// Which sessions the watcher's sweep visits on a tick ([`SweepSets`]).
    sweep_sets: Mutex<SweepSets>,
    spend_reasks: spend_resume::Reasks,
    held_steps: spend_wait::HeldSteps,
    fork_base_reconciliation: Mutex<fork::BaseReconciliation>,
    send_gates: Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>,
    pub observation_errors: Mutex<BTreeMap<String, String>>,
    /// Per session on a host its holder keeps, the open runs that host has gone quiet on
    /// (idle, nothing new stored) for at least the idle backstop's wait, and for how long.
    /// On such a host the backstop doesn't end the run, since only the host's own evidence
    /// may; health names it instead ([`Runner::held_stall_reason`]).
    held_stalls: Mutex<BTreeMap<String, (Vec<String>, u64)>>,
    stalled_starters: Mutex<BTreeMap<String, delivery::StarterStall>>,
    /// The sessions with a wait for their host that is past its time ([`host_wait`]).
    overdue_waits: Mutex<BTreeMap<String, host_wait::Overdue>>,
    /// Sessions of a restored store whose repair waits until their host's history can be
    /// read ([`Runner::restore_lost`]); recovery repairs each ([`restored`]).
    restore_pending: Mutex<BTreeMap<String, restored::Pending>>,
    pub wake: Arc<tokio::sync::Notify>,
    pub(crate) stream_discard_wake: Arc<tokio::sync::Notify>,
    pub(crate) stream_discard_watch_wake: Arc<tokio::sync::Notify>,
    /// The chats without harness data that somebody asked for ([`returning`]).
    returning: returning::Asked,
    clock: Clock,
    #[cfg(any(test, feature = "test-seams"))]
    clock_advance: std::sync::atomic::AtomicU64,
    /// Set by a module start, and empty for an offline command ([`steady_clock`]).
    steady_clock: std::sync::OnceLock<steady_clock::SteadyClock>,
    /// Set by a module start ([`Runner::save_outputs_below`]).
    saved_outputs: std::sync::OnceLock<Arc<crate::native_tools::saved_outputs::Keeper>>,
    pub compaction: std::sync::RwLock<Option<Arc<Compacting>>>,
    pub recovery: Mutex<events::Recovery>,
    recovery_changed: tokio::sync::Notify,
    /// The report queues of plugins that keep one ([`outbox`]).
    outbox: outbox::Outboxes,
    /// Sessions whose held message bodies were already checked against the harness's
    /// store in this process; see [`Runner::release_held`].
    released: Mutex<std::collections::HashSet<String>>,
    /// Per session, where the reseal pass ([`Self::reseal_replies`]) got to and when it
    /// may try again after a failed batch, so a failure never restarts it from the first
    /// reply on the next sweep.
    resealing: Mutex<std::collections::HashMap<String, Reseal>>,
    /// Per session, when the media backfill ([`Self::backfill_media`]) may try again after
    /// a step that couldn't read OpenCode 2; its progress itself is in the store.
    media_backfill_retry: Mutex<std::collections::HashMap<String, std::time::Instant>>,
    /// Set once the media backfill is recorded finished, so later sweeps skip it.
    media_backfill_done: std::sync::atomic::AtomicBool,
    recovery_priority: tokio::sync::Notify,
    idle_processes: Mutex<idle_processes::IdleProcesses>,
    history_sizes: request_size::HistorySizes,
    upload_copies: Mutex<attachments::harness_copy::Copies>,
    relaunch_slots: tokio::sync::Semaphore,
    command_tasks: user_commands::Tasks,
    /// What each running model can take as input, keyed by session, host session and
    /// model (see [`Runner::attachment_input`]).
    /// What a host said about a model's inputs, with the time until it is used.
    model_inputs: Mutex<BTreeMap<String, (cortexkit_role_llm_runner::read::HeadInput, u64)>>,
    /// Unsupported operations already logged for each session, so a retrying caller
    /// leaves one useful warning rather than filling the log with the same refusal.
    unserved_ops: Mutex<std::collections::HashSet<(String, String)>>,
    intakes: history_intake::Intakes,
    host_drains: host_drain::Drains,
    /// Where each session's messages a restart left behind sit in its index. Locked inside
    /// a store read; nothing else is taken while it is held.
    left_places: Mutex<compaction::left_places::LeftPlaces>,
    /// Each session's live display. Taken inside a store write only by writes that must
    /// keep a poll from passing what they commit (`Runner::write_sealed_window` and the
    /// display writes beside it, and live intake's control write); they release it
    /// right after the commit (`Store::write_then`), never later. Otherwise never
    /// locked with the store's writer held. Code that may take the writer (a
    /// `Store::write`, routing's outbox) must not run while it is held.
    pub live_events: Mutex<BTreeMap<String, subscribe::DisplayState>>,
    #[cfg(any(test, feature = "test-seams"))]
    block_order_for_test: Mutex<Option<bool>>,
    #[cfg(any(test, feature = "test-seams"))]
    thinking_for_test: Mutex<Option<bool>>,
    run_waits: Mutex<host_retry::RunWaits>,
    /// Changes whenever a provider holds a call of any session.
    pub(crate) holds: tokio::sync::watch::Sender<u64>,
    /// The reason given for each session's newest recorded step refusal, with the run and
    /// code it was recorded under ([`Runner::step_refusal_why`]). Memory only: the stored
    /// refusal keeps its code, and a run that ends on it after a restart reads without it.
    step_refusal_whys: Mutex<BTreeMap<String, compaction::RefusalWhy>>,
    /// Per session on a held host, what this instance still has to settle of the
    /// deliveries it found handed but unproven when it reattached to that host after a
    /// restart ([`reattach_evidence`]).
    reattach_evidence: reattach_evidence::Windows,
    restart_display_gaps: BTreeMap<String, Cursor>,
    /// Each session's plan tool calls handed out since its newest stored reply.
    dispatched_calls: dispatched_calls::DispatchedCalls,
    answer_check_evidence: answer_check::Evidence,
    pub daemon_upgrade: Arc<daemon_upgrade::Upgrade>,
    shutdown_tools: Arc<shutdown_tools::Calls>,
    restart_pause: restart_pause::RestartPause,
    move_cover: std::sync::OnceLock<crate::agent_streams::producer::Cover>,
    pub(crate) move_receiver: std::sync::OnceLock<crate::agent_data::receive::Receiver>,
    harness_move_root: std::sync::OnceLock<std::path::PathBuf>,
    /// Reads the move packages of other modules.
    package_source: std::sync::OnceLock<Arc<dyn harness_move::PackageSource>>,
    /// The imports that read one now.
    imports: harness_move::Running,
    import_gate: Arc<Mutex<std::collections::HashSet<String>>>,
    import_running: import::install::running::Conversions,
    /// One chat of OpenCode 1 is converted at a time; the others wait here in order.
    import_conversions: Arc<tokio::sync::Semaphore>,
    pub move_hosts: Arc<dyn move_hosts::MoveHosts>,
    pi_move_versions: Mutex<BTreeMap<String, (String, String)>>,
    /// Sessions whose recorded scope moved since their tool lane was frozen
    /// ([`Runner::rescoped`]).
    rescoped: Mutex<std::collections::BTreeSet<String>>,
    later_scopes: later_scope::LaterScopes,
    owned: unowned::Owned,
    /// The providers whose auth plugin reads a session's cache policy, and each session's
    /// cache clock as that plugin reported it ([`cache_policy`]).
    effort_catalog: std::sync::OnceLock<Arc<effort_catalog::Catalog>>,
    budget_release_worker: std::sync::OnceLock<spend_holds::ReleaseWorker>,
    media_starts: effort_catalog::MediaStarts,
    opencode2_fork_providers: std::sync::OnceLock<Vec<String>>,
    submitted: Mutex<BTreeMap<(String, String), structured::Submission>>,
    lifecycle: lifecycle::Lifecycle,
    /// The tool order each Pi head reported for its installed plan, repopulated on attach.
    pi_tool_orders: Mutex<BTreeMap<String, plan_view::PiToolOrder>>,
    late_landing_proofs: std::sync::atomic::AtomicU64,
    /// The facts that `session.outline` was answered with.
    outlines: outline::Kept,
    history_read_retries: std::sync::atomic::AtomicU64,
    history_changing_refusals: std::sync::atomic::AtomicU64,
    /// [`TURN_SYSTEM_CLEARED`] as this runner applies it: the constant, unless a unit test
    /// set it otherwise (`Runner::set_turn_system_cleared`).
    turn_system_cleared: std::sync::atomic::AtomicBool,
    service_tier: std::sync::atomic::AtomicBool,
    #[cfg(any(test, feature = "test-seams"))]
    release_expect_for_test: std::sync::atomic::AtomicBool,
    /// Defaults to [`HOST_PARTS`]; unit tests can override it with `Runner::set_host_parts`.
    host_parts: std::sync::atomic::AtomicBool,
    server_fallback_display: std::sync::atomic::AtomicBool,
    /// Sessions not yet marked to serve server fallback facts in which a read found a
    /// reply carrying them; each one's next sweep visit raises and marks it
    /// ([`Runner::serve_found_server_fallback`]). Kept in memory only: a session lost at
    /// a restart is found again by the next read of such a reply.
    server_fallback_found: Mutex<std::collections::BTreeSet<String>>,
    resume_after_restart: std::sync::atomic::AtomicBool,
    pub restart_shutdown: std::sync::atomic::AtomicBool,
    restarting_with_hosts: std::sync::atomic::AtomicBool,
    #[cfg(any(test, feature = "test-seams"))]
    tool_versions_for_test: std::sync::atomic::AtomicBool,
    /// Set by `Runner::set_tool_result_cut_for_test`: whether the cut applies on this
    /// runner. `None` follows the shipped switch.
    #[cfg(any(test, feature = "test-seams"))]
    tool_result_cut_for_test: std::sync::Mutex<Option<bool>>,
    #[cfg(any(test, feature = "test-seams"))]
    pub hold_run_starts: std::sync::atomic::AtomicBool,
    carry_containment: std::sync::atomic::AtomicBool,
    deferred_drains: Mutex<std::collections::BTreeSet<String>>,
    route_preflights: Mutex<std::collections::BTreeSet<(String, String)>>,
    start_holds: start_holds::StartHolds,
    /// When the chats that wait for their plan's reset are looked at next.
    plan_looks: plan_wait::Looks,
    /// Whether a send may ask for that wait. Off until the contract names the member: a runner
    /// that takes a member which it doesn't declare misleads its callers.
    plan_waits: std::sync::atomic::AtomicBool,
    mid_run_model: std::sync::atomic::AtomicBool,
    model_change_flights: model_change::Flights,
    spend_check_waits: std::sync::atomic::AtomicBool,
    follows_folder: std::sync::atomic::AtomicBool,
    folder_changes: follows_folder::Changes,
    selected_turn: std::sync::atomic::AtomicBool,
    spending_unsettled: std::sync::atomic::AtomicBool,
    other_key_at_limit: std::sync::atomic::AtomicBool,
    turn_end_stamps: std::sync::atomic::AtomicBool,
    session_holds: std::sync::atomic::AtomicBool,
    spend_limit_refusals: std::sync::atomic::AtomicBool,
    plan_pauses: std::sync::atomic::AtomicBool,
    /// The exact output cap last answered to each session's host plugin, if any.
    answered_output_caps: Mutex<BTreeMap<String, Option<u64>>>,
    delivery_offers: Mutex<std::collections::BTreeSet<String>>,
    stopping_everything: Mutex<stop_all::InProgress>,
    /// The parts each session's signed floor leaves out of a request rendered without a
    /// compaction view, kept while nothing they were read from can change
    /// ([`signed_floor::FloorDrops`]).
    floor_drops: signed_floor::FloorDrops,
    /// The check of the index's message numbers against the ones mapping gives
    /// ([`compaction::numbers`]).
    message_numbers: compaction::numbers::Checks,
    /// How long each host's per-request hook took on its newest requests, as reported
    /// ([`hook_times`]).
    hook_times: hook_times::HookTimes,
    /// The background fill of the part numbers of each session's old messages
    /// ([`compaction::number_fill`]).
    number_fill: compaction::number_fill::Fills,
    /// The job that copies closed messages into sealed files ([`closed::seal`]), and the
    /// files. Not set: nothing is sealed.
    seals: closed::seal::Seals,
    closed_files: std::sync::OnceLock<closed::files::ClosedFiles>,
    /// Held while the container of a sealed part is discarded.
    pub(crate) part_discards: tokio::sync::Mutex<()>,
    folder_look: std::sync::RwLock<send::folder::FolderLook>,
    switched_off: std::sync::OnceLock<program_refusal::SwitchedOff>,
    #[cfg(any(test, feature = "test-seams"))]
    pub part_stops: crate::agent_data::parts::stops::Stops,
    /// The provider reads refused because the store or the host couldn't be read, tried
    /// again in the background ([`compaction::read_retry`]).
    read_retries: compaction::read_retry::ReadRetries,
    /// How many times compaction read a session's transcript from its host, for tests
    /// that check a path doesn't read it.
    #[cfg(any(test, feature = "test-seams"))]
    pub transcript_reads: std::sync::atomic::AtomicU64,
    /// How many of those listed the session from its start, for tests that check a
    /// session with a cut is never read so.
    #[cfg(any(test, feature = "test-seams"))]
    pub transcript_reads_from_start: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "test-seams"))]
    pub legacy_host_frames: std::sync::atomic::AtomicBool,
}

/// A model step the host refused before sending it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepRefusal {
    pub run_id: String,
    pub reason: String,
}

impl StepRefusal {
    /// The refusal stopped a continuation of a finished reply at a run limit.
    fn stops_at_run_limit(&self) -> bool {
        matches!(
            self.reason.as_str(),
            run_params::MAX_STEPS_REACHED | run_params::OUTPUT_LIMIT_REACHED
        )
    }

    /// The error the refusal's run ends with. `why` is the refusal's own reason, when the
    /// runner still holds it ([`Runner::step_refusal_why`]).
    fn run_error(
        &self,
        session: &SessionRecord,
        why: Option<&str>,
    ) -> cortexkit_role_llm_runner::run::RunError {
        (self.reason == steps::COMPACTION_UNAVAILABLE)
            .then(|| steps::compaction_step_refused(session, why))
            .flatten()
            .or_else(|| {
                catalog_trust::TrustRefusal::from_reason(&self.reason)
                    .map(catalog_trust::TrustRefusal::run_error)
            })
            .unwrap_or_else(|| {
                cortexkit_role_llm_runner::run::RunError::new(
                    "runner",
                    format!("the model step was refused: {}", self.reason),
                    "step_refused",
                )
                .with_reason(self.reason.clone())
            })
    }

    /// Interpret stored endings that prevented a model request in one place, beside
    /// the ordinary step-refusal constructor. Compaction and host relaunch failures
    /// can also end a run before the host receives its prompt or takes its first step.
    pub fn ending_reason<'a>(state: &str, error: &'a Value) -> Option<&'a str> {
        if state != "error" {
            return None;
        }
        match error["provider_code"].as_str()? {
            "step_refused" => error["reason"].as_str(),
            steps::COMPACTION_UNAVAILABLE => Some(steps::COMPACTION_UNAVAILABLE),
            errors::CATALOG_WITHDRAWN => Some(errors::CATALOG_WITHDRAWN),
            cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED => {
                Some(cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED)
            }
            _ => None,
        }
    }
}

/// What the runner needs to host compaction providers: each session's provider state,
/// the per-session routes to the providers, and module-level routes to other provider
/// modules (step-transform hooks).
pub struct Compacting {
    pub sessions: crate::neutral::session::Compaction,
    pub routes: Arc<dyn crate::neutral::route::SessionRoutes>,
    pub modules: Arc<dyn crate::compaction::client::ModuleRoutes>,
    /// Each session's previous model request: what decides whether the next one asks the
    /// provider for a fresh view first (a ride, `compaction.ride`).
    pub last_requests: compaction::LastRequests,
    /// The sessions with a notice under way ([`compaction::NoticeRuns`]).
    pub notices: compaction::NoticeRuns,
    /// Where a moved session's first view waits to be installed before its first step
    /// (`install-moved-view`), or `None` when this module takes no moved sessions.
    pub moved_views: Option<std::path::PathBuf>,
}

struct SweepSkip {
    since: tokio::time::Instant,
    passes: u64,
    warned: bool,
}

/// Which sessions the watcher's sweep ([`Runner::sweep`]) visits. Most stored sessions
/// have ended or sit idle, and visiting every one each second cost the module a third
/// of a core; a tick instead visits the sessions written since their last visit
/// ([`store::Written`]), the ones in `active`, the ones whose `due` time has come, and a
/// share of the backstop pass. Kept in memory only: the first sweep after a start
/// visits every session, and its visits fill `active` and `due` again.
#[derive(Default)]
struct SweepSets {
    /// Sessions whose last visit found work outstanding, or couldn't tell: visited on
    /// every tick until a visit finds them settled.
    active: std::collections::BTreeSet<String>,
    /// For each settled session with something to do at a time of the runner's clock,
    /// the earliest such time in milliseconds: visited on the first tick at or after it.
    due: BTreeMap<String, u64>,
    /// The sessions the running backstop pass has still to visit, in order. Every
    /// session is visited once per pass, as every sweep visited it before, so anything
    /// the sets missed waits at most one pass.
    backstop: std::collections::VecDeque<String>,
    /// When the running backstop pass ends and the next starts; `None` until the first
    /// sweep, which visits every session at once.
    pass_ends: Option<tokio::time::Instant>,
    pass_stats: events::SweepPassStats,
    /// The sessions being visited, and whether each was written since. A visit can outlast
    /// the tick that started it, and no other visits the session meanwhile.
    visiting: BTreeMap<String, bool>,
    /// How many times each session was visited, for tests that check which sessions a
    /// tick visits.
    #[cfg(any(test, feature = "test-seams"))]
    visits: BTreeMap<String, u64>,
}

/// How far a session's reseal pass got, and when it may run again after a failure.
#[derive(Default)]
pub(crate) struct Reseal {
    pub(crate) after: Option<(String, u64)>,
    pub(crate) retry_at: Option<std::time::Instant>,
}

impl Reseal {
    /// Where the pass starts at `now`: `None` while a failed batch's wait runs, else the
    /// key after the last batch that committed (`Some(None)` from the first reply).
    pub(crate) fn start(
        state: Option<&Self>,
        now: std::time::Instant,
    ) -> Option<Option<(String, u64)>> {
        match state {
            Some(state) if state.retry_at.is_some_and(|at| at > now) => None,
            Some(state) => Some(state.after.clone()),
            None => Some(None),
        }
    }
}

/// [`SessionRecord::replies`] from the record's members, for a reader that
/// holds the record as JSON.
pub(crate) fn replies_of(
    render_tags: bool,
    has_compaction: bool,
    frozen: &Map<String, Value>,
    signs_after: Option<u64>,
) -> Replies {
    if (render_tags || has_compaction) && !structured::raw_final_text(frozen) {
        Replies::cleaned(signs_after)
    } else {
        Replies::AS_WRITTEN
    }
}

impl SessionRecord {
    /// Native messages left out of the chat's applied history, such as a reply
    /// from a turn that the runner stopped before it could finish.
    pub fn excluded_message_ids(&self) -> &std::collections::BTreeSet<String> {
        &self.excluded_message_ids
    }

    /// Whether an operation that needs the host has to wake it, or finish a recovery that
    /// was put off until then, before it goes on.
    fn waits_for_wake(&self) -> bool {
        self.parked || self.parked_recovery || self.restore_recovery
    }
    /// The host server the session was placed on, which a relaunch keeps it on.
    fn recorded_server(&self) -> Option<&str> {
        self.content.as_ref()?.server()
    }

    /// Learn head status only from the daemon's stamp for the session's own scope.
    /// A sender from another scope, or an older epoch, cannot change that status.
    fn observe_head_scope(&mut self, stamp: Option<&subc_protocol::scope::ScopeStamp>) {
        if let (Some(scope), Some(stamp)) = (self.launch.scope.as_ref(), stamp) {
            if crate::module_identity::same_principal(&scope.owner, &stamp.owner)
                && scope.scope_ref == stamp.scope_ref
                && stamp.scope_epoch >= scope.epoch
            {
                self.head_scope = stamp.kind == subc_protocol::scope::ScopeKind::Head;
            }
        }
    }

    /// The session's default route identity and any names it keeps for individual providers.
    pub fn session_bind(&self) -> crate::native_tools::SessionBind {
        let mut bind = crate::native_tools::SessionBind::new(&self.harness, &self.session);
        if self.session.starts_with("own-") {
            if let Some(providers) = self.frozen.get("provider_binds") {
                bind.providers = serde_json::from_value(providers.clone()).unwrap_or_default();
            }
        }
        bind
    }

    /// How this session's model replies are served. They are cleaned of the tag notation the
    /// model echoes when the session's requests render tag numbers (its plan names a
    /// compaction provider, or renders tags) and its runs don't keep their final text
    /// raw for structured output. A plan change may add a compaction item to a session
    /// that had none, which turns this on from the change's apply; it never turns it off.
    pub fn replies(&self) -> Replies {
        replies_of(
            self.render_tags,
            self.compaction.is_some(),
            &self.frozen,
            self.signs_after,
        )
    }

    /// How the reply with message number `ordinal` is cleaned where it always is, whatever
    /// the session's plan says: for a run that showed numbers, and for the compaction provider.
    pub(crate) fn numbered_reply(&self, ordinal: u64) -> Cleaning {
        Replies::cleaned(self.signs_after).at(ordinal)
    }

    /// The incarnation readers bind pages to. A record written before incarnations
    /// existed gets one derived from its session and history version, stable for it.
    pub(crate) fn incarnation(&self) -> String {
        if !self.incarnation.is_empty() {
            return self.incarnation.clone();
        }
        legacy_incarnation(&self.session, &self.lineage)
    }
}

fn legacy_incarnation(session: &str, lineage: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("{session}:{lineage}:incarnation"));
    let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    format!("inc_{hex}")
}

/// A fresh incarnation for a session record being created.
pub(crate) fn new_incarnation() -> String {
    format!("inc_{}", uuid::Uuid::new_v4().simple())
}

impl Runner {
    pub fn holds_live_opencode2_session_on(&self, server: &str) -> Result<bool, Error> {
        self.store.holds_live_opencode2_session_on(server)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn store_for_test(&self) -> &store::Store {
        &self.store
    }

    /// The store's write transactions by the source line that opened each, for a test
    /// outside the runner that finds what a request wrote.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn write_sites_for_test(&self) -> std::collections::BTreeMap<String, u64> {
        self.store.write_sites()
    }

    /// How many model-request renders the session's window has recorded.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn render_seq_for_test(&self, session_ref: &str) -> u64 {
        self.store.read(session_ref, |tx| tx.transport()).unwrap().1["render_seq"]
            .as_u64()
            .unwrap_or(0)
    }

    /// Whether this runner serves `method` to a route bound to a session on `harness`.
    /// Pi heads are served the ops of their own profile ([`OPS_PI`]) and the compaction
    /// provider's three (the module declares `compaction-runner/v1`); every other
    /// harness's sessions are served every op this surface recognizes. Which caller may
    /// use them is decided per route at dispatch.
    pub(crate) fn serves_method(&self, harness: &str, method: &str) -> bool {
        if kept_part_ops::OPS.contains(&method) {
            return self.serves_kept_parts(harness);
        }
        if method == model_change_costs::OP {
            return self.takes_mid_run_model()
                && matches!(
                    harness,
                    host::OPENCODE2 | host::PI | host::CLAUDE_CODE | host::ANTIGRAVITY
                );
        }
        if method == hold::OP {
            return self.takes_session_holds();
        }
        harness != crate::runner::host::PI
            || OPS_PI.contains(&method)
            || compaction::COMPACTION_RUNNER_OPS.contains(&method)
    }

    /// [`Self::serves_method`] for the session `session` itself. A Pi session starts with its
    /// first send, except one whose history is already on disk before any Pi ran: an import
    /// or a move from another harness is started by its owner.
    pub fn serves_route_method(&self, harness: &str, session: &str, method: &str) -> bool {
        if self.serves_method(harness, method) {
            return true;
        }
        if harness != host::PI || method != HOST_START_EXTENSION {
            return false;
        }
        let reference = route_session_ref(harness, session);
        self.store.has_import(&reference) || self.moved_to_pi(&reference)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn build(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: crate::management::SharedLedger,
        hosts: BTreeMap<String, Arc<dyn host::Host>>,
        plans: Option<Arc<dyn Provider>>,
        clock: Clock,
        daemon_upgrade: Arc<daemon_upgrade::Upgrade>,
        adapters: &'static dyn store::harness_content::ContentAdapters,
        move_hosts: Box<dyn move_hosts::MoveHosts>,
        mode: RunnerMode,
    ) -> Result<Arc<Self>, Error> {
        #[cfg(all(feature = "runner-crash-hooks", debug_assertions))]
        crash_hook::arm_handoff();
        let wake = Arc::new(tokio::sync::Notify::new());
        let store = Store::open_with_adapters(store, adapters)?.with_high_water(high_water);
        store.load_session_holds()?;
        let restart_display_gaps = subscribe::restart_display_gaps(&store)?;
        // A late result of a call whose record still waits for it is kept however old it
        // gets, since the record takes it only once the module runs again.
        {
            let mut ledger = ledger.lock().unwrap_or_else(|p| p.into_inner());
            ledger.keep_late_results_while(store::tool_call_records::LATE_KEPT_WHILE);
            ledger.hold_late_results_of(store::post_tool::LATE_HOOKED);
        }
        // Incomplete transfers do not survive a runner lifetime. Keep their ids
        // as gone so a sender cannot mistake discarded bytes for a resumable upload.
        store.lose_open_uploads()?;
        // Before anything is served: pages apps cached under older display rules must
        // not match any more.
        let raised = store.raise_history_for_display_rules(clock())?;
        if raised > 0 {
            tracing::info!(target: "runner", raised, rules = store::display_rules::DISPLAY_RULES,
                "display rules changed; raised each live session's history version");
        }
        let moved = store.move_inline_parts::<SessionRecord>(clock())?;
        if moved > 0 {
            tracing::info!(target: "runner", moved,
                "moved the plan members of records written before parts into the parts table");
        }
        let receipts = {
            let mut held = ledger.lock().map_err(|_| "ledger mutex poisoned")?;
            held.on_receipt_change(wake_on_outcome(
                wake.clone(),
                plans.as_ref().map(Arc::downgrade),
            ));
            held.before_receipt_commit(Arc::new(send_events::receipt_changed));
            held.set_handover_gate(Arc::new(hold::handover_allowed));
            held.receipts()
        };
        let waiting = store.snapshot("", |tx| tx.unsettled_deliveries())?;
        let handed_before = receipts.in_flight_among(waiting.iter().map(String::as_str))?;
        let commands_started = clock();
        let lifecycle = lifecycle::Lifecycle::from_env()?;
        let scopes = daemon_upgrade.scopes.clone();
        let runner = Arc::new_cyclic(|weak| Self {
            self_ref: weak.clone(),
            mode,
            kept_parts: Default::default(),
            store: store.with_discovery_runner(weak.clone()),
            ledger,
            receipts,
            serves: Arc::new(serves::State::new(|harness| hosts.contains_key(harness))),
            hosts,
            plans,
            billing: std::sync::RwLock::new(None),
            tracker_catalog: std::sync::OnceLock::new(),
            locks: Mutex::new(BTreeMap::new()),
            sweep_skips: Default::default(),
            #[cfg(test)]
            sweep_cleanups: Default::default(),
            sweep_sets: Default::default(),
            spend_reasks: Default::default(),
            held_steps: Default::default(),
            fork_base_reconciliation: Default::default(),
            send_gates: Mutex::new(BTreeMap::new()),
            observation_errors: Mutex::new(BTreeMap::new()),
            held_stalls: Mutex::new(BTreeMap::new()),
            stalled_starters: Mutex::new(BTreeMap::new()),
            overdue_waits: Mutex::new(BTreeMap::new()),
            restore_pending: Mutex::new(BTreeMap::new()),
            model_inputs: Mutex::new(BTreeMap::new()),
            unserved_ops: Default::default(),
            intakes: Default::default(),
            host_drains: host_drain::Drains::default(),
            left_places: Default::default(),
            wake,
            stream_discard_wake: Arc::default(),
            stream_discard_watch_wake: Arc::default(),
            returning: Default::default(),
            clock,
            steady_clock: Default::default(),
            #[cfg(any(test, feature = "test-seams"))]
            clock_advance: Default::default(),
            saved_outputs: Default::default(),
            compaction: std::sync::RwLock::new(None),
            recovery: Mutex::new(events::Recovery::default()),
            recovery_changed: tokio::sync::Notify::new(),
            outbox: Default::default(),
            released: Default::default(),
            resealing: Default::default(),
            media_backfill_retry: Default::default(),
            media_backfill_done: Default::default(),
            recovery_priority: tokio::sync::Notify::new(),
            idle_processes: Default::default(),
            history_sizes: Default::default(),
            upload_copies: Default::default(),
            relaunch_slots: tokio::sync::Semaphore::new(events::RECOVERY_CONCURRENCY),
            command_tasks: user_commands::Tasks::new(weak.clone(), commands_started),
            live_events: Mutex::new(BTreeMap::new()),
            #[cfg(any(test, feature = "test-seams"))]
            block_order_for_test: Mutex::new(None),
            #[cfg(any(test, feature = "test-seams"))]
            thinking_for_test: Mutex::new(None),
            run_waits: Mutex::new(BTreeMap::new()),
            holds: Default::default(),
            step_refusal_whys: Mutex::new(BTreeMap::new()),
            reattach_evidence: reattach_evidence::Windows::starting(handed_before),
            restart_display_gaps,
            dispatched_calls: Default::default(),
            answer_check_evidence: Default::default(),
            daemon_upgrade,
            shutdown_tools: Default::default(),
            restart_pause: Default::default(),
            move_cover: Default::default(),
            move_receiver: Default::default(),
            harness_move_root: Default::default(),
            package_source: Default::default(),
            imports: Default::default(),
            import_gate: Default::default(),
            import_running: Default::default(),
            import_conversions: Arc::new(tokio::sync::Semaphore::new(1)),
            move_hosts: move_hosts.into(),
            pi_move_versions: Default::default(),
            rescoped: Default::default(),
            later_scopes: Default::default(),
            owned: Default::default(),
            effort_catalog: Default::default(),
            budget_release_worker: Default::default(),
            media_starts: Default::default(),
            opencode2_fork_providers: Default::default(),
            lifecycle,
            pi_tool_orders: Mutex::default(),
            late_landing_proofs: std::sync::atomic::AtomicU64::new(0),
            outlines: outline::Kept::default(),
            history_read_retries: std::sync::atomic::AtomicU64::new(0),
            history_changing_refusals: std::sync::atomic::AtomicU64::new(0),
            turn_system_cleared: std::sync::atomic::AtomicBool::new(TURN_SYSTEM_CLEARED),
            service_tier: std::sync::atomic::AtomicBool::new(service_tier::enabled()),
            #[cfg(any(test, feature = "test-seams"))]
            release_expect_for_test: std::sync::atomic::AtomicBool::new(true),
            host_parts: std::sync::atomic::AtomicBool::new(HOST_PARTS),
            server_fallback_display: std::sync::atomic::AtomicBool::new(SERVER_FALLBACK_DISPLAY),
            server_fallback_found: Default::default(),
            // A personal app isn't a held host that can resume a turn with the module.
            resume_after_restart: std::sync::atomic::AtomicBool::new(
                mode == RunnerMode::Managed && restart::RESUME_AFTER_RESTART,
            ),
            restart_shutdown: std::sync::atomic::AtomicBool::new(false),
            restarting_with_hosts: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-seams"))]
            tool_versions_for_test: Default::default(),
            #[cfg(any(test, feature = "test-seams"))]
            tool_result_cut_for_test: Default::default(),
            #[cfg(any(test, feature = "test-seams"))]
            hold_run_starts: Default::default(),
            submitted: Mutex::default(),
            carry_containment: std::sync::atomic::AtomicBool::new(false),
            deferred_drains: Mutex::new(std::collections::BTreeSet::new()),
            route_preflights: Mutex::new(std::collections::BTreeSet::new()),
            start_holds: Default::default(),
            plan_looks: Default::default(),
            plan_waits: Default::default(),
            mid_run_model: Default::default(),
            model_change_flights: Default::default(),
            spend_check_waits: Default::default(),
            follows_folder: Default::default(),
            folder_changes: Default::default(),
            selected_turn: Default::default(),
            spending_unsettled: Default::default(),
            other_key_at_limit: Default::default(),
            turn_end_stamps: Default::default(),
            session_holds: Default::default(),
            spend_limit_refusals: Default::default(),
            plan_pauses: Default::default(),
            answered_output_caps: Mutex::default(),
            delivery_offers: Mutex::new(std::collections::BTreeSet::new()),
            stopping_everything: Mutex::default(),
            floor_drops: Default::default(),
            message_numbers: Default::default(),
            hook_times: Default::default(),
            number_fill: Default::default(),
            seals: Default::default(),
            closed_files: std::sync::OnceLock::new(),
            part_discards: Default::default(),
            folder_look: std::sync::RwLock::new(send::folder::not_there),
            switched_off: Default::default(),
            #[cfg(any(test, feature = "test-seams"))]
            part_stops: Default::default(),
            read_retries: Default::default(),
            #[cfg(any(test, feature = "test-seams"))]
            transcript_reads: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "test-seams"))]
            transcript_reads_from_start: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "test-seams"))]
            legacy_host_frames: std::sync::atomic::AtomicBool::new(false),
        });
        let sessions: Arc<dyn crate::scope_epochs::Sessions> = runner.clone();
        scopes.attach_sessions(Arc::downgrade(&sessions));
        Ok(runner)
    }

    /// Whether this runner's OpenCode 2 and Pi sessions name their turn notes
    /// `turn_system_cleared` ([`TURN_SYSTEM_CLEARED`]).
    pub(crate) fn turn_system_cleared(&self) -> bool {
        self.turn_system_cleared
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn set_carry_containment(&self, enabled: bool) {
        self.carry_containment
            .store(enabled, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn carry_containment(&self) -> bool {
        self.carry_containment
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// How many messages this run found the index's part numbers of to differ from the
    /// ones mapping gives them ([`compaction::numbers`]).
    pub fn message_numbers_differ(&self) -> u64 {
        self.message_numbers.differ()
    }

    /// Note a model request's hook time from the report `harness`'s plugin or extension
    /// sent after the request went out ([`hook_times`]). `report` is one
    /// `logging::step_render` accepted. A request went out without asking the module only
    /// when the report says so (`asked.unasked_at_ms`, which the OpenCode 2 plugin and the
    /// Pi extension both send for a request they joined locally without asking).
    pub fn note_hook_time(&self, harness: &'static str, report: &Value) {
        let Some(elapsed_ms) = report["elapsed_ms"].as_u64() else {
            return;
        };
        let asked = !report["asked"]["unasked_at_ms"].is_u64();
        self.hook_times.note(harness, elapsed_ms, asked);
    }

    /// Each host's hook times for the module's health ([`hook_times::HookTimes::snapshot`]).
    pub fn hook_times(&self) -> Value {
        self.hook_times.snapshot()
    }

    /// How many sessions this run found whose old part numbers can't be filled: counting
    /// down from the window doesn't give the first numbered part the number it must take
    /// ([`compaction::number_fill`]).
    pub fn numbers_unfillable(&self) -> u64 {
        self.number_fill.unfillable()
    }

    /// How many number-fill page reads fell back to message ids in this module run.
    pub fn number_fill_page_fallbacks(&self) -> u64 {
        self.store.number_fill_page_fallbacks()
    }

    /// How many times this run a read found a message's part-number row not fitting the
    /// message, deleted the rows from there down and filled them again.
    pub fn message_numbers_refilled(&self) -> u64 {
        self.number_fill.refilled()
    }

    /// The provider reads before a window refused without reading the whole transcript,
    /// for the module's health ([`compaction::read_retry::ReadRetries::health`]).
    pub fn read_refusals(&self) -> Value {
        self.read_retries.health()
    }

    /// Rules that a build serves only once they are switched on are named only then, so an
    /// owner never sends a member that would be refused.
    fn describe_switched_rules(&self, harness: &str, mut description: Value) -> Value {
        if !self.hosts.contains_key(harness) {
            return description;
        }
        for (served, group) in [
            (self.takes_plan_waits(), groups::WAIT_FOR_ACCOUNT),
            (self.takes_session_holds(), groups::SESSION_HOLD),
            (self.takes_spend_limit_refusals(), groups::ON_SPEND_LIMIT),
            (self.serves_turn_end_stamps(), groups::TURN_END_STAMP),
            (self.follows_folder(), groups::FOLLOWS_FOLDER),
        ] {
            if served {
                description = with_group(description, group);
            }
        }
        if self.selected_turn_on(harness) {
            description = with_group(description, selected_turn::MODE);
        }
        if self.takes_session_holds() {
            description["majors"][0]["ops"]
                .as_array_mut()
                .expect("describe ops")
                .push(json!(hold::OP));
        }
        if self.declares_mid_run_model(harness) {
            description = with_group(description, model_change_costs::GROUP);
            description["majors"][0]["ops"]
                .as_array_mut()
                .expect("describe ops")
                .push(json!(model_change_costs::OP));
        }
        description
    }

    fn describe_restart_survival(&self, binding: &Binding, description: Value) -> Value {
        let description = self.describe_fork_effort(binding.harness(), description);
        // The module's setting must mirror the daemon's: holders cannot keep hosts
        // alive if the daemon kills this module's entire descendant process tree
        // instead of preserving its operating-system containment across a restart.
        let enabled = self
            .carry_containment
            .load(std::sync::atomic::Ordering::SeqCst);
        let content = binding
            .session_ref()
            .ok()
            .and_then(|reference| self.session(&reference).ok().flatten());
        if enabled
            && self.hosts.get(binding.harness()).is_some_and(|host| {
                host.restart_survives(
                    content
                        .as_ref()
                        .and_then(|session| session.content.as_ref()),
                )
            })
        {
            return with_restart_survival(description);
        }
        description
    }

    /// Turns [`TURN_SYSTEM_CLEARED`] on or off for this runner alone, so one test build
    /// can check both settings.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_turn_system_cleared(&self, on: bool) {
        self.turn_system_cleared
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether this runner's reads carry host facts ([`HOST_PARTS`]).
    pub fn host_parts_on(&self) -> bool {
        self.host_parts.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn server_fallback_display_on(&self) -> bool {
        self.server_fallback_display
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether sessions on `harness` serve llm-runner `tool_versions`
    /// ([`host::Host::declares_tool_versions`]).
    pub(crate) fn tool_versions_on(&self, harness: &str) -> bool {
        #[cfg(any(test, feature = "test-seams"))]
        if self
            .tool_versions_for_test
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return true;
        }
        self.hosts
            .get(harness)
            .is_some_and(|host| host.declares_tool_versions())
    }

    /// Whether background catalog discovery runs for sessions on `harness`, and the
    /// catalog requests it repeats are kept: the host serves `tool_versions` and can put a
    /// discovered version on a session at the reconcile point
    /// ([`host::Host::installs_discovered_tools`]).
    pub(crate) fn discovers_tools_on(&self, harness: &str) -> bool {
        self.tool_versions_on(harness)
            && self
                .hosts
                .get(harness)
                .is_some_and(|host| host.installs_discovered_tools())
    }

    /// Turns `tool_versions` on for every host, for tests of a host that ships it off.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn enable_tool_versions_for_test(&self) {
        self.tool_versions_for_test
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Turns [`HOST_PARTS`] on or off for this runner alone, so one test build can check
    /// both settings.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_host_parts(&self, on: bool) {
        self.host_parts
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Exercise both settings of the stored server fallback display declaration.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_server_fallback_display(&self, on: bool) {
        self.server_fallback_display
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// The description send admission and delivery check a delivery list against for a
    /// session on `harness` ([`delivery_describe_for`]), as this runner's switch names its
    /// turn notes.
    pub(crate) fn delivery_describe(
        &self,
        harness: &str,
    ) -> cortexkit_role_llm_runner::describe::RoleDescribe {
        service_tier::describe(
            base_delivery_describe(
                harness,
                self.turn_system_cleared(),
                self.release_expect_enabled(),
            ),
            harness,
            self.service_tier.load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    fn release_expect_enabled(&self) -> bool {
        #[cfg(any(test, feature = "test-seams"))]
        {
            self.release_expect_for_test
                .load(std::sync::atomic::Ordering::Relaxed)
        }
        #[cfg(not(any(test, feature = "test-seams")))]
        {
            true
        }
    }

    /// Assemble this test runner like a release that does not advertise conditional release.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn disable_release_expect_for_test(&self) {
        self.release_expect_for_test
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// Overrides the service-tier declaration only on this test runner.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_service_tier_for_test(&self, on: bool) {
        self.service_tier
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }
    /// Advertise and admit tool-aware forks together. No roster means they are off.
    pub fn set_opencode2_fork_tools(&self, providers: Option<Vec<String>>) {
        let enabled = providers.is_some();
        if let Some(ids) = providers {
            let _ = self.opencode2_fork_providers.set(ids);
        }
        self.set_fork_tools_on(crate::runner::host::OPENCODE2, enabled);
    }

    /// Host a compaction provider for sessions whose plan names one.
    pub fn set_compaction(&self, compaction: Arc<Compacting>) {
        // A session's provider reads its history as it answers a Setup or a ride: the
        // fill of its old part numbers goes first.
        let runner = self.self_ref.clone();
        compaction
            .sessions
            .on_provider_reads(Arc::new(move |session_ref: &str| {
                if let Some(runner) = runner.upgrade() {
                    runner.number_fill_first(session_ref);
                }
            }));
        *self.compaction.write().unwrap_or_else(|p| p.into_inner()) = Some(compaction);
    }
    /// The provider that fetches plan catalogs and runs plan tools, when this runner
    /// has one.
    pub fn plan_provider(&self) -> Option<Arc<dyn Provider>> {
        self.plans.clone()
    }

    /// Note that `session_ref`'s recorded scope moved (a newer epoch, or its owner's new
    /// name), so its tool lane is frozen again before its next call: a lane opens its
    /// provider routes under the scope it was frozen with.
    pub(crate) fn rescope_lane(&self, session_ref: &str) {
        self.rescoped
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned());
    }

    /// Whether `session_ref`'s tool lane must be frozen again ([`Self::rescope_lane`]).
    /// Answers each mark once.
    pub(crate) fn rescoped(&self, session_ref: &str) -> bool {
        self.rescoped
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref)
    }

    /// The stored refusal whose named run must end with its reason once the host stops.
    pub fn step_refusal(&self, session_ref: &str) -> Option<StepRefusal> {
        self.store
            .read(session_ref, |tx| tx.step_refusal())
            .ok()
            .flatten()
    }
    pub fn set_step_refusal(&self, session_ref: &str, refusal: Option<StepRefusal>) {
        if let Err(error) = self.store.write(session_ref, |tx| {
            tx.set_step_refusal(refusal.as_ref(), self.now())
        }) {
            tracing::warn!(target: "runner", session = %session_ref, %error,
                "a step refusal could not be stored");
        }
    }
    /// Whether this runner implements the compaction contract (`compaction-runner/v1`
    /// toward the plan's provider) for sessions on `harness`: it holds provider state and
    /// the harness's host renders each step from a view's render plan. Elsewhere a plan
    /// naming a compaction provider is refused at admission as
    /// `invalid_params {field: "plan.compaction_item"}`, before anything is written
    /// (llm-runner §11.1), and a session whose plan was frozen with one never reaches
    /// the model ([`steps::compaction_unavailable`]).
    pub fn implements_compaction_for(&self, harness: &str) -> bool {
        self.compaction().is_some()
            && self
                .hosts
                .get(harness)
                .is_some_and(|host| host.renders_compaction())
    }

    pub fn compaction(&self) -> Option<Arc<Compacting>> {
        self.compaction
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
    pub fn now(&self) -> u64 {
        let now = (self.clock)();
        #[cfg(any(test, feature = "test-seams"))]
        let now = now.saturating_add(
            self.clock_advance
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        now
    }

    /// Drive deadline checks in an integration rig that uses the default runner clock.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn advance_clock_for_test(&self, ms: u64) {
        self.clock_advance
            .fetch_add(ms, std::sync::atomic::Ordering::Relaxed);
        self.wake.notify_one();
    }

    pub fn host_for_harness(&self, harness: &str) -> Result<&Arc<dyn host::Host>, Refusal> {
        self.hosts.get(harness).ok_or_else(|| {
            if let Some(off) = self.switched_off(harness, program_refusal::Wanted::Other) {
                return off;
            }
            // The name goes in the message as well as the detail: a caller's log often
            // keeps only the message, and a stale or mistyped harness is then visible there.
            Refusal::new(
                errors::INVALID_PARAMS,
                &format!("this module hosts no harness named {harness:?}"),
                Some(json!({"field": "harness", "harness": harness})),
            )
        })
    }

    /// Let the session's host report what changed since its last look, before an
    /// operation acts on the session (`Host::catch_up`). Holds no session lock, since the
    /// host's report takes it. A failure is logged and the operation goes on with what
    /// the runner holds.
    pub async fn catch_up(&self, session_ref: &str) {
        let Ok(Some(session)) = self.session(session_ref) else {
            return;
        };
        let (Some(handle), Ok(host)) = (session.host.as_ref(), self.host_for(&session)) else {
            return;
        };
        if let Err(error) = host.catch_up(&session.key, &handle.id).await {
            tracing::warn!(target: "runner", session = %session_ref, %error, "the host did not report its changes before an operation");
        }
    }

    /// An ordinary adopt still reads the host's changes briefly. The first adoption of a
    /// host-started chat schedules its full history read only after accepting the plan.
    async fn adopt_catch_up(&self, session_ref: &str, wait: tokio::time::Instant) {
        if self.intake_scheduled(session_ref) {
            return;
        }
        let Some(runner) = self.self_ref.upgrade() else {
            return;
        };
        if matches!(
            self.session(session_ref),
            Ok(Some(record)) if record.history_intake_open || (record.awaiting_adopt && record.host.is_some())
        ) {
            return;
        }
        let reference = session_ref.to_owned();
        let report = tokio::spawn(async move { runner.catch_up(&reference).await });
        if tokio::time::timeout_at(wait, report).await.is_err() {
            tracing::info!(target: "runner", session = %session_ref,
                "the host's report of its changes is still running; it goes on in the background");
        }
    }

    /// Whether `method` answers without waiting for the host's report while the session's
    /// first history intake runs: the reads core makes on a head it just adopted, served
    /// from what is stored, and a send, whose run starts once the intake ends. A plan
    /// change answers too where the host takes it in place at the next run's start, as
    /// nothing applies before. A compaction provider's reads still wait: a view over part
    /// of the history would be wrong.
    fn answers_during_intake(&self, binding: &Binding, method: &str) -> bool {
        match method {
            ops::SESSION_HEAD
            | ops::SESSION_READ
            | ops::SESSION_HISTORY
            | ops::SESSION_OUTLINE
            | ops::SESSION_PLAN_VIEW
            | ops::SESSION_SEND_STATUS
            | ops::SEND_STATUS
            | ops::RUN_STATUS => !self.reads_as_provider(binding, method),
            ops::SESSION_RELEASE | ops::SESSION_STOP_ALL => true,
            ops::SESSION_REFRESH => binding.session_ref().is_ok_and(|reference| {
                matches!(self.session(&reference), Ok(Some(record))
                    if self.host_for(&record).is_ok_and(|host| host.reinstalls_in_place()))
            }),
            _ => false,
        }
    }

    pub fn host_for(&self, session: &SessionRecord) -> Result<&Arc<dyn host::Host>, Error> {
        let registered = self.hosts.get(&session.harness).ok_or_else(|| -> Error {
            format!(
                "no host registered for stored harness {:?}",
                session.harness
            )
            .into()
        })?;
        Ok(registered
            .for_content(session.content.as_ref())?
            .unwrap_or(registered))
    }

    /// Tell the host of session `reference` that a run ended without a connection.
    fn note_failed_connection(&self, reference: &str) {
        if let Ok(Some(session)) = self.session(reference) {
            if let Ok(host) = self.host_for(&session) {
                host.connection_failed(&session.key, session.content.as_ref());
            }
        }
    }

    /// Waits until nothing holds `reference`'s send gate. A send is answered once it is
    /// saved and handed over to its host afterwards, under the gate, so a test that reads
    /// what the hand-over did waits for it here.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn handover_finished_for_test(&self, reference: &str) {
        drop(self.send_gate(reference).await);
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn observe_for_test(&self, reference: &str) {
        self.observe(reference).await;
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn retire_and_clean_for_test(&self, reference: &str) -> Result<(), Error> {
        let mut guard = Some(self.lock(reference).await);
        let mut session = self.session(reference).unwrap().unwrap();
        self.retire(reference, &mut session, self.now())?;
        self.finish_cleanup(reference, &session, &mut guard).await
    }

    /// Serialize session admission and sends, including duplicate send-id checks,
    /// while external I/O releases the mutation lock used by model steps.
    pub async fn send_gate(&self, reference: &str) -> tokio::sync::OwnedMutexGuard<()> {
        self.send_mutex(reference).lock_owned().await
    }

    fn send_mutex(&self, reference: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.send_gates
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(reference.to_owned())
            .or_default()
            .clone()
    }

    /// Drop the bodies this process holds in memory for `session_ref`, so the next read
    /// fetches them from the harness's store as a newly started module would.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn forget_cached_bodies(&self, session_ref: &str) {
        self.store.content.forget(session_ref);
    }

    #[track_caller]
    pub fn try_lock_quiet(&self, session_ref: &str) -> Option<session_lock::SessionGuard> {
        self.locks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_insert_with(|| Arc::new(session_lock::SessionMutex::new(session_ref)))
            .clone()
            .try_lock_quiet(std::panic::Location::caller())
    }

    #[cfg(any(test, feature = "test-seams"))]
    #[track_caller]
    pub fn try_lock(&self, session_ref: &str) -> Option<session_lock::SessionGuard> {
        self.locks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_insert_with(|| Arc::new(session_lock::SessionMutex::new(session_ref)))
            .clone()
            .try_lock(std::panic::Location::caller())
    }

    /// One session's mutations run one at a time.
    #[track_caller]
    pub fn lock(
        &self,
        session_ref: &str,
    ) -> impl std::future::Future<Output = session_lock::SessionGuard> + Send + 'static {
        self.lock_at(session_ref, std::panic::Location::caller())
    }

    /// [`Self::lock`], with the hold recorded at `caller`: a wrapper that takes the lock
    /// again for its own caller names that caller, not itself, in a long hold's log line.
    fn lock_at(
        &self,
        session_ref: &str,
        caller: &'static std::panic::Location<'static>,
    ) -> impl std::future::Future<Output = session_lock::SessionGuard> + Send + 'static {
        let lock = self
            .locks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_insert_with(|| Arc::new(session_lock::SessionMutex::new(session_ref)))
            .clone();
        lock.lock(caller)
    }

    pub fn database_damage(&self) -> store::DatabaseDamage {
        self.store.database_damage()
    }

    /// Serve one request. The reply is JSON text, so host message bodies pass through
    /// without being re-encoded.
    pub async fn dispatch(&self, binding: &Binding, body: &[u8]) -> Result<String, Refusal> {
        self.dispatch_with_deadline(
            binding,
            body,
            tokio::time::Instant::now() + events::RECOVERY_WAIT,
        )
        .await
    }

    /// A caller with a known deadline can bound its recovery wait more tightly than
    /// the default used by the wire protocol, which carries no operation deadline.
    pub async fn dispatch_with_deadline(
        &self,
        binding: &Binding,
        body: &[u8],
        deadline: tokio::time::Instant,
    ) -> Result<String, Refusal> {
        let damage = self.database_damage();
        if damage.detected() {
            return Err(Refusal::store_damaged());
        }
        // Boxed, so the clock's wrapper holds a pointer and not the request's whole
        // future: a send's future is tens of kilobytes, and a debug build sets stack
        // aside for it again at every wrapper that holds it by value.
        let answered = send_clock::timed(Box::pin(
            self.dispatch_with_notice(binding, body, deadline, false),
        ))
        .await;
        if damage.detected() {
            return Err(Refusal::store_damaged());
        }
        answered.map_err(|mut refusal| {
            // The detail can hold the session's head.
            if let Some(detail) = &mut refusal.detail {
                if self.filter_route_reply(binding, [detail]).is_err() {
                    refusal.detail = None;
                }
            }
            if causes::enabled()
                && serde_json::from_slice::<Value>(body).is_ok_and(|request| {
                    matches!(
                        request["method"].as_str(),
                        Some(
                            ops::SESSION_SEND
                                | ops::SESSION_RETRACT
                                | ops::SESSION_FORK_PREPARE
                                | ops::SESSION_FORK_ASK
                                | "session.stop_all"
                        )
                    )
                })
            {
                causes::send_refusal(refusal, binding.harness())
            } else {
                refusal
            }
        })
    }

    async fn dispatch_with_notice(
        &self,
        binding: &Binding,
        body: &[u8],
        deadline: tokio::time::Instant,
        provider_notice: bool,
    ) -> Result<String, Refusal> {
        let request: Value =
            serde_json::from_slice(body).map_err(|_| Refusal::invalid("method"))?;
        let object = request
            .as_object()
            .ok_or_else(|| Refusal::invalid("method"))?;
        if let Some(name) = object
            .keys()
            .find(|k| !matches!(k.as_str(), "method" | "params"))
        {
            return Err(Refusal::invalid(name.clone()));
        }
        let method = object
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let params = object.get("params").cloned().unwrap_or_else(|| json!({}));
        if binding.stamp.is_none() {
            let admission_method = if kept_part_ops::OPS.contains(&method) {
                ops::SESSION_READ
            } else {
                method
            };
            Box::pin(self.check_unscoped_settlement(binding, admission_method)).await?;
        }
        let members = params
            .as_object()
            .ok_or_else(|| Refusal::invalid("params"))?;
        if method == model_change_costs::OP && !self.serves_method(binding.harness(), method) {
            return Err(self.unserved_method(binding, method)?);
        }
        if method == ops::SESSION_SEND {
            let _ = self.check_selected_delivery(binding.harness(), &params, provider_notice)?;
            self.check_plan_wait(members)?;
        }
        if let Ok(reference) = binding.session_ref() {
            self.check_left(&reference, method)?;
            self.check_held_elsewhere(&reference, method)?;
        }
        let before_send = |refusal| {
            if method == ops::SESSION_SEND {
                causes::unrecorded_send(refusal)
            } else {
                refusal
            }
        };
        self.check_returning(binding, method).map_err(before_send)?;
        self.check_move_operation(binding, method)
            .map_err(before_send)?;
        // A compaction provider's own route carries only its three ops, admitted to the
        // session's provider alone (compaction contract W2.5).
        if binding.serves_compaction_provider() {
            if !compaction::COMPACTION_RUNNER_OPS.contains(&method) {
                return Err(Refusal::new(
                    "unknown_method",
                    "the compaction-runner route serves session.entries, session.apply_view and session.applied_view",
                    Some(json!({"method": method})),
                ));
            }
            return self
                .dispatch_method_boxed(binding, method, params, deadline, provider_notice)
                .await;
        }
        if !self.serves_route_method(binding.harness(), &binding.identity.session, method) {
            return Err(self.unserved_method(binding, method)?);
        }
        if kept_part_ops::OPS.contains(&method) {
            return Box::pin(self.kept_part_op(binding, method, &params)).await;
        }
        if method == model_change_costs::OP
            || method == hold::OP
            || method == ops::SESSION_RELEASE
            || fork::OPS.contains(&method)
        {
            Box::pin(self.check_billing_route(binding)).await?;
        }
        if method == model_change_costs::OP {
            return self
                .model_change_costs(binding, members)
                .map(|v| v.to_string());
        }
        // A hold only changes stored scheduling state, even when the host is missing.
        if method == hold::OP {
            return self
                .session_hold(binding, &params)
                .await
                .map(|v| v.to_string());
        }
        if matches!(
            method,
            ops::SESSION_SEND | HOST_START_EXTENSION | ops::SESSION_ADOPT
        ) {
            if let Some(imported) = self.unadopted_import(&binding.session_ref()?)? {
                if method == ops::SESSION_SEND {
                    return Err(causes::unrecorded_send(import::admission::session_moving()));
                }
                imported.check_owner_and_view(binding)?;
            }
        }
        // Release uses the session's first starter, not a grant from the enclosing
        // scope. The release transaction checks that owner under the session lock.
        if method == ops::SESSION_RELEASE
            && declares_group(binding.harness(), groups::SESSION_RETENTION)
        {
            return self
                .release_session(binding, &params)
                .await
                .map(|v| v.to_string());
        }
        // A harness without `send_promote` refuses the op as the contract names, before
        // anything is read or written (llm-runner §9.24).
        if method == ops::SESSION_PROMOTE
            && !declares_group(binding.harness(), groups::SEND_PROMOTE)
        {
            return Err(promote::unsupported());
        }
        // Fork operations admit their own callers, the principals a plan lists in
        // `fork_callers`, and never write the head's session (`runner::fork`).
        if fork::OPS.contains(&method) && declares_group(binding.harness(), groups::FORK_ANSWER) {
            return self
                .dispatch_method_boxed(binding, method, params, deadline, provider_notice)
                .await;
        }
        let mut renewal = None;
        self.admit_session_call(
            binding,
            method,
            admission::NAMES_ITS_SUBJECT
                .contains(&method)
                .then_some(&params),
            &mut renewal,
        )?;
        if let Some((scope, candidate)) = renewal {
            Box::pin(self.observe_billing_owner(&binding.session_ref()?, &scope, &candidate))
                .await?;
        }
        if method != ops::ROLE_DESCRIBE {
            self.follow_later_scope(&binding.session_ref()?).await?;
        }
        // Nothing of a harness that is switched off comes back by itself, so nothing waits for it
        // here. What is stored still answers: a read, and the repeat of a message that was
        // accepted before.
        if (method == ops::SESSION_SEND && !provider_notice)
            || program_refusal::Wanted::of(method) == program_refusal::Wanted::Read
            || recovery_reads::command_replay(method)
        {
            if let Some(off) = self.method_switched_off(binding, method)? {
                let stored = self.stored_during_recovery(binding, method, &params, deadline);
                return match Box::pin(stored).await {
                    Err(refusal)
                        if program_refusal::host_may_be_missing(&refusal)
                            || refusal.code == off.code =>
                    {
                        tracing::info!(target: "runner", session = ?binding.session_ref().ok(), method,
                            "refused: the harness is switched off");
                        Err(off)
                    }
                    answered => answered,
                };
            }
        }
        // Refuse a reasoning mode that the harness doesn't serve before recovery or send
        // replay can touch the store, even when the caller supplied no send_id.
        if method == ops::SESSION_SEND {
            // Boxed: held in place, both would add to the stack of every request.
            Box::pin(self.check_reasoning_mode(binding.harness(), &params)).await?;
            if !self.follows_folder() {
                Box::pin(self.check_owned(binding)).await?;
            }
        }
        if matches!(
            method,
            ops::SESSION_SEND | ops::SESSION_REFRESH | ops::SESSION_ADOPT | HOST_START_EXTENSION
        ) {
            if let Some(plan) = params.get("plan").and_then(Value::as_object) {
                reply_method::check_plan(binding.harness(), plan)?;
                if plan.contains_key(cortexkit_role_llm_runner::answer_check::PLAN_ANSWER_CHECK) {
                    cortexkit_role_llm_runner::answer_check::check_plan(
                        plan,
                        &declared_host_groups(binding.harness()),
                    )
                    .map_err(Refusal::invalid)?;
                }
            }
        }
        // A send status is exactly the currently stored receipt and run records.
        // It needs neither adoption nor native catch-up, even on an attached host.
        if matches!(method, ops::SESSION_SEND_STATUS | ops::SEND_STATUS) {
            return self
                .dispatch_method_boxed(binding, method, params, deadline, provider_notice)
                .await;
        }
        let mut held_recovering = self.held_recovering(binding, method, provider_notice)?;
        if held_recovering {
            let stored = (method == ops::SESSION_SEND && !provider_notice)
                || recovery_reads::stored_read(method)
                || recovery_reads::command_replay(method);
            let answer = if stored {
                let stored = self.stored_during_recovery(binding, method, &params, deadline);
                Some(Box::pin(stored).await)
            } else if method != ops::RUN_CANCEL && method != ops::SESSION_STOP_ALL {
                Some(Err(recovery_reads::recovering()))
            } else {
                None
            };
            // What only the host can do waits for a server that is still being started.
            if !recovery_reads::stored_read(method)
                && matches!(&answer, Some(Err(refusal)) if recovery_reads::is_recovering(refusal))
                && Box::pin(self.host_start_over(binding, deadline)).await?
            {
                held_recovering = self.held_recovering(binding, method, provider_notice)?;
            }
            if let Some(answer) = answer.filter(|_| held_recovering) {
                return match answer {
                    // A host without its program isn't on its way back.
                    Err(refusal) if !stored || program_refusal::host_may_be_missing(&refusal) => {
                        Err(self.explain_missing_program(binding, method, refusal).await)
                    }
                    answered => answered,
                };
            }
        }
        if method != ops::ROLE_DESCRIBE
            && !recovery_reads::stored_read(method)
            && !matches!(method, ops::RUN_CANCEL | ops::SESSION_STOP_ALL)
        {
            let reference = binding.session_ref()?;
            if !self
                .store
                .snapshot(&reference, |tx| tx.deferred_interrupts())?
                .is_empty()
            {
                self.wake.notify_one();
                if (method == ops::SESSION_SEND && !provider_notice)
                    || recovery_reads::command_replay(method)
                {
                    return Box::pin(
                        self.stored_during_recovery(binding, method, &params, deadline),
                    )
                    .await;
                }
                return Err(recovery_reads::recovering());
            }
        }
        if matches!(
            method,
            ops::SESSION_SEND | ops::SESSION_REFRESH | ops::SESSION_ADOPT
        ) {
            if let Some(plan) = params.get("plan") {
                plan::check_output_refs(plan, groups_for_harness(binding.harness()))?;
            }
        }
        // A plan's fork callers are checked before anything is written.
        let fork_plan = matches!(
            method,
            ops::SESSION_SEND | ops::SESSION_REFRESH | ops::SESSION_ADOPT | HOST_START_EXTENSION
        )
        .then(|| params.get("plan").cloned())
        .flatten();
        if let Some(plan) = &fork_plan {
            self.fork_check_plan(binding, plan)?;
        }
        // A send's display marks are refused before anything is written, the wake of a
        // parked session below included, and so are its urgent hand-back (`yield`) and its
        // plan's `yields` marks (`notice_yield`).
        if method == ops::SESSION_SEND {
            if let Some(object) = params.as_object() {
                retention::decode_policy(binding, object)?;
                send::message_marks(binding, groups_for_harness(binding.harness()), object)?;
                let admission = self
                    .store
                    .snapshot(&binding.session_ref()?, |tx| tx.admission())?;
                delivery::check_notice_yield(binding, object, admission.as_ref())?;
                self.structured_preflight(binding, object)?;
            }
        }
        if method != ops::ROLE_DESCRIBE
            && !self.reads_as_provider(binding, method)
            && !(held_recovering && matches!(method, ops::RUN_CANCEL | ops::SESSION_STOP_ALL))
        {
            self.wait_for_recovery(&binding.session_ref()?, deadline)
                .await?;
        }
        // From here a send is timed part by part until it answers (`send_clock`).
        if method == ops::SESSION_SEND {
            if let Ok(reference) = binding.session_ref() {
                send_clock::begin(&reference);
            }
        }
        send_clock::mark("admit");
        // Promotion of a delivered send is a stored answer, not a request to advance
        // its run or transcript. Unresolved sends still need the current host boundary.
        let delivered_promotion =
            method == ops::SESSION_PROMOTE && self.promotion_delivered(binding, &params)?;
        if method == ops::SESSION_ADOPT {
            // An ordinary adopt waits briefly for the host's recent changes. A first
            // intake can take minutes, so it starts after adoption is accepted; the
            // reply still names the newest ordinal committed at adoption.
            let wait = deadline.min(tokio::time::Instant::now() + ADOPT_CATCH_UP_WAIT);
            self.adopt_catch_up(&binding.session_ref()?, wait).await;
        } else if method != ops::ROLE_DESCRIBE
            && method != ops::SESSION_SEND
            && !delivered_promotion
            && !(held_recovering && matches!(method, ops::RUN_CANCEL | ops::SESSION_STOP_ALL))
        {
            let reference = binding.session_ref()?;
            // While intake is scheduled, owner reads can answer from the stored prefix
            // and stop or release can cancel the task without waiting for it. Other
            // operations still ask the host to report its changes before acting on them.
            if !(self.answers_during_intake(binding, method) && self.intake_scheduled(&reference)) {
                self.catch_up(&reference).await;
            }
        }
        if method == ops::SESSION_USER_COMMAND {
            let reference = binding.session_ref()?;
            self.awaken(&reference).await?;
        }
        let answered = self
            .dispatch_method_boxed(binding, method, params, deadline, provider_notice)
            .await;
        let answered = match answered {
            Err(refusal) if program_refusal::host_may_be_missing(&refusal) => {
                // A provider's notice keeps the refusal that lets it be tried again: nobody
                // reads there that the harness is switched off.
                let off = self.method_switched_off(binding, method)?.is_some();
                if provider_notice && off {
                    return Err(refusal);
                }
                Err(self.explain_missing_program(binding, method, refusal).await)
            }
            answered => answered,
        };
        // An accepted plan names the session's fork callers when none are recorded yet. A
        // refresh writes its callers itself, with the acceptance of a new generation, so a
        // repeat of an older one changes nothing (`Runner::fork_callers_accepted`).
        if let (Ok(_), Some(plan)) = (&answered, &fork_plan) {
            if method != ops::SESSION_REFRESH {
                self.fork_admitted(binding, plan);
            }
        }
        answered
    }

    /// Boxed for the same stack-copy reason as [`Self::admit_boxed`], separately for each arm.
    fn dispatch_method_boxed<'a>(
        &'a self,
        binding: &'a Binding,
        method: &'a str,
        params: Value,
        deadline: tokio::time::Instant,
        provider_notice: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, Refusal>> + Send + 'a>>
    {
        let text = |mut value: Value| {
            self.filter_route_reply(binding, [&mut value])?;
            Ok(value.to_string())
        };
        if binding.serves_compaction_provider() {
            return Box::pin(
                async move { text(self.compaction_serve(binding, method, params).await?) },
            );
        }
        if fork::OPS.contains(&method) && declares_group(binding.harness(), groups::FORK_ANSWER) {
            return Box::pin(async move {
                text(
                    self.fork_dispatch(binding, method, &params, deadline)
                        .await?,
                )
            });
        }
        match method {
            ops::ROLE_DESCRIBE => Box::pin(async move {
                let persistent = self.serves_persistent_reasoning(binding.harness()).await;
                let describe = |description| {
                    let mut description = self.describe_restart_survival(binding, description);
                    if persistent {
                        description = with_persistent_reasoning(description);
                    }
                    if self.serves_sealed_history() {
                        let own_signs = self.store.moved_signs().is_ok_and(|from| from.is_some());
                        describe_sealed_history(&mut description, own_signs);
                    }
                    if self.serves_kept_parts(binding.harness()) {
                        kept_part_ops::describe(&mut description);
                    }
                    description = self.describe_switched_rules(binding.harness(), description);
                    self.describe_spending_groups(&mut description);
                    self.serves.describe(&params, &mut description);
                    text(description)
                };
                if binding.harness() == host::ANTIGRAVITY {
                    if !self.hosts.contains_key(host::ANTIGRAVITY) {
                        return Err(Refusal::new(
                            "harness_unavailable",
                            "the Antigravity host is not enabled",
                            None,
                        ));
                    }
                    let mut description =
                        serde_json::to_value(self.delivery_describe(host::ANTIGRAVITY))
                            .expect("role.describe is JSON");
                    if let Some(framing) =
                        self.fork_tools_description(host::ANTIGRAVITY, ANTIGRAVITY_FORK_PROVIDERS)
                    {
                        description["capabilities"]
                            .as_array_mut()
                            .expect("describe capabilities")
                            .push(json!(groups::FORK_TOOLS));
                        description["fork_tools"] = framing;
                    }
                    return describe(description);
                }
                // A Pi head's caller is told what Pi heads get, whatever other harness this
                // module also hosts.
                if binding.harness() == crate::runner::host::PI
                    && self.hosts.contains_key(crate::runner::host::PI)
                {
                    let mut description = serde_json::to_value(self.delivery_describe(host::PI))
                        .expect("role.describe is JSON");
                    if let Some(tools) =
                        self.fork_tools_description(crate::runner::host::PI, PI_FORK_PROVIDERS)
                    {
                        description["fork_tools"] = tools;
                        if let Some(capabilities) = description["capabilities"].as_array_mut() {
                            capabilities.push(json!("fork_tools"));
                        }
                    }
                    return describe(
                        self.describe_cache_policy(crate::runner::host::PI, description),
                    );
                }
                // A Claude Code session's caller is told what Claude Code sessions get,
                // whatever other harness this module also hosts.
                if binding.harness() == crate::runner::host::CLAUDE_CODE
                    && self.hosts.contains_key(crate::runner::host::CLAUDE_CODE)
                {
                    let mut description =
                        serde_json::to_value(self.delivery_describe(binding.harness()))
                            .expect("role.describe is JSON");
                    if let Some(framing) = self.fork_tools_description(
                        crate::runner::host::CLAUDE_CODE,
                        CLAUDE_CODE_FORK_PROVIDERS,
                    ) {
                        description["capabilities"]
                            .as_array_mut()
                            .expect("describe capabilities")
                            .push(json!(groups::FORK_TOOLS));
                        description["fork_tools"] = framing;
                    }
                    return describe(
                        self.describe_cache_policy(crate::runner::host::CLAUDE_CODE, description),
                    );
                }
                // The module serving OpenCode 2 sessions describes what they get.
                if self.hosts.contains_key(crate::runner::host::OPENCODE2) {
                    let mut description =
                        serde_json::to_value(self.delivery_describe(host::OPENCODE2))
                            .expect("role.describe is JSON");
                    let mut providers = OPENCODE2_FORK_PROVIDERS.to_vec();
                    if let Some(configured) = self.opencode2_fork_providers.get() {
                        providers.extend(configured.iter().map(String::as_str));
                    }
                    if let Some(framing) =
                        self.fork_tools_description(crate::runner::host::OPENCODE2, &providers)
                    {
                        if let Some(capabilities) = description["capabilities"].as_array_mut() {
                            capabilities.push(json!("fork_tools"));
                        }
                        description["fork_tools"] = framing;
                    }
                    return describe(
                        self.describe_cache_policy(crate::runner::host::OPENCODE2, description),
                    );
                }
                // Advertised limits must be enforced by every registered host.
                let limits = self
                    .hosts
                    .values()
                    .map(|host| host.run_limit_support())
                    .reduce(|a, b| host::RunLimitSupport {
                        no_tools: a.no_tools && b.no_tools,
                        max_output_tokens: a.max_output_tokens && b.max_output_tokens,
                        max_steps: a.max_steps && b.max_steps,
                        temperature: a.temperature && b.temperature,
                    })
                    .unwrap_or_default();
                let mut contract = describe_contract(limits);
                // Routing reads service tiers once per module, with no harness. A module
                // without OpenCode 2 names the tiers its Pi sessions serve here.
                if self.hosts.contains_key(host::PI) {
                    contract = service_tier::describe(
                        contract,
                        host::PI,
                        self.service_tier.load(std::sync::atomic::Ordering::Relaxed),
                    );
                }
                describe(serde_json::to_value(contract).expect("role.describe is JSON"))
            }),
            ops::SESSION_BASELINE => {
                Box::pin(async move { text(self.baseline(binding, &params).await?) })
            }
            ops::SESSION_USER_COMMAND => {
                Box::pin(async move { text(self.user_command(binding, &params, deadline).await?) })
            }
            ops::SESSION_USER_COMMAND_STATUS => Box::pin(async move {
                text(self.user_command_status(binding, &params, deadline).await?)
            }),
            ops::SESSION_SEND => Box::pin(async move {
                text(Box::pin(self.send_inner(binding, params, provider_notice, true)).await?)
            }),
            ops::SESSION_UPLOAD_BEGIN
            | ops::SESSION_UPLOAD_APPEND
            | ops::SESSION_UPLOAD_STATUS
            | ops::SESSION_UPLOAD_COMMIT => {
                Box::pin(async move { text(self.upload(binding, method, &params).await?) })
            }
            ops::SESSION_MEDIA_READ => {
                Box::pin(async move { text(self.media_read(binding, &params).await?) })
            }
            ops::SESSION_OUTPUT_REFS | ops::SESSION_OUTPUT_REF_READ => {
                Box::pin(async move { text(self.output_refs(binding, method, &params)?) })
            }
            // `send.status` is the older name, served until the contract's next break.
            ops::SESSION_SEND_STATUS | ops::SEND_STATUS => {
                Box::pin(async move { text(self.send_status(binding, &params).await?) })
            }
            ops::SESSION_ADOPT => {
                Box::pin(async move { text(self.adopt(binding, &params).await?) })
            }
            ops::SESSION_RETRACT => {
                Box::pin(async move { text(self.retract(binding, &params).await?) })
            }
            ops::RUN_CANCEL => Box::pin(async move { text(self.cancel(binding, &params).await?) }),
            ops::RUN_STATUS => {
                Box::pin(async move { text(self.run_status(binding, &params).await?) })
            }
            ops::RUN_RESULT => {
                Box::pin(async move { text(self.run_result(binding, &params).await?) })
            }
            ops::RUN_TOOL_CALLS => {
                Box::pin(async move { text(self.tool_calls(binding, &params).await?) })
            }
            ops::SESSION_HEAD => Box::pin(async move { text(self.head(binding, &params).await?) }),
            ops::SESSION_READ => Box::pin(async move { self.read(binding, &params).await }),
            ops::SESSION_PLAN_VIEW => {
                Box::pin(async move { self.plan_view(binding, &params).await })
            }
            ops::SESSION_HISTORY => Box::pin(async move { self.history(binding, &params).await }),
            ops::SESSION_OUTLINE => Box::pin(async move { self.outline(binding, &params).await }),
            HOST_START_EXTENSION => {
                Box::pin(async move { text(Box::pin(self.host_start(binding, &params)).await?) })
            }
            ops::SESSION_REFRESH => {
                Box::pin(async move {
                    text(
                self.refresh(binding, &params)
                    .await
                    .inspect(|_| {
                        // Readers and senders take effect when a change is accepted, not
                        // when it applies, so this is where a reader gains or loses access.
                        let modules = |list: Option<&Value>| -> Vec<String> {
                            list.and_then(Value::as_array).into_iter().flatten()
                                .filter_map(|e| e.as_str().or_else(|| e["module"].as_str()))
                                .map(str::to_owned).collect()
                        };
                        let plan = params.get("plan");
                        tracing::info!(target: "runner", session = ?binding.session_ref().ok(),
                        generation = ?params.get("generation"),
                        readers = ?modules(plan.and_then(|p| p.get("readers"))),
                        senders = ?modules(plan.and_then(|p| p.get("senders"))),
                        "a plan change was accepted");
                    })
                    .inspect_err(|refusal| {
                        if refusal.message == session_change::NOTE_WANTED {
                            tracing::info!(target: "runner", session = ?binding.session_ref().ok(),
                                "a plan change waits for its owner's note on the new system text");
                            return;
                        }
                        // A refused plan change otherwise leaves no trace here: the owner
                        // sees only the reply.
                        tracing::warn!(target: "runner", session = ?binding.session_ref().ok(),
                        caller = ?binding.principal, code = %refusal.code, detail = ?refusal.detail,
                        generation = ?params.get("generation"),
                        refetch = ?params.get("refetch"), "a plan change was refused");
                    })?,
            )
                })
            }
            ops::SESSION_REFRESH_POLICY => {
                Box::pin(async move { text(self.refresh_policy(binding, &params).await?) })
            }
            ops::SESSION_FLUSH_PREFIX => {
                Box::pin(async move { text(self.flush_prefix(binding, &params).await?) })
            }
            export::SESSION_EXPORT => {
                Box::pin(async move { text(self.export(binding, &params).await?) })
            }
            ops::SESSION_STOP_ALL => {
                Box::pin(async move { text(Box::pin(self.stop_all(binding, &params)).await?) })
            }
            ops::SESSION_PROMOTE => {
                Box::pin(async move { text(Box::pin(self.promote(binding, &params)).await?) })
            }
            // Subscriptions stream; the wire serves them through `subscribe`.
            ops::SESSION_SUBSCRIBE => Box::pin(async { Err(Refusal::invalid("method")) }),
            _ => Box::pin(async { Err(Refusal::invalid("method")) }),
        }
    }

    /// The model the oldest live run uses. With no live run, or one that records no model,
    /// the session's head selection (the model its next run starts under), then the host
    /// and launch models. Reads and request sizing share this choice. A company gateway's
    /// model is named by the provider that the gateway serves ([`Self::served_provider`]).
    pub fn request_model(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<Option<cortexkit_role_compaction::setup::ModelRef>, Error> {
        Ok(self.request_route(session_ref, session)?.model)
    }

    fn request_route(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<RequestRoute, Error> {
        use cortexkit_role_compaction::setup::ModelRef;
        let run = self.request_run(session_ref, session)?;
        let (run_model, effort_change_cache, run_id, applied_tier) =
            run.map_or((None, None, None, Default::default()), |run| {
                (
                    run.model,
                    run.effort_change_cache,
                    Some(run.run_id),
                    run.applied_tier,
                )
            });
        let model = run_model
            .map(|model| {
                let mut reference = ModelRef::new(model.provider, model.model);
                reference.variant = model.variant;
                reference
            })
            // Between runs, a head that switched models still reports the model it
            // launched with as its host model, so the selection comes first: it is the
            // model the next run starts under, and compaction notices sent between runs
            // must describe that model's window, not the launch model's.
            .or_else(|| {
                session.head_selection.current.as_ref().map(|choice| {
                    let mut reference =
                        ModelRef::new(choice.provider.clone(), choice.model.clone());
                    reference.variant = choice.variant.clone();
                    reference
                })
            })
            .or_else(|| {
                session
                    .host_model
                    .as_ref()
                    .or(session.launch.model.as_ref())
                    .map(|model| {
                        let mut reference = ModelRef::new(model.provider.clone(), model.id.clone());
                        reference.variant = session
                            .change
                            .last_request
                            .as_ref()
                            .and_then(|request| request.selection.as_ref())
                            .filter(|selection| {
                                selection.model.provider == self.served_provider(&model.provider)
                                    && selection.model.model == model.id
                            })
                            .map_or_else(
                                || {
                                    session
                                        .launch
                                        .model
                                        .as_ref()
                                        .filter(|launch| *launch == model)
                                        .and(session.launch.variant.clone())
                                },
                                |selection| selection.model.variant.clone(),
                            );
                        reference
                    })
            })
            .map(|mut model| {
                model.provider = self.served_provider(&model.provider);
                model.service_tier = applied_tier
                    .and_then(|tier| service_tier::provider_value(tier, &model.provider))
                    .map(str::to_owned);
                model
            });
        Ok(RequestRoute {
            model,
            effort_change_cache,
            run_id,
        })
    }

    fn request_run(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<Option<RunRecord>, Error> {
        self.store.read(session_ref, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .into_iter()
                .find(|run| run.lineage == session.lineage))
        })
    }

    pub fn session(&self, session_ref: &str) -> Result<Option<SessionRecord>, Refusal> {
        let mut record = self
            .store
            .snapshot(session_ref, |tx| tx.session::<SessionRecord>())?;
        if let Some(record) = &mut record {
            if let Some(host) = &record.host {
                if self.tags_moved(&record.harness, &record.project_root, &host.native_id.0)? {
                    record.render_tags = false;
                }
            }
        }
        Ok(record)
    }

    /// Whether a session with this host session moved here without its source's tag
    /// ledger, which turns its tag rendering off ([`Runner::session`]).
    pub(crate) fn tags_moved(
        &self,
        harness: &str,
        project_root: &str,
        native_id: &str,
    ) -> Result<bool, Refusal> {
        // A version-one move did not carry the source's tag ledger. Tags assigned on
        // this destination, including older local rows, cannot establish which
        // addresses the model already saw on the source. An agent-data import marks the
        // moved session by its agent-data reference, so the lookup uses that frozen
        // reference, not this runner session's own key.
        let reference = thalamus_harness::frozen_ref::frozen_ref(harness, project_root, native_id);
        Ok(self.store.moved_tags(&reference)?)
    }

    /// The bound session's record, after the caller passed the owner check.
    fn owned(&self, binding: &Binding) -> Result<Option<SessionRecord>, Refusal> {
        let record = self.session(&binding.session_ref()?)?;
        match &record {
            Some(record) if !record.owner.admits(binding) => {
                Err(Refusal::not_owner(Some(&record.owner)))
            }
            _ => Ok(record),
        }
    }

    async fn baseline(&self, binding: &Binding, params: &Value) -> Result<Value, Refusal> {
        strict_empty(params)?;
        Ok(match self.owned(binding)? {
            Some(mut record) => {
                record.baseline.rungs = Some(session_change::session_rungs(&record));
                self.say_mid_run_model(&record.harness, &mut record.baseline);
                let failure = session_change::pending_failure(&record);
                let mut reply = serde_json::to_value(
                    cortexkit_role_llm_runner::baseline::BaselineReply::ready(record.baseline),
                )
                .expect("baseline is JSON");
                if let Some(failure) = failure {
                    reply["baseline"]["pending_failure"] = failure;
                }
                reply
            }
            None => {
                serde_json::to_value(cortexkit_role_llm_runner::baseline::BaselineReply::not_yet())
                    .expect("baseline is JSON")
            }
        })
    }
}

/// Refuse any member of a request that takes none.
fn strict_empty(params: &Value) -> Result<(), Refusal> {
    match params.as_object().and_then(|p| p.keys().next()) {
        Some(name) => Err(Refusal::invalid(name.clone())),
        None => Ok(()),
    }
}

/// Decode a strict request, naming the first unknown or malformed member.
fn decode_strict<T: serde::de::DeserializeOwned>(
    params: &Value,
    known: &[&str],
) -> Result<T, Refusal> {
    if let Some(name) = params
        .as_object()
        .and_then(|p| p.keys().find(|k| !known.contains(&k.as_str())))
    {
        return Err(Refusal::invalid(name.clone()));
    }
    serde_json::from_value(params.clone()).map_err(|error| {
        let text = error.to_string();
        let field = known
            .iter()
            .find(|k| text.contains(&format!("`{k}`")) || text.starts_with(&format!("{k} ")))
            .copied()
            .unwrap_or_else(|| known.first().copied().unwrap_or("params"));
        Refusal::invalid(field)
    })
}
pub mod loader_registrations;

const REPLY_OPENS: &str = r#"{"result":"#;
const REPLY_ENDS: &str = "}";

/// The RESPONSE body the module's `wire::runner_reply` sends for `text`, the answer the runner
/// encoded: `{"result": <answer>}`, as `cortexkit_role_llm_runner::wire::reply_body` gives it. The
/// text is checked and goes in as it is. Decoding and encoding it again takes as long as building
/// a page of messages.
pub fn runner_reply_body(text: &str) -> Result<Vec<u8>, serde_json::Error> {
    let answer: &serde_json::value::RawValue = serde_json::from_str(text)?;
    Ok([REPLY_OPENS, answer.get(), REPLY_ENDS]
        .concat()
        .into_bytes())
}

/// The size of the frame that carries the answer `text`, to compare with [`read::FRAME_LIMIT`].
pub(crate) fn reply_frame_bytes(text: &str) -> u64 {
    (REPLY_OPENS.len() + text.len() + REPLY_ENDS.len()) as u64 + read::FRAME_HEADER
}
