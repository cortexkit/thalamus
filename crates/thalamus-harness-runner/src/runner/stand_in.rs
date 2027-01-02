//! The host stand-in the shared runner's tests drive, in place of a real OpenCode 2
//! server: each session's messages kept as OpenCode 2 rows, deliveries recorded in the
//! real receipt ledger, and new messages handed to the runner in one batch up to the
//! first unfinished reply when it asks before an operation (`Host::catch_up`), as
//! the OpenCode 2 driver reports what its server stored. It reports its changes as the
//! Pi-journal stand-in in `tests_adopt_speed` does, and also runs turns: a prompt landing
//! at idle starts a turn that stays busy until the test answers it with
//! [`StandInHost::answer`]; a queued prompt waits in the ledger while a turn runs.
//!
//! [`fixture`] wires one to a runner and a fake tool provider the way production wires
//! the module's OpenCode 2 host.
use super::*;
use crate::management::{OpenModel, SharedLedger};
use crate::native_tools::Registration;
use crate::test_assembly::build_test_runner;
use host::{HostState, Launch, Launched, RunLimitSupport};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, Weak};
use subc_protocol::scope::ScopeKind;
use thalamus_harness::{
    contract::*,
    ledger::{
        DeliveryRequest, HostDeliveryMetadata, LandedEvidence, Receipt, ReceiptState, Timestamp,
    },
    read_surface::{ReadError, Usage},
};

pub use super::tests::fakes::{FakeProvider, ProviderHandle};
use serde_json::value::RawValue;

/// One host session.
#[derive(Default)]
pub struct StandInSession {
    pub native: String,
    pub rows: Vec<Value>,
    pub busy: bool,
    pub ended: bool,
    pub deleted: bool,
    pub interrupts: u32,
    /// Prompts handed over while a turn ran, oldest first, as OpenCode 2 parks them in
    /// the session's inbox: the delivery, its message id and its text. The next one
    /// starts its turn as soon as the running turn ends.
    pub inbox: std::collections::VecDeque<(DeliveryId, String, String)>,
}

struct ModelLoginPause {
    entered: tokio::sync::oneshot::Sender<()>,
    resume: tokio::sync::oneshot::Receiver<()>,
}

pub struct StandInHost {
    #[cfg(unix)]
    pub room_host: Mutex<Option<Arc<dyn host::Host>>>,
    #[cfg(unix)]
    pub pause_room_stop: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<bool>,
        )>,
    >,
    pub ledger: SharedLedger,
    pub provider: Option<Arc<FakeProvider>>,
    pub sessions: Mutex<BTreeMap<String, StandInSession>>,
    pub model_offers: Mutex<BTreeMap<String, host::RunModelOffer>>,
    pub model_take_backs:
        Mutex<BTreeMap<String, (u64, cortexkit_role_llm_runner::head_selection::PlanModel)>>,
    pub refuse_model_offer: AtomicBool,
    /// Session id per runner key: which host session each runner lineage holds.
    pub keys: Mutex<BTreeMap<String, String>>,
    pub launches: Mutex<Vec<Launch>>,
    pub cold_models: AtomicBool,
    pub settle_before_start: AtomicBool,
    pub retirement_reader_ready: std::sync::atomic::AtomicBool,
    pub fail_retirement_delete: std::sync::atomic::AtomicBool,
    /// The reply the next launch, or the next move of an unstarted chat, refuses with, if any.
    pub refuse: Mutex<Option<Value>>,
    /// While set, the harness isn't installed on this computer: no launch can succeed.
    pub not_installed: AtomicBool,
    /// What a look for the program answers, for a host that looks for one. `not_installed`
    /// goes before it.
    pub program: Mutex<Option<Option<super::program_refusal::NoProgram>>>,
    pub move_version: Mutex<Result<Option<String>, super::program_refusal::NoProgram>>,
    pub stored_tail: Mutex<Option<(String, String)>>,
    /// While set, nothing runs because nobody has asked for the program. The first work that
    /// needs it ends that.
    pub program_waits: AtomicBool,
    pub setup_trouble: Mutex<Option<String>>,
    /// How often work was admitted that needs the program.
    pub program_needed: std::sync::atomic::AtomicUsize,
    /// While set, a launch reports the session as one it found rather than created, as a
    /// host does for a head moved in with its history.
    pub found: std::sync::atomic::AtomicBool,
    /// The error the next `session_recorded` answers with, refusing the start after the
    /// launch, as Claude Code's does when it can't declare the session for billing.
    pub refuse_record: Mutex<Option<String>>,
    /// Handed prompts the host holds to run later without having stored them, as OpenCode
    /// 2 parks prompts in a session's inbox; `withdraw_unstored` removes them.
    pub parked: Mutex<BTreeSet<String>>,
    /// While set, `withdraw_unstored` and `holds_unstored` fail as a host that can't be
    /// asked would.
    pub fail_withdraw: Mutex<bool>,
    /// Leave the next delivery handed to the host without landing it.
    pub hold_next_handoff: Mutex<bool>,
    /// Take the next delivery without storing its message or confirming it landed, as a
    /// host that parks a prompt until it runs it does.
    pub park_next_delivery: Mutex<bool>,
    /// Queue the next prompt without letting it start, even on an idle session.
    pub inbox_next_start: Mutex<bool>,
    /// Keep the next steer in the inbox until a later turn, without writing its row.
    pub inbox_next_steer: Mutex<bool>,
    /// Model OpenCode 2's row write at the step boundary, rather than at handoff.
    pub step_proven_landings: std::sync::atomic::AtomicBool,
    /// While set, every delivery is refused before the ledger records it, as by a host
    /// that can't take one for the session yet (a held Pi whose extension hasn't opened
    /// the session again).
    pub refuse_deliveries: std::sync::atomic::AtomicBool,
    /// Whether the host exports a session's history (`session.export`, a move's
    /// translate to Model Runner). Off, it refuses as a host without an export does; the
    /// harness-move fixture turns it on.
    pub exports: std::sync::atomic::AtomicBool,
    /// How many of the next deliveries are refused that way, one each.
    pub refuse_next_deliveries: Mutex<usize>,
    /// Pause before a delivery touches the ledger, so tests can separate durable
    /// runner acceptance from the host's hand-over and landing.
    pub pause_next_delivery: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// Refuse before forwarding, after recording the delivery, with a durable proof.
    pub not_forwarded: Mutex<Option<thalamus_harness::ledger::NotForwarded>>,
    pub not_sent_error: Mutex<Option<String>>,
    /// Pause one point read so a test can act while the runner waits on the host.
    pub pause_next_message: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    pub point_reads: std::sync::atomic::AtomicUsize,
    /// The error the host says its turn failed with, an OpenCode 2 session error. While
    /// set, the host reports how a turn ended itself (`Host::local_turn_ending`), as
    /// OpenCode 2 does for a turn it failed without storing a reply; unset, it reports no
    /// turn's ending and a run ends by its stored messages alone.
    pub failed_turn: Mutex<Option<Value>>,
    /// The prompt of the turn `failed_turn` ended, when set: the host then reports that
    /// failure only for a run whose newest prompt it is, as OpenCode 2 finds a kept turn's
    /// ending by its prompt. Unset, every run is told of the failure.
    pub failed_turn_prompt: Mutex<Option<String>>,
    /// Whether the messages of the turn that the host reports as ended are still on their way
    /// to the runner (`Host::turn_end_waits`).
    pub turn_end_waits: std::sync::atomic::AtomicBool,
    /// Whether the host retries a failed reply in the same turn, as OpenCode 2.3.0 does
    /// (`Host::retries_failed_replies`). Off, a failed reply ends its run as a host that
    /// gives up at once would.
    pub retries_failed: std::sync::atomic::AtomicBool,
    /// Whether the host reports that every turn completed, as OpenCode 2 does for a turn
    /// whose last reply it stored without an error.
    pub completes_turns: std::sync::atomic::AtomicBool,
    /// Whether the host says that its program ended during the turn.
    pub program_ended: std::sync::atomic::AtomicBool,
    /// Pause the next question about a prompt the host refused (`refused_prompt`), which
    /// the runner asks with the session's lock released: the host says it was asked,
    /// then waits, so a test can act on the session meanwhile.
    pub pause_next_refused_prompt: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// Send steers through `deliver`, as OpenCode 2 does, rather than staging them for
    /// the model request to pick up.
    pub delivered_steers: std::sync::atomic::AtomicBool,
    /// How many times the runner asked this host what it holds: a report of its changes
    /// (`catch_up`) or its state.
    pub observations: std::sync::atomic::AtomicUsize,
    /// How long a head stays idle before its process is stopped.
    pub idle_heads: Mutex<Option<std::time::Duration>>,
    pub resumes_with_a_process: AtomicBool,
    /// The sessions whose kept window the host was told to drop.
    pub let_go: Mutex<BTreeSet<String>>,
    pub restart_answer: Mutex<Option<Result<bool, &'static str>>>,
    pub restart_offers: std::sync::atomic::AtomicUsize,
    pub restart_waits_for_step: std::sync::atomic::AtomicBool,
    pub limits: Mutex<Option<(u64, Option<u64>)>>,
    pub next: Mutex<u64>,
    /// While set, the host renders each model step from the session's compaction plan
    /// (`Host::renders_compaction`), so plans may name a compaction provider, and lists a
    /// session's finished messages for that provider's entries. Off by default.
    pub compaction: std::sync::atomic::AtomicBool,
    /// While set, the host is one a holder keeps (`Host::holder_managed`): it outlives a
    /// module restart, and its runs and deliveries settle from its own evidence. Off by
    /// default.
    pub held: std::sync::atomic::AtomicBool,
    /// While set, the host's programs stop at every stop of the module
    /// (`Host::ends_with_module`). Off by default.
    pub ends_with_module: AtomicBool,
    pub held_classification: Mutex<host::HeldClassification>,
    /// What [`host::Host::plugin_since_ms`] answers.
    pub plugin_since_ms: Mutex<Option<u64>>,
    pub keyed_interrupts: Mutex<BTreeSet<String>>,
    pub pause_next_interrupt: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// The sessions, by native id, whose history the host can't list
    /// (`Host::history_ids`), as a held host its holder can't reach.
    pub history_unreadable: Mutex<BTreeSet<String>>,
    /// Fail a test if admission tries to read from the host instead of its staged data.
    pub forbid_history_reads: AtomicBool,
    /// Pause one history listing while a restore test changes the session snapshot.
    pub pause_next_history: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    pub pause_next_state: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// Pause one read of the model a session's host has in use, which the runner makes
    /// with the session's lock released, while a test lets the session change.
    pub pause_next_model: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// The model this host reports for its session, as OpenCode keeps the model of the
    /// last turn it ran. `None` (the default) names no model.
    pub reported_model: Mutex<Option<thalamus_harness::ledger::RunModel>>,
    /// Hold native deletion while a test checks access to the runner's session lock.
    pub pause_next_delete: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// Pause a native stop after it starts so a test can mutate the runner's record.
    pub pause_next_stop: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// Pause a folder placement before the runner can store its new locator.
    pub pause_next_folder_placement: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// How many message ids the host listed from sessions' histories, newest first.
    pub history_ids_listed: std::sync::atomic::AtomicUsize,
    /// While set, the host installs the plan's tools itself (`Host::reinstalls_in_place`),
    /// as the OpenCode 2, Pi and Claude Code hosts do: a plan change applies at a run's
    /// start once the host confirms it. Off by default.
    pub in_place: std::sync::atomic::AtomicBool,
    pub serves_admitted: std::sync::atomic::AtomicBool,
    pub mid_run_apply: std::sync::atomic::AtomicBool,
    pub required_relaunch: std::sync::atomic::AtomicBool,
    /// The runner session each runner key serves.
    pub references: Mutex<BTreeMap<String, String>>,
    runner: Mutex<Option<Weak<Runner>>>,
    /// Run once by the next read of a session's state, after the host has answered it and
    /// before the runner has its answer: what happens while the runner reads the host
    /// with the session's lock released.
    pub during_next_state: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Run once by the next report of what the host stored that finds messages to hand
    /// over, after it has read them and before it hands them over.
    pub during_next_report: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The forks the host serves, once a test sets them; unset, it serves none.
    pub forks: std::sync::OnceLock<Arc<crate::runner::fork::stand_in::StandInForks>>,
    /// While set, the host's steer only joins a running turn
    /// (`Host::steer_joins_only_a_running_turn`), as Pi's does. Off by default.
    pub steer_joins_only_a_running_turn: std::sync::atomic::AtomicBool,
    /// While set, a steer reaches the model only once the host claimed it
    /// (`Host::steer_reaches_model_once_claimed`), as on Pi. Off by default.
    pub steer_claimed_first: std::sync::atomic::AtomicBool,
    /// Whether a send may carry `structured_output` (`Host::structured_output_on_send`),
    /// as on OpenCode 2 and Claude Code. On by default; off for a stand-in serving Pi
    /// heads, whose structured executes follow Pi's journal instead.
    pub structured_on_send: std::sync::atomic::AtomicBool,
    /// Whether its program can ask for persistent reasoning.
    pub persistent_reasoning: std::sync::atomic::AtomicBool,
    pub configured_model: AtomicBool,
    /// The models, by provider and id, that no turn can run on (`Host::model_unavailable`).
    pub unavailable_models: Mutex<BTreeMap<(String, String), host::ModelUnavailable>>,
    pub unverified_model_login: AtomicBool,
    model_login_pause: Mutex<Option<ModelLoginPause>>,
    pub delivery_offers: AtomicU64,
    /// While set, the host has to ask somebody before it answers that.
    pub asks_for_unavailable: AtomicBool,
    /// The providers whose models this host doesn't have. None by default.
    pub unserved_providers: Mutex<BTreeSet<String>>,
    pub model_inputs: Mutex<BTreeMap<(String, String), cortexkit_role_llm_runner::read::HeadInput>>,
    /// Why the session's program can't start a turn for the model catalog's trust state
    /// (`Host::catalog_turn`), and the trust period runs are admitted in on a host whose
    /// requests are checked one by one (`Host::catalog_period`). Neither by default.
    pub catalog_turn: Mutex<Option<crate::runner::catalog_trust::TrustRefusal>>,
    pub catalog_period: Mutex<Option<crate::runner::catalog_trust::Held>>,
    /// Why the catalog can't be made ready for a launch (`Host::prepare_catalog`), which
    /// is asked only while the saved data is stale or a turn is refused.
    pub catalog_prepare: Mutex<Option<crate::runner::catalog_trust::TrustRefusal>>,
    /// The folder this computer keeps chats' files in. A chat from a backup is placed there
    /// (`Host::place_here`); unset, it stays where its record says.
    pub chat_files: Mutex<Option<std::path::PathBuf>>,
    /// What the file of a chat that came back holds, by the chat's reference
    /// (`Host::take_in_stored`).
    pub stored_history: Mutex<BTreeMap<String, Vec<Value>>>,
    /// While set, that history can't be read.
    pub fail_stored_history: AtomicBool,
    /// Pause a restored chat before taking in the messages its file holds.
    pub pause_stored_history: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// The chats that came back and were declared for billing.
    pub declared: Mutex<Vec<String>>,
    /// Called while the store writes a chat's new places, or its first launch.
    pub on_owner_asked: Mutex<Option<Box<dyn Fn() + Send>>>,
    /// Every request to put an imported chat into another folder before its first start
    /// (`Host::move_unstarted`): the chat's native id and the folder.
    pub moved_unstarted: Mutex<Vec<(String, String)>>,
}

impl StandInHost {
    pub fn pause_model_login(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (proceed, resume) = tokio::sync::oneshot::channel();
        let previous = self
            .model_login_pause
            .lock()
            .unwrap()
            .replace(ModelLoginPause { entered, resume });
        assert!(previous.is_none());
        (waiting, proceed)
    }

    pub fn new(ledger: SharedLedger, provider: Option<Arc<FakeProvider>>) -> Arc<Self> {
        Arc::new(Self {
            #[cfg(unix)]
            room_host: Mutex::default(),
            #[cfg(unix)]
            pause_room_stop: Mutex::default(),
            ledger,
            provider,
            sessions: Mutex::default(),
            model_offers: Mutex::default(),
            model_take_backs: Mutex::default(),
            refuse_model_offer: AtomicBool::new(false),
            keys: Mutex::default(),
            launches: Mutex::default(),
            cold_models: AtomicBool::new(false),
            retirement_reader_ready: std::sync::atomic::AtomicBool::new(true),
            fail_retirement_delete: std::sync::atomic::AtomicBool::new(false),
            refuse: Mutex::default(),
            not_installed: AtomicBool::new(false),
            program: Mutex::default(),
            move_version: Mutex::new(Ok(None)),
            stored_tail: Mutex::default(),
            program_waits: AtomicBool::new(false),
            setup_trouble: Mutex::default(),
            program_needed: Default::default(),
            found: std::sync::atomic::AtomicBool::new(false),
            refuse_record: Mutex::default(),
            parked: Mutex::default(),
            fail_withdraw: Mutex::new(false),
            hold_next_handoff: Mutex::new(false),
            park_next_delivery: Mutex::new(false),
            inbox_next_start: Mutex::new(false),
            inbox_next_steer: Mutex::new(false),
            step_proven_landings: std::sync::atomic::AtomicBool::new(false),
            refuse_deliveries: std::sync::atomic::AtomicBool::new(false),
            exports: std::sync::atomic::AtomicBool::new(false),
            refuse_next_deliveries: Mutex::new(0),
            pause_next_delivery: Mutex::default(),
            not_forwarded: Mutex::new(None),
            not_sent_error: Mutex::new(None),
            pause_next_message: Mutex::new(None),
            pause_next_refused_prompt: Mutex::new(None),
            failed_turn: Mutex::new(None),
            settle_before_start: AtomicBool::new(false),
            failed_turn_prompt: Mutex::new(None),
            turn_end_waits: Default::default(),
            retries_failed: std::sync::atomic::AtomicBool::new(false),
            completes_turns: std::sync::atomic::AtomicBool::new(false),
            program_ended: std::sync::atomic::AtomicBool::new(false),
            point_reads: std::sync::atomic::AtomicUsize::new(0),
            delivered_steers: std::sync::atomic::AtomicBool::new(false),
            observations: std::sync::atomic::AtomicUsize::new(0),
            let_go: Mutex::default(),
            idle_heads: Mutex::default(),
            resumes_with_a_process: AtomicBool::new(false),
            restart_answer: Mutex::default(),
            restart_offers: std::sync::atomic::AtomicUsize::new(0),
            restart_waits_for_step: std::sync::atomic::AtomicBool::new(false),
            limits: Mutex::new(Some((200_000, Some(32_000)))),
            next: Mutex::new(0),
            compaction: std::sync::atomic::AtomicBool::new(false),
            held: std::sync::atomic::AtomicBool::new(false),
            ends_with_module: AtomicBool::new(false),
            held_classification: Mutex::default(),
            plugin_since_ms: Mutex::default(),
            keyed_interrupts: Mutex::new(BTreeSet::new()),
            history_unreadable: Mutex::default(),
            forbid_history_reads: AtomicBool::new(false),
            pause_next_history: Mutex::default(),
            pause_next_state: Mutex::default(),
            pause_next_interrupt: Mutex::default(),
            pause_next_model: Mutex::default(),
            reported_model: Mutex::default(),
            pause_next_delete: Mutex::default(),
            pause_next_stop: Mutex::default(),
            pause_next_folder_placement: Mutex::default(),
            history_ids_listed: std::sync::atomic::AtomicUsize::new(0),
            in_place: std::sync::atomic::AtomicBool::new(false),
            serves_admitted: std::sync::atomic::AtomicBool::new(false),
            mid_run_apply: std::sync::atomic::AtomicBool::new(false),
            required_relaunch: std::sync::atomic::AtomicBool::new(false),
            references: Mutex::default(),
            runner: Mutex::new(None),
            during_next_state: Mutex::new(None),
            during_next_report: Mutex::new(None),
            forks: std::sync::OnceLock::new(),
            steer_joins_only_a_running_turn: std::sync::atomic::AtomicBool::new(false),
            steer_claimed_first: std::sync::atomic::AtomicBool::new(false),
            structured_on_send: std::sync::atomic::AtomicBool::new(true),
            persistent_reasoning: std::sync::atomic::AtomicBool::new(false),
            // Fixtures unrelated to model selection run with a deployment default.
            configured_model: AtomicBool::new(true),
            unavailable_models: Mutex::default(),
            unverified_model_login: AtomicBool::default(),
            model_login_pause: Mutex::default(),
            delivery_offers: AtomicU64::default(),
            asks_for_unavailable: AtomicBool::new(false),
            unserved_providers: Mutex::default(),
            model_inputs: Mutex::default(),
            catalog_turn: Mutex::default(),
            catalog_period: Mutex::default(),
            catalog_prepare: Mutex::default(),
            chat_files: Mutex::default(),
            stored_history: Mutex::default(),
            fail_stored_history: AtomicBool::new(false),
            pause_stored_history: Mutex::default(),
            declared: Mutex::default(),
            on_owner_asked: Mutex::default(),
            moved_unstarted: Mutex::default(),
        })
    }
    /// The runner whose sessions this host reports to.
    pub fn serve(&self, runner: &Arc<Runner>) {
        *self.runner.lock().unwrap() = Some(Arc::downgrade(runner));
    }
    fn tick(&self) -> u64 {
        let mut next = self.next.lock().unwrap();
        *next += 1;
        *next
    }
    /// The newest session's id; tests here hold one session at a time.
    pub fn only(&self) -> String {
        self.sessions
            .lock()
            .unwrap()
            .keys()
            .max_by_key(|id| {
                id.rsplit('-')
                    .next()
                    .and_then(|number| number.parse::<u64>().ok())
                    .unwrap_or(0)
            })
            .cloned()
            .unwrap()
    }

    pub fn live_session_count(&self) -> usize {
        self.sessions
            .lock()
            .unwrap()
            .values()
            .filter(|session| !session.deleted)
            .count()
    }
    /// Read the newest session. `f` runs with the session map locked and must not call
    /// back into it.
    pub fn session<T>(&self, f: impl FnOnce(&StandInSession) -> T) -> T {
        let id = self.only();
        f(&self.sessions.lock().unwrap()[&id])
    }
    /// Append a host message exactly as given, as if the host stored it on its own.
    pub fn push(&self, row: Value) {
        let id = self.only();
        self.sessions
            .lock()
            .unwrap()
            .get_mut(&id)
            .unwrap()
            .rows
            .push(row);
    }
    /// Hand the runner the finished ones of `rows` that it doesn't hold.
    async fn report(
        &self,
        runner: &Runner,
        reference: &str,
        rows: Vec<Value>,
        read_at: super::dispatched_calls::DispatchMark,
    ) -> Result<(), crate::Error> {
        let mut fresh = Vec::new();
        for row in rows.into_iter().take_while(finished) {
            let mid = row["id"].as_str().unwrap_or_default().to_owned();
            if !runner.message_stored(reference, &mid)? {
                fresh.push(
                    json!({"mid": mid, "digest": super::store::transcript::digest(&row),
                    "message": row, "tags": []}),
                );
            }
        }
        if fresh.is_empty() {
            return Ok(());
        }
        let lineage = runner
            .session(reference)
            .map_err(|refusal| refusal.message)?
            .ok_or("session_missing")?
            .lineage;
        let batch: crate::bridge::shim_v4::Batch = serde_json::from_value(
            json!({"lineage": lineage, "messages": fresh, "steps": [], "base": null}),
        )?;
        let during = self.during_next_report.lock().unwrap().take();
        if let Some(during) = during {
            during();
        }
        runner.batch_read_at(reference, batch, read_at).await?;
        Ok(())
    }
    /// Forget every live host session, as a module restart does: the next operation
    /// finds no host for its key and relaunches the same native session.
    pub fn forget(&self) {
        self.keys.lock().unwrap().clear();
    }
    /// End the running turn with a finished assistant message saying `text`.
    pub fn answer(&self, session: &str, text: &str) {
        self.reply(session, json!([{"type": "text", "text": text}]));
    }
    /// End the running turn with a finished assistant message that ran tool call `call`
    /// (a `read` that completed), then said `text`.
    pub fn answer_calling(&self, session: &str, text: &str, call: &str) {
        self.reply(
            session,
            json!([
                {"type": "tool", "id": call, "name": "read", "state": {"status": "completed",
                    "input": {"filePath": "/x"}, "content": [{"type": "text", "text": "ok"}]}},
                {"type": "text", "text": text}
            ]),
        );
    }
    /// End the running turn with a finished assistant message holding `content`.
    pub fn reply(&self, session: &str, content: Value) {
        let n = self.tick();
        let mut sessions = self.sessions.lock().unwrap();
        let s = sessions.get_mut(session).unwrap();
        s.rows
            .push(json!({"id": format!("m{n:04}"), "type": "assistant",
            "time": {"created": n, "completed": n}, "finish": "stop", "content": content}));
        s.busy = false;
        // The server takes the next parked prompt at once: it stores the prompt, which
        // lands its delivery, and starts that prompt's turn.
        if let Some((delivery, message, text)) = s.inbox.pop_front() {
            let n = self.tick();
            s.rows.push(self.message(&message, "user", &text, n));
            s.busy = true;
            self.ledger
                .lock()
                .unwrap()
                .transition(
                    &delivery,
                    ReceiptState::Landed {
                        via: LandedVia::Native,
                        evidence: LandedEvidence::HostHistory {
                            message_id: MessageId(message),
                        },
                    },
                    Timestamp(n),
                )
                .unwrap();
        }
    }
    /// The host works on a turn, without storing anything for it.
    pub fn start_turn(&self, session: &str) {
        self.sessions.lock().unwrap().get_mut(session).unwrap().busy = true;
    }
    /// The turn stops without an answer, as when the host's model call fails before
    /// anything is stored.
    pub fn stop_turn(&self, session: &str) {
        self.sessions.lock().unwrap().get_mut(session).unwrap().busy = false;
    }
    /// An OpenCode 2 row: a user prompt, or a finished assistant reply.
    fn message(&self, id: &str, role: &str, text: &str, n: u64) -> Value {
        if role == "user" {
            json!({"id": id, "type": "user", "time": {"created": n}, "text": text})
        } else {
            json!({"id": id, "type": "assistant", "time": {"created": n, "completed": n},
                "finish": "stop", "content": [{"type": "text", "text": text}]})
        }
    }
}

/// Whether the host has finished writing `row`: a user message, or a reply that ended.
fn finished(row: &Value) -> bool {
    row["type"] != "assistant" || row["time"]["completed"].is_number()
}

#[async_trait::async_trait]
impl host::Host for StandInHost {
    fn takes_run_model_offers(&self) -> bool {
        true
    }

    async fn offer_run_model(
        &self,
        reference: &str,
        offer: &host::RunModelOffer,
    ) -> Result<(), super::Refusal> {
        if self.refuse_model_offer.load(Ordering::SeqCst) {
            return Err(super::Refusal::new(
                "unsupported_model",
                "the model offer was refused",
                None,
            ));
        }
        let mut offers = self.model_offers.lock().unwrap();
        if self
            .model_take_backs
            .lock()
            .unwrap()
            .get(reference)
            .is_none_or(|(generation, _)| *generation < offer.generation)
            && offers.get(reference).is_none_or(|current| {
                current.run_id != offer.run_id || current.generation <= offer.generation
            })
        {
            offers.insert(reference.to_owned(), offer.clone());
        }
        Ok(())
    }

    async fn take_back_run_model(
        &self,
        reference: &str,
        _run_id: &str,
        generation: u64,
        selection: &cortexkit_role_llm_runner::head_selection::PlanModel,
    ) -> Result<(), super::Refusal> {
        let mut offers = self.model_offers.lock().unwrap();
        let mut restorations = self.model_take_backs.lock().unwrap();
        if restorations
            .get(reference)
            .is_none_or(|(current, _)| *current <= generation)
            && offers
                .get(reference)
                .is_none_or(|offer| offer.generation <= generation)
        {
            offers.remove(reference);
            restorations.insert(reference.to_owned(), (generation, selection.clone()));
        }
        Ok(())
    }

    async fn installed_move_version(
        &self,
    ) -> Result<Option<String>, super::program_refusal::NoProgram> {
        self.move_version.lock().unwrap().clone()
    }

    fn catalog_turn(
        &self,
        _key: &str,
        _content: Option<&store::harness_content::ContentLocator>,
    ) -> Option<crate::runner::catalog_trust::TrustRefusal> {
        *self.catalog_turn.lock().unwrap()
    }

    fn catalog_period(&self) -> Option<crate::runner::catalog_trust::Held> {
        self.catalog_period.lock().unwrap().clone()
    }

    fn catalog_stale(&self) -> bool {
        self.catalog_prepare.lock().unwrap().is_some()
    }

    async fn prepare_catalog(&self) -> Result<(), crate::runner::catalog_trust::TrustRefusal> {
        self.catalog_prepare.lock().unwrap().map_or(Ok(()), Err)
    }

    fn catalog_now(&self) -> Option<crate::runner::catalog_trust::Held> {
        self.catalog_period.lock().unwrap().clone()
    }

    async fn check_catalog(
        &self,
        held: &crate::runner::catalog_trust::Held,
    ) -> Result<(), crate::runner::catalog_trust::TrustRefusal> {
        match self.catalog_period.lock().unwrap().as_ref() {
            Some(now) if now != held => Err(crate::runner::catalog_trust::TrustRefusal::Changed),
            _ => Ok(()),
        }
    }

    fn plan_view_tool_order(
        &self,
        runner: &super::Runner,
        reference: &str,
        session: &super::SessionRecord,
    ) -> Result<Option<Vec<String>>, super::Refusal> {
        if session.harness == host::PI {
            runner
                .installed_tool_order(reference, session.baseline.applied_generation)
                .map(Some)
        } else {
            Ok(None)
        }
    }

    async fn retirement_reader_ready(
        &self,
        _runner: &Runner,
        _reference: &str,
        _key: &str,
        _id: &SessionId,
    ) -> Result<bool, crate::Error> {
        Ok(self.retirement_reader_ready.load(Ordering::SeqCst))
    }
    fn declares_tool_versions(&self) -> bool {
        true
    }
    fn installs_discovered_tools(&self) -> bool {
        true
    }
    fn held_classification(&self, _key: &str) -> host::HeldClassification {
        *self.held_classification.lock().unwrap()
    }
    fn plugin_since_ms(&self, _key: &str) -> Option<u64> {
        *self.plugin_since_ms.lock().unwrap()
    }

    fn held_identity(
        &self,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> Option<thalamus_harness::process_identity::ProcessIdentity> {
        self.held.load(Ordering::SeqCst).then(|| {
            thalamus_harness::process_identity::read_identity(std::process::id())
                .unwrap()
                .unwrap()
        })
    }

    async fn interrupt_held(
        &self,
        key: &str,
        session: &SessionId,
        op_id: &str,
        expected: &thalamus_harness::process_identity::ProcessIdentity,
    ) -> Result<(), InterruptError> {
        if thalamus_harness::process_identity::read_identity(expected.pid)
            .ok()
            .flatten()
            .as_ref()
            != Some(expected)
        {
            return Err(InterruptError::TransportUnavailable);
        }
        if !self.keyed_interrupts.lock().unwrap().insert(op_id.into()) {
            return Ok(());
        }
        self.interrupt(key, session).await
    }
    fn holder_managed(
        &self,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> bool {
        self.held.load(Ordering::SeqCst)
    }
    fn ends_with_module(&self) -> bool {
        self.ends_with_module.load(Ordering::SeqCst)
    }
    fn may_be_held(
        &self,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> bool {
        self.held.load(Ordering::SeqCst)
    }
    /// The session's rows, newest first, two a page; the cursor is the index the next
    /// page starts at.
    async fn history_ids(
        &self,
        native: &str,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
        cursor: Option<String>,
    ) -> Result<crate::runner::restored::HistoryPage, String> {
        assert!(
            !self.forbid_history_reads.load(Ordering::SeqCst),
            "admission read host history"
        );
        let pause = self.pause_next_history.lock().unwrap().take();
        if let Some((started, resume)) = pause {
            let _ = started.send(());
            let _ = resume.await;
        }
        if self.history_unreadable.lock().unwrap().contains(native) {
            return Err("the holder doesn't answer".into());
        }
        let ids: Vec<String> = self
            .sessions
            .lock()
            .unwrap()
            .get(native)
            .map(|s| {
                s.rows
                    .iter()
                    .rev()
                    .filter_map(|row| row["id"].as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        let start: usize = cursor
            .map_or(Ok(0), |at| at.parse())
            .map_err(|_| "cursor")?;
        let page: Vec<String> = ids.iter().skip(start).take(2).cloned().collect();
        let end = start + page.len();
        self.history_ids_listed
            .fetch_add(page.len(), Ordering::SeqCst);
        Ok((page, (end < ids.len()).then(|| end.to_string())))
    }
    fn starts_sessions(&self) -> bool {
        true
    }
    fn runner_holds_queued_sends(&self) -> bool {
        true
    }
    fn needs_settled_predecessor(&self) -> bool {
        self.settle_before_start.load(Ordering::SeqCst)
    }
    fn reinstalls_in_place(&self) -> bool {
        self.in_place.load(Ordering::SeqCst)
    }

    fn serves_admitted_tools(&self) -> bool {
        self.serves_admitted.load(Ordering::SeqCst)
    }

    fn mid_run_apply(&self, _launch: &host::Launch) -> bool {
        self.mid_run_apply.load(Ordering::SeqCst)
    }

    fn tools_at_run_start(&self, required: bool, _tools: &Value, _previous: &Value) -> bool {
        required && self.required_relaunch.load(Ordering::SeqCst)
    }
    fn fork_host(&self) -> Option<&dyn crate::runner::fork::ForkHost> {
        self.forks
            .get()
            .map(|forks| forks.as_ref() as &dyn crate::runner::fork::ForkHost)
    }
    fn steer_joins_only_a_running_turn(&self) -> bool {
        self.steer_joins_only_a_running_turn.load(Ordering::SeqCst)
    }
    fn steer_reaches_model_once_claimed(&self) -> bool {
        self.steer_claimed_first.load(Ordering::SeqCst)
    }
    fn structured_output_on_send(&self) -> bool {
        self.structured_on_send.load(Ordering::SeqCst)
    }
    fn steer_handoff(&self) -> host::SteerHandoff {
        if self.delivered_steers.load(Ordering::SeqCst) {
            host::SteerHandoff::Delivered
        } else {
            host::SteerHandoff::Staged
        }
    }
    fn landing_proves_step(&self) -> bool {
        self.step_proven_landings.load(Ordering::SeqCst)
    }

    /// Hand the runner every finished message it doesn't hold, oldest first, up to the
    /// first unfinished one.
    async fn catch_up(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        assert!(
            !self.forbid_history_reads.load(Ordering::SeqCst),
            "admission asked the host to report changes"
        );
        self.observations.fetch_add(1, Ordering::SeqCst);
        let Some(runner) = self.runner.lock().unwrap().as_ref().and_then(Weak::upgrade) else {
            return Ok(());
        };
        if self.keys.lock().unwrap().get(key) != Some(&session.0) {
            return Ok(());
        }
        let Some(reference) = self.references.lock().unwrap().get(key).cloned() else {
            return Ok(());
        };
        // Noted before the rows are read, as the OpenCode 2 driver does.
        let read_at = runner.dispatch_mark();
        let rows = self
            .sessions
            .lock()
            .unwrap()
            .get(&session.0)
            .map(|s| s.rows.clone())
            .unwrap_or_default();
        self.report(&runner, &reference, rows, read_at).await
    }

    async fn place_here(
        &self,
        _reference: &str,
        session: &super::SessionRecord,
        _project: &std::path::Path,
    ) -> Result<host::ChatPlace, (String, String)> {
        let mut content = session.content.clone().unwrap();
        if let Some(root) = &*self.chat_files.lock().unwrap() {
            if let store::harness_content::ContentLocator::Pi { file, session } = &mut content {
                *file = root.join(format!("{session}.jsonl"));
            }
        }
        Ok(host::ChatPlace {
            content,
            private_host_paths: session.launch.private_host_paths.clone(),
        })
    }

    fn records_billing_owner(&self) -> bool {
        if let Some(asked) = &*self.on_owner_asked.lock().unwrap() {
            asked();
        }
        false
    }

    async fn take_in_stored(
        &self,
        runner: &Runner,
        reference: &str,
        _session: &super::SessionRecord,
    ) -> Result<(), crate::Error> {
        let pause = self.pause_stored_history.lock().unwrap().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.await;
        }
        if self.fail_stored_history.load(Ordering::SeqCst) {
            return Err("the chat's file can't be read".into());
        }
        let rows = self.stored_history.lock().unwrap().get(reference).cloned();
        let read_at = runner.dispatch_mark();
        self.report(runner, reference, rows.unwrap_or_default(), read_at)
            .await
    }

    async fn declare_returned(
        &self,
        _runner: &Runner,
        reference: &str,
        _session: &super::SessionRecord,
    ) -> Result<(), crate::Error> {
        self.declared.lock().unwrap().push(reference.to_owned());
        Ok(())
    }
    fn program_refusal<'a>(
        &'a self,
        _key: Option<&'a str>,
    ) -> Option<super::program_refusal::ProgramCheck<'a>> {
        let answer = match self.not_installed.load(Ordering::SeqCst) {
            true => Some(Some(super::program_refusal::NoProgram::NotInstalled)),
            false => self.program.lock().unwrap().clone(),
        }?;
        Some(Box::pin(async { answer }))
    }
    fn program_needed(&self) {
        self.program_needed.fetch_add(1, Ordering::SeqCst);
        if self.program_waits.swap(false, Ordering::SeqCst) {
            *self.held_classification.lock().unwrap() = host::HeldClassification::Attached;
        }
    }
    fn setup_trouble(&self) -> Option<String> {
        self.setup_trouble.lock().unwrap().clone()
    }
    fn program_waits(&self) -> bool {
        self.program_waits.load(Ordering::SeqCst)
    }
    fn reads_through_program(&self) -> bool {
        self.not_installed.load(Ordering::SeqCst) || self.program.lock().unwrap().is_some()
    }
    fn has_configured_model(&self) -> bool {
        self.configured_model.load(Ordering::SeqCst)
    }

    fn checks_launch_model(&self, _reference: &str) -> bool {
        self.cold_models.load(Ordering::SeqCst)
    }

    fn serves_provider(&self, provider: &str) -> bool {
        !self.unserved_providers.lock().unwrap().contains(provider)
    }

    /// Every model is selectable in the stand-in, but for those of `unserved_providers`.
    /// Return a fixed route for each of the
    /// providers the tests distinguish.
    async fn model_route(
        &self,
        model: &OpenModel,
        _directory: &str,
    ) -> Result<Option<String>, host::ModelsUnknown> {
        let runs = |session: &StandInSession| !session.deleted && !session.ended;
        if self.cold_models.load(Ordering::SeqCst)
            && !self.sessions.lock().unwrap().values().any(runs)
        {
            return Err(host::ModelsUnknown::Unavailable);
        }
        if !self.serves_provider(&model.provider) {
            return Ok(None);
        }
        Ok(Some(
            match model.provider.as_str() {
                "anthropic" | "anthropic-platform" => "anthropic.messages",
                "openai" => "openai.chatgpt_responses",
                "openai-platform" => "openai.responses",
                _ => "openai.chat_completions",
            }
            .to_owned(),
        ))
    }

    async fn model_unavailable(&self, model: &OpenModel) -> Option<host::ModelUnavailable> {
        if self.asks_for_unavailable.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        let model = (model.provider.clone(), model.id.clone());
        self.unavailable_models.lock().unwrap().get(&model).cloned()
    }

    async fn model_login(&self, model: &OpenModel) -> host::ModelLogin {
        use host::ModelLogin;
        let pause = self.model_login_pause.lock().unwrap().take();
        if let Some(pause) = pause {
            let _ = pause.entered.send(());
            let _ = pause.resume.await;
        }
        if self.unverified_model_login.load(Ordering::SeqCst) {
            return ModelLogin::Unverified;
        }
        self.model_unavailable(model)
            .await
            .map_or(ModelLogin::Available, ModelLogin::Unavailable)
    }

    async fn model_input(
        &self,
        _key: &str,
        _session: &SessionId,
        model: &OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, crate::Error> {
        Ok(self
            .model_inputs
            .lock()
            .unwrap()
            .get(&(model.provider.clone(), model.id.clone()))
            .cloned()
            .unwrap_or_else(|| cortexkit_role_llm_runner::read::HeadInput::new("unknown")))
    }

    /// This host names the model a test set in `reported_model`, and none by default; a
    /// test can pause the read.
    async fn current_model(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Option<thalamus_harness::ledger::RunModel> {
        let pause = self.pause_next_model.lock().unwrap().take();
        if let Some((started, resume)) = pause {
            let _ = started.send(());
            let _ = resume.await;
        }
        self.reported_model.lock().unwrap().clone()
    }
    async fn sends_persistent_reasoning(&self) -> bool {
        self.persistent_reasoning.load(Ordering::SeqCst)
    }
    fn run_limit_support(&self) -> RunLimitSupport {
        RunLimitSupport {
            no_tools: true,
            max_output_tokens: true,
            max_steps: true,
            temperature: true,
        }
    }
    async fn move_unstarted(
        &self,
        _reference: &str,
        native: &NativeSessionId,
        folder: &str,
    ) -> Result<(), Value> {
        let asked = (native.0.clone(), folder.to_owned());
        self.moved_unstarted.lock().unwrap().push(asked);
        self.refuse.lock().unwrap().take().map_or(Ok(()), Err)
    }
    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        super::tests_sweep_cost::count("host launch", 1);
        if self.not_installed.load(Ordering::SeqCst) {
            return Err(super::program_refusal::NoProgram::NotInstalled.launch_reply("opencode2"));
        }
        if let Some(refusal) = self.refuse.lock().unwrap().take() {
            return Err(refusal);
        }
        self.launches.lock().unwrap().push(launch.clone());
        let n = self.tick();
        let id = format!("session:journal-{n}");
        let native = launch
            .native_id
            .as_ref()
            .map(|n| n.0.clone())
            .unwrap_or_else(|| format!("journal{n}"));
        let model = launch.model.clone();
        {
            let mut sessions = self.sessions.lock().unwrap();
            // A relaunch resumes the same native history in a new host session.
            let rows = sessions
                .values()
                .rfind(|s| s.native == native)
                .map(|s| s.rows.clone())
                .unwrap_or_default();
            sessions.insert(
                id.clone(),
                StandInSession {
                    native: native.clone(),
                    rows,
                    ..StandInSession::default()
                },
            );
        }
        self.keys.lock().unwrap().insert(key.to_owned(), id.clone());
        self.references
            .lock()
            .unwrap()
            .insert(key.to_owned(), launch.session_ref.clone());
        let registrations = launch
            .selections
            .iter()
            .filter(|_| !self.serves_admitted_tools())
            .map(|selection| {
                let module = selection.module_id.clone();
                let names: Vec<String> = self
                    .provider
                    .as_ref()
                    .map(|p| p.tools(&module, None).into_iter().map(|(n, _)| n).collect())
                    .unwrap_or_default();
                Registration {
                    module_id: module,
                    preset: selection.preset.clone(),
                    names,
                    dropped: Vec::new(),
                }
            })
            .collect();
        Ok(Launched {
            model,
            content: None,
            session: SessionHandle {
                id: SessionId(id),
                host: HostHandle {
                    id: HostId(format!("host-{n}")),
                    harness: HarnessIdentity::Opencode2,
                },
                native_id: NativeSessionId(native),
            },
            registrations,
            created: !self.found.load(Ordering::SeqCst),
            private_host_paths: None,
            commit: Default::default(),
        })
    }
    fn restart_waits_for_step(&self) -> bool {
        self.restart_waits_for_step.load(Ordering::SeqCst)
    }

    async fn restart_turn(
        &self,
        key: &str,
        session: &SessionId,
        _trigger: &str,
        _original_delivery: Option<&str>,
    ) -> Result<bool, &'static str> {
        super::tests_sweep_cost::count("host restart offer", 1);
        if self.keys.lock().unwrap().get(key) != Some(&session.0) {
            return Err("session_gone");
        }
        self.restart_offers.fetch_add(1, Ordering::SeqCst);
        if let Some(answer) = *self.restart_answer.lock().unwrap() {
            return answer;
        }
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.get_mut(&session.0).ok_or("session_gone")?;
        if session.busy {
            return Ok(false);
        }
        session.busy = true;
        Ok(true)
    }

    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        self.delivery_offers.fetch_add(1, Ordering::SeqCst);
        let pause = self.pause_next_delivery.lock().unwrap().take();
        if let Some((entered, release)) = pause {
            let _ = entered.send(());
            let _ = release.await;
        }
        let refuse_next = {
            let mut left = self.refuse_next_deliveries.lock().unwrap();
            let refuse = *left > 0;
            *left = left.saturating_sub(1);
            refuse
        };
        if self.refuse_deliveries.load(Ordering::SeqCst) || refuse_next {
            return Err(DeliverError::SessionGone);
        }
        if self.keys.lock().unwrap().get(key) != Some(&request.session.0) {
            return Err(DeliverError::NotAdmitted);
        }
        let now = Timestamp(self.tick());
        let id = request.delivery_id.clone();
        let receipt = self
            .ledger
            .lock()
            .unwrap()
            .accept(request.clone(), now)
            .map_err(|_| DeliverError::TransportUnavailable)?
            .receipt;
        if receipt.state != ReceiptState::Accepted {
            return Ok(receipt);
        }
        if let Some(code) = self.not_sent_error.lock().unwrap().clone() {
            return self
                .ledger
                .lock()
                .unwrap()
                .refuse_for_good(&id, DeliverError::NotAdmitted, &code, None, now)
                .map_err(|_| DeliverError::TransportUnavailable);
        }
        if let Some(proof) = self.not_forwarded.lock().unwrap().clone() {
            // The runner compares this time with its own clock.
            let now = Timestamp(CLOCK_START + now.0);
            return self
                .ledger
                .lock()
                .unwrap()
                .refuse_not_forwarded(&id, DeliverError::TransportUnavailable, proof, now)
                .map_err(|_| DeliverError::TransportUnavailable);
        }
        let n = self.tick();
        let mut sessions = self.sessions.lock().unwrap();
        let s = sessions
            .get_mut(&request.session.0)
            .ok_or(DeliverError::SessionGone)?;
        if s.ended {
            return Err(DeliverError::SessionGone);
        }
        let queued = request.class == DeliveryClass::Queue && s.busy;
        let metadata = receipt
            .host_metadata
            .clone()
            .unwrap_or_else(|| HostDeliveryMetadata {
                encoding: "stand-in".into(),
                message_id: MessageId(format!("m{n:04}")),
                part_id: format!("p{n}"),
            });
        let message = metadata.message_id.clone();
        let mut ledger = self.ledger.lock().unwrap();
        ledger.bind_host_metadata(&id, metadata).unwrap();
        let handed = ledger.hand_to_host(&id, now).unwrap();
        if handed.state == ReceiptState::Accepted {
            return Ok(handed);
        }
        if queued
            || (request.class != DeliveryClass::Steer
                && std::mem::take(&mut *self.inbox_next_start.lock().unwrap()))
            || (request.class == DeliveryClass::Steer
                && std::mem::take(&mut *self.inbox_next_steer.lock().unwrap()))
        {
            s.inbox
                .push_back((id.clone(), message.0.clone(), request.text.clone()));
            return Ok(handed);
        }
        if std::mem::take(&mut *self.park_next_delivery.lock().unwrap()) {
            self.parked.lock().unwrap().insert(message.0);
            return Ok(ledger
                .transition(&id, ReceiptState::OutcomeUnknown, now)
                .unwrap());
        }
        let landed = if std::mem::take(&mut *self.hold_next_handoff.lock().unwrap()) {
            handed
        } else {
            ledger
                .transition(
                    &id,
                    ReceiptState::Landed {
                        via: LandedVia::Native,
                        evidence: LandedEvidence::HostHistory {
                            message_id: message.clone(),
                        },
                    },
                    now,
                )
                .unwrap()
        };
        s.rows
            .push(self.message(&message.0, "user", &request.text, n));
        s.busy |= request.origin != DeliveryOrigin::SystemNotice;
        Ok(landed)
    }
    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        if self.keys.lock().unwrap().get(key) != Some(&request.session.0) {
            return Err(DeliverError::NotAdmitted);
        }
        let n = self.tick();
        let mut ledger = self.ledger.lock().unwrap();
        let receipt = ledger
            .accept(request, Timestamp(n))
            .map_err(|_| DeliverError::TransportUnavailable)?
            .receipt;
        if receipt.host_metadata.is_some() || receipt.state != ReceiptState::Accepted {
            return Ok(receipt);
        }
        ledger
            .bind_host_metadata(
                &receipt.request.delivery_id,
                HostDeliveryMetadata {
                    encoding: "stand-in".into(),
                    message_id: MessageId(format!("m{n:04}")),
                    part_id: format!("p{n}"),
                },
            )
            .map_err(|_| DeliverError::TransportUnavailable)
    }
    /// Stop the running turn: its reply ends `aborted`, as Pi stores a stopped turn.
    async fn interrupt(&self, _key: &str, session: &SessionId) -> Result<(), InterruptError> {
        let pause = self.pause_next_interrupt.lock().unwrap().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.await;
        }
        let n = self.tick();
        let mut sessions = self.sessions.lock().unwrap();
        let s = sessions
            .get_mut(&session.0)
            .ok_or(InterruptError::SessionGone)?;
        s.interrupts += 1;
        if s.busy {
            let mut row = self.message(&format!("m{n:04}"), "assistant", "", n);
            row["finish"] = Value::Null;
            row["error"] = json!({"type": "aborted"});
            s.rows.push(row);
            s.busy = false;
        }
        Ok(())
    }
    async fn withdraw_unstored(
        &self,
        _key: &str,
        session: &SessionId,
        message: &str,
    ) -> Result<(), crate::Error> {
        if *self.fail_withdraw.lock().unwrap() {
            return Err("the host could not be asked".into());
        }
        self.parked.lock().unwrap().remove(message);
        if let Some(session) = self.sessions.lock().unwrap().get_mut(&session.0) {
            session.inbox.retain(|(_, id, _)| id != message);
        }
        Ok(())
    }
    async fn holds_unstored(
        &self,
        _key: &str,
        session: &SessionId,
        _delivery: &str,
        message: &str,
    ) -> Result<bool, crate::Error> {
        if *self.fail_withdraw.lock().unwrap() {
            return Err("the host could not be asked".into());
        }
        Ok(self.parked.lock().unwrap().contains(message)
            || self
                .sessions
                .lock()
                .unwrap()
                .get(&session.0)
                .is_some_and(|session| session.inbox.iter().any(|(_, id, _)| id == message)))
    }
    async fn newest(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }

    async fn stored_message_tail(
        &self,
        _reference: &str,
        _session: &super::SessionRecord,
    ) -> Result<Option<host::StoredMessageIdentity>, ReadError> {
        Ok(self
            .stored_tail
            .lock()
            .unwrap()
            .clone()
            .map(|(mid, digest)| host::StoredMessageIdentity::Digested { mid, digest }))
    }
    fn renders_compaction(&self) -> bool {
        self.compaction.load(Ordering::SeqCst)
    }
    /// The session's finished messages, oldest first, while the host renders compaction.
    async fn transcript(&self, key: &str, session: &SessionId) -> Result<Vec<Value>, ReadError> {
        assert!(
            !self.forbid_history_reads.load(Ordering::SeqCst),
            "admission read the host transcript"
        );
        if !self.compaction.load(Ordering::SeqCst) {
            return Err(ReadError::Unsupported);
        }
        if self.keys.lock().unwrap().get(key) != Some(&session.0) {
            return Err(ReadError::NotAdmitted);
        }
        let sessions = self.sessions.lock().unwrap();
        let s = sessions.get(&session.0).ok_or(ReadError::NotAdmitted)?;
        Ok(s.rows.iter().filter(|row| finished(row)).cloned().collect())
    }
    /// One message by its id, as the host stores it.
    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        assert!(
            !self.forbid_history_reads.load(Ordering::SeqCst),
            "admission read a host message"
        );
        self.point_reads.fetch_add(1, Ordering::SeqCst);
        let pause = self.pause_next_message.lock().unwrap().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.await;
        }
        if self.keys.lock().unwrap().get(key) != Some(&session.0) {
            return Err(ReadError::NotAdmitted);
        }
        let sessions = self.sessions.lock().unwrap();
        let s = sessions.get(&session.0).ok_or(ReadError::NotAdmitted)?;
        Ok(s.rows
            .iter()
            .find(|row| row["id"] == mid)
            .map(|row| RawValue::from_string(row.to_string()).unwrap()))
    }
    async fn export(
        &self,
        _key: &str,
        session: &SessionId,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
        _newest: Option<&str>,
        mut file: super::export::ExportFile,
    ) -> Result<(super::export::ExportFile, host::HostExport), host::ExportError> {
        if !self.exports.load(Ordering::SeqCst) {
            return Err(host::ExportError::Unsupported);
        }
        let sessions = self.sessions.lock().unwrap();
        let rows = &sessions
            .get(&session.0)
            .ok_or(host::ExportError::Gone)?
            .rows;
        file.write_all(
            json!({"info":{"id":session.0},"messages":rows})
                .to_string()
                .as_bytes(),
        )
        .map_err(|error| host::ExportError::Unavailable(error.to_string()))?;
        Ok((
            file,
            host::HostExport {
                extension: "json",
                count: host::ExportCount::Messages(rows.len() as u64),
            },
        ))
    }

    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        super::tests_sweep_cost::count("host state", 1);
        self.observations.fetch_add(1, Ordering::SeqCst);
        let pause = self.pause_next_state.lock().unwrap().take();
        if let Some((started, resume)) = pause {
            let _ = started.send(());
            let _ = resume.await;
        }
        if self.keys.lock().unwrap().get(key) != Some(&session.0) {
            return Err(ReadError::NotAdmitted);
        }
        let sessions = self.sessions.lock().unwrap();
        let s = sessions.get(&session.0).ok_or(ReadError::NotAdmitted)?;
        let state = if s.ended {
            HostState::Ended
        } else if s.busy {
            HostState::Busy
        } else {
            HostState::Idle
        };
        drop(sessions);
        let during = self.during_next_state.lock().unwrap().take();
        if let Some(during) = during {
            during();
        }
        Ok((state, None))
    }
    async fn delete(&self, _key: &str, session: &SessionId) -> bool {
        if self.fail_retirement_delete.load(Ordering::SeqCst) {
            return false;
        }
        let pause = self.pause_next_delete.lock().unwrap().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.await;
        }
        if let Some(s) = self.sessions.lock().unwrap().get_mut(&session.0) {
            s.deleted = true;
            s.rows.clear();
        }
        true
    }
    fn session_recorded(
        &self,
        _key: &str,
        _session_ref: &str,
        _owner_session: &str,
        _session: &SessionId,
        _owner: &subc_protocol::Principal,
        _head: bool,
    ) -> Result<(), String> {
        match self.refuse_record.lock().unwrap().take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
    #[cfg(unix)]
    fn serves_generation(&self, key: &str, session: &SessionId, id: &str) -> bool {
        self.room_host
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|host| host.serves_generation(key, session, id))
    }

    #[cfg(unix)]
    fn may_park_generation(&self, key: &str, session: &SessionId, id: &str) -> bool {
        self.serves_generation(key, session, id)
    }

    #[cfg(unix)]
    async fn stop_generation(
        &self,
        key: &str,
        session: &SessionId,
        id: &str,
    ) -> Result<bool, crate::Error> {
        let pause = self.pause_room_stop.lock().unwrap().take();
        if let Some((entered, allow)) = pause {
            let _ = entered.send(());
            if !allow.await? {
                return Err("stand-in park refused the stop".into());
            }
        }
        let Some(host) = self.room_host.lock().unwrap().clone() else {
            return Ok(false);
        };
        if host.stop_generation(key, session, id).await? {
            self.stop(key, session).await?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn let_go_of_window(&self, session: &SessionId, _unused_for: std::time::Duration) {
        self.let_go.lock().unwrap().insert(session.0.clone());
    }

    fn stops_idle_heads_after(&self) -> Option<std::time::Duration> {
        *self.idle_heads.lock().unwrap()
    }

    fn running_processes(&self) -> Vec<String> {
        let running = self.keys.lock().unwrap();
        let references = self.references.lock().unwrap();
        let known = |key: &String| references.get(key).cloned();
        running.keys().filter_map(known).collect()
    }

    fn resumes_with_a_process(&self) -> bool {
        self.resumes_with_a_process.load(Ordering::SeqCst)
    }

    async fn move_workdir(
        &self,
        _reference: &str,
        _session: &SessionRecord,
        _folder: &std::path::Path,
    ) -> Result<host::FolderPlacement, crate::Error> {
        let pause = self.pause_next_folder_placement.lock().unwrap().take();
        if let Some((reached, resume)) = pause {
            let _ = reached.send(());
            let _ = resume.await;
        }
        Ok(host::FolderPlacement {
            place: None,
            journal_header_bytes: None,
            after_commit: None,
        })
    }

    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        super::tests_sweep_cost::count("host stop", 1);
        let pause = self.pause_next_stop.lock().unwrap().take();
        if let Some((reached, resume)) = pause {
            let _ = reached.send(());
            let _ = resume.await;
        }
        if let Some(host) = self.sessions.lock().unwrap().get_mut(&session.0) {
            host.ended = true;
        }
        self.keys.lock().unwrap().remove(key);
        Ok(())
    }
    async fn model_limits(
        &self,
        _key: &str,
        _session: &SessionId,
        _model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        Ok(*self.limits.lock().unwrap())
    }
    async fn refused_prompt(&self, _key: &str, _session: &SessionId) -> Option<(String, Value)> {
        let pause = self.pause_next_refused_prompt.lock().unwrap().take();
        if let Some((asked, go_on)) = pause {
            let _ = asked.send(());
            let _ = go_on.await;
        }
        None
    }
    fn reports_turn_endings(&self) -> bool {
        self.failed_turn.lock().unwrap().is_some()
            || self.program_ended.load(Ordering::SeqCst)
            || self.completes_turns.load(Ordering::SeqCst)
    }
    fn retries_failed_replies(&self) -> bool {
        self.retries_failed
            .load(std::sync::atomic::Ordering::SeqCst)
    }
    fn turn_endings_local(&self) -> bool {
        true
    }
    fn turn_end_waits(&self, _session: &SessionId, _latest_user: Option<&str>) -> bool {
        self.turn_end_waits.load(Ordering::SeqCst)
    }
    fn local_turn_ending(
        &self,
        _key: &str,
        _session: &SessionId,
        _deliveries: &[DeliveryId],
        latest_user: Option<&str>,
    ) -> Option<host::TurnEnding> {
        if self
            .completes_turns
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Some(host::TurnEnding::Completed);
        }
        if self.program_ended.load(Ordering::SeqCst) {
            return Some(host::TurnEnding::HostExited);
        }
        let error = self.failed_turn.lock().unwrap().clone()?;
        if let Some(prompt) = self.failed_turn_prompt.lock().unwrap().as_deref() {
            if latest_user != Some(prompt) {
                return None;
            }
        }
        Some(host::TurnEnding::Failed(Box::new(super::read::host_error(
            &super::read::opencode2_error(&error),
        ))))
    }
}

/// The time at which the clock of a [`Fixture`]'s runner starts, in milliseconds.
const CLOCK_START: u64 = 1_000_000;

/// A runner whose sessions run on one [`StandInHost`], with the compaction
/// state production attaches to every runner.
pub struct Fixture {
    pub _dir: tempfile::TempDir,
    pub runner: Arc<Runner>,
    pub host: Arc<StandInHost>,
    pub provider: Arc<FakeProvider>,
    pub clock: Arc<AtomicU64>,
    pub store: Arc<cortexkit_store::SqliteStore>,
    pub ledger: SharedLedger,
}

pub fn fixture() -> Fixture {
    fixture_for(crate::runner::host::OPENCODE2)
}

pub fn fixture_for(harness: &'static str) -> Fixture {
    fixture_with_hosts(harness, &[harness])
}

pub fn fixture_for_harness_move(harness: &'static str, target: &'static str) -> Fixture {
    let fixture = fixture_with_hosts(harness, &[harness, target]);
    fixture.host.exports.store(true, Ordering::SeqCst);
    fixture
}

fn fixture_with_hosts(harness: &'static str, hosts: &[&str]) -> Fixture {
    let dir = crate::tests::module_data_dir();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    fixture_over(dir, harness, hosts, store, ledger)
}

/// A new host and runner over the store and ledger that a start opened in `dir`.
pub fn fixture_over(
    dir: tempfile::TempDir,
    harness: &'static str,
    hosts: &[&str],
    store: Arc<cortexkit_store::SqliteStore>,
    ledger: SharedLedger,
) -> Fixture {
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
    let host = StandInHost::new(ledger.clone(), Some(provider.clone()));
    host.structured_on_send
        .store(harness != crate::runner::host::PI, Ordering::SeqCst);
    let clock = Arc::new(AtomicU64::new(CLOCK_START));
    Fixture {
        _dir: dir,
        runner: runner_on(
            &store,
            &ledger,
            &host,
            &provider,
            &clock,
            hosts
                .iter()
                .map(|&name| (name.to_owned(), host.clone() as Arc<dyn host::Host>))
                .collect(),
            None,
        ),
        host,
        provider,
        clock,
        store,
        ledger,
    }
}

fn runner_on(
    store: &Arc<cortexkit_store::SqliteStore>,
    ledger: &SharedLedger,
    host: &Arc<StandInHost>,
    provider: &Arc<FakeProvider>,
    clock: &Arc<AtomicU64>,
    hosts: BTreeMap<String, Arc<dyn host::Host>>,
    move_hosts: Option<Box<dyn super::move_hosts::MoveHosts>>,
) -> Arc<Runner> {
    let tick = clock.clone();
    let runner = build_test_runner(
        store.clone(),
        crate::high_water::test_handle(store),
        ledger.clone(),
        hosts,
        Some(Arc::new(ProviderHandle(provider.clone()))),
        Arc::new(move || tick.load(Ordering::SeqCst)),
        move_hosts,
    )
    .unwrap();
    // Production always attaches compaction state (`wire::start_compaction`), which is
    // erased with the session. It also keeps each session's history-version floor, the
    // lowest history version the session may serve next, so a session never serves a
    // version it served before.
    super::test_providers::attach_to_runner(
        &runner,
        store,
        &Arc::new(super::test_providers::Mc::default()),
    );
    host.serve(&runner);
    runner
}

impl Fixture {
    /// The same store, ledger and host under a new runner, as after a module restart.
    pub fn restart(&mut self) {
        self.restart_with(self.runner.hosts.clone());
    }
    /// A restart after which only `hosts` are switched on.
    pub fn restart_with(&mut self, hosts: BTreeMap<String, Arc<dyn super::host::Host>>) {
        self.restart_with_adapters(hosts, None);
    }

    /// Use the same move-host stand-in for installing imports and removing their native copies.
    pub fn restart_with_move_hosts(&mut self, move_hosts: Box<dyn super::move_hosts::MoveHosts>) {
        self.restart_with_adapters(self.runner.hosts.clone(), Some(move_hosts));
    }

    fn restart_with_adapters(
        &mut self,
        hosts: BTreeMap<String, Arc<dyn super::host::Host>>,
        move_hosts: Option<Box<dyn super::move_hosts::MoveHosts>>,
    ) {
        self.runner = runner_on(
            &self.store,
            &self.ledger,
            &self.host,
            &self.provider,
            &self.clock,
            hosts,
            move_hosts,
        );
    }
    pub async fn call(
        &self,
        binding: &Binding,
        method: &str,
        params: Value,
    ) -> Result<Value, Refusal> {
        let body = json!({"method": method, "params": params}).to_string();
        self.runner
            .dispatch(binding, body.as_bytes())
            .await
            .map(|text| serde_json::from_str(&text).unwrap())
    }
    /// Wait for the accepted send's hand-over and observation task to release admission.
    pub async fn handover_finished(&self, session_ref: &str) {
        let _gate = self.runner.send_gate(session_ref).await;
    }

    /// Let the host report what it stored, and the runner act on it.
    pub async fn observe(&self, session_ref: &str) {
        self.runner.catch_up(session_ref).await;
        self.runner.observe(session_ref).await;
    }
}

/// The binding of prefrontal-core, the owner, on OpenCode 2 session `s1`.
pub fn owner() -> Binding {
    binding_as("prefrontal-core")
}

/// The binding of `module` on OpenCode 2 session `s1`, under the scope prefrontal-core
/// owns.
pub fn binding_as(module: &str) -> Binding {
    let principal = |module: &str| subc_protocol::Principal::Reserved {
        module_id: module.into(),
    };
    let mut binding = Binding {
        identity: BindIdentity::new(crate::runner::host::OPENCODE2, "s1"),
        principal: Some(principal(module)),
        stamp: Some(ScopeStamp::new(
            principal("prefrontal-core"),
            "agent-scope",
            1,
            ScopeKind::Worker,
        )),
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    binding.set_folder("/tmp/project");
    binding
}
