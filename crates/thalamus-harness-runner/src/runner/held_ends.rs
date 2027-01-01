//! Ending the runs of a host a holder keeps (`thalamus_holder`), from that host's own
//! evidence alone.
//!
//! A run on a holder-managed host ends only from the host: its own turn ending (the
//! runner's observation, as for every host), the holder's `exit` notice, the holder's loss
//! together with the host proven gone, or a module start finding every process the
//! holder recorded proven gone. Never from a module clock, and never while the host's
//! state is unknown: an Unknown host keeps its runs open. Each ending here sets the run
//! `interrupted` with one of a closed set of reasons, and writes its `run_ended` in the
//! same transaction.
//!
//! The reasons are llm-runner's open `reason` string (CONTRACT §6.5 allows a runner's own
//! values): `host_exited` is llm-runner's own; `holder_lost`, `keeper_lost`,
//! `host_gone_at_start`, `host_stdin_broken` and `plugin_replaced` are this runner's.
//! A stop the holder records as requested by the module maps to `runner_shutdown`.
use super::*;
use crate::agent_data::freeze::{Frozen, Work};
use std::collections::BTreeSet;

/// The holder's link closed and its recorded pid and start time are proven gone, and so is
/// the host's: the keeper stopped the host as its holder died.
pub const HOLDER_LOST: &str = "holder_lost";
/// The keeper died on its own; the holder stopped the host it no longer parents.
pub const KEEPER_LOST: &str = "keeper_lost";
/// A line to a held Pi's stdin may be partly written, so no other command could reach that
/// Pi: the module stopped it through its holder, and starts a fresh one.
#[cfg(any(unix, windows))]
pub const HOST_STDIN_BROKEN: &str = "host_stdin_broken";
/// The module replaced the host for a changed plugin or at the bound of a launch update.
pub const PLUGIN_REPLACED: &str = "plugin_replaced";
/// A module start found every process of the host's holder proven gone, with no recorded
/// end that says more: the daemon's containment kill, or the holder's own orphan stop.
pub const HOST_GONE_AT_START: &str = "host_gone_at_start";

/// The reason a run ends with when its host ended as the holder recorded or reported
/// `exit`. `stopped` is a fenced stop this module's own stop sent once it had sealed the
/// runs `runner_shutdown`; a run that seal didn't reach (its time ran out) ends the same
/// way. No recorded reason (a containment kill) and `orphan_stop` both mean no instance
/// was there to see the host go.
pub fn reason_of(exit: Option<HeldExit>) -> &'static str {
    match exit {
        Some(HeldExit::HostExited) => HOST_EXITED,
        Some(HeldExit::KeeperLost) => KEEPER_LOST,
        Some(HeldExit::Stopped) => RUNNER_SHUTDOWN,
        Some(HeldExit::OrphanStop) | None => HOST_GONE_AT_START,
    }
}

/// How a held host ended, as its holder recorded or reported it. The module converts its
/// holder's own exit reason into this (`crate::held_exit`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeldExit {
    /// The host exited on its own.
    HostExited,
    /// The keeper died on its own, and the holder stopped the host it no longer parented.
    KeeperLost,
    /// A fenced stop sent by this module's own stop.
    Stopped,
    /// The holder stopped the host when it found itself orphaned.
    OrphanStop,
}

/// Which sessions run on one held host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeldHost {
    /// All OpenCode 2 sessions, when disabling the harness rather than one server.
    Opencode2,
    /// One OpenCode 2 server, identified by its holder id in this module's data folder.
    Opencode2Server {
        holder_id: &'static str,
        root: std::path::PathBuf,
    },
    /// A hosted Pi head: the Pi sessions whose entries live in this session file.
    PiHead(std::path::PathBuf),
}

impl HeldHost {
    pub(super) fn harness(&self) -> &'static str {
        match self {
            Self::Opencode2 | Self::Opencode2Server { .. } => crate::runner::host::OPENCODE2,
            Self::PiHead(_) => crate::runner::host::PI,
        }
    }

    pub(super) fn runs(&self, session: &SessionRecord) -> bool {
        self.runs_on(&session.harness, session.content.as_ref())
    }

    /// Whether a session on `harness`, stored under `content`, runs on this host.
    pub fn runs_on(
        &self,
        harness: &str,
        content: Option<&store::harness_content::ContentLocator>,
    ) -> bool {
        match self {
            Self::Opencode2 => harness == crate::runner::host::OPENCODE2,
            Self::Opencode2Server { holder_id, root } => {
                host::holder_of_session(harness, content, root) == Some(*holder_id)
            }
            Self::PiHead(file) => {
                harness == crate::runner::host::PI
                    && matches!(
                        content,
                        Some(store::harness_content::ContentLocator::Pi { file: held, .. })
                            if same_file(held, file)
                    )
            }
        }
    }
}

/// Whether `a` and `b` name one file: the extension reports the path Pi opened, and the
/// holder records the path the module launched Pi with, which may reach it another way.
fn same_file(a: &std::path::Path, b: &std::path::Path) -> bool {
    a == b
        || std::fs::canonicalize(a)
            .ok()
            .is_some_and(|a| std::fs::canonicalize(b).is_ok_and(|b| a == b))
}

impl Runner {
    /// The native sessions of every session whose host a holder keeps
    /// ([`host::Host::holder_managed`]), as its record names them. A restart's sweep leaves
    /// the deliveries handed to these in flight: such a host outlived the restart, and
    /// settles each from its own evidence (a landing it reports or stores, or its end as
    /// its holder proves it, [`Self::end_held_runs`]).
    pub fn held_host_sessions(&self) -> Result<BTreeSet<String>, Error> {
        let mut held = BTreeSet::new();
        for session_ref in self.store.session_refs()? {
            let Some(session) = self
                .store
                .snapshot(&session_ref, |tx| tx.session::<SessionRecord>())?
            else {
                continue;
            };
            let Some(host) = &session.host else {
                continue;
            };
            if self
                .host_for(&session)
                .is_ok_and(|selected| selected.holder_managed(session.content.as_ref()))
            {
                held.insert(host.id.0.clone());
            }
        }
        Ok(held)
    }

    /// End every run on `host` that its host had taken (`active` or `paused`; a run whose
    /// prompt never reached the host stays `pending`, and its prompt lands on the next
    /// host) as `interrupted` with `reason`, each with its `run_ended`. Answers the runs
    /// ended. The session record itself is unchanged.
    ///
    /// The host's end also settles what was handed to it: each delivery still in flight
    /// there has an unknown outcome now, since the host can no longer report its landing
    /// (the receipt contract's `handed_to_host` → `outcome_unknown`), and a pending run
    /// whose prompt went to that host ends too, even if observation hadn't folded a
    /// landing into the run yet. Only a send with an unknown outcome reads `unknown`.
    pub async fn end_held_runs(&self, host: &HeldHost, reason: &str) -> Result<Vec<String>, Error> {
        self.end_held_runs_through(host, reason, None).await
    }

    /// [`Self::end_held_runs`], with `next`, the host that follows the ended one over the
    /// same sessions, reached first. A host can keep a prompt it was handed waiting to run
    /// where it outlives the host's process (OpenCode 2's session inbox lives in the
    /// server's data folder), and the next host would run it later, out of turn, as a run
    /// no send owns. So before anything settles, each delivery still handed to the ended
    /// host, or given an unknown outcome by the sweep of a stop that ended it, is put to
    /// `next`: one it never stored, and withdrew from where it waited, never reached the
    /// model. Its receipt goes `not_sent` (with a `not_forwarded` proof from
    /// `handed_to_host`; `host_exited_before_landing` from `outcome_unknown`, as
    /// [`store::Tx::never_forwarded`] says), in the write that gives its send its next
    /// hand-over:
    ///
    /// - a send starting its own run, still pending, is handed over again once under a
    ///   new delivery id, as any provably unforwarded prompt is, and reads
    ///   `not_delivered` if it was handed over again already;
    /// - a steer joining a run that ended here (or before) starts a run of its own, as a
    ///   message that comes after its turn's end does;
    /// - a steer joining a run still waiting to start is handed over again, joining it.
    ///
    /// A stored prompt lands its receipt before the run is considered for replay. Only
    /// deliveries the next host can't account for get the unknown outcome above. Checking
    /// comes first because a send told `unknown` stays so.
    pub async fn end_held_runs_through(
        &self,
        host: &HeldHost,
        reason: &str,
        next: Option<&dyn NextHost>,
    ) -> Result<Vec<String>, Error> {
        let mut ended = Vec::new();
        for session_ref in self.store.session_refs()? {
            let Some(read) = self
                .store
                .snapshot(&session_ref, |tx| tx.session::<SessionRecord>())?
                .filter(|session| host.runs(session))
            else {
                continue;
            };
            let _guard = self.lock(&session_ref).await;
            let _activity = match host {
                HeldHost::Opencode2 | HeldHost::Opencode2Server { .. } => {
                    // A move cannot start while we withdraw prompts through the next
                    // server. If the source is already frozen, leave it unchanged.
                    match self.store.cuts.gate.enter(&session_ref, Work::Write) {
                        Ok(activity) => Some(activity),
                        Err(Frozen::Moving(cut)) => {
                            let can_withdraw = next.is_some() && read.host.is_some();
                            match self.frozen_ending_work(&session_ref, can_withdraw) {
                                Ok(false) => {}
                                Ok(true) => {
                                    tracing::warn!(target: "runner", session_ref, session = %read.session, %cut, reason,
                                    "a frozen session may still have ended-server work; leaving it untouched")
                                }
                                Err(error) => {
                                    tracing::warn!(target: "runner", session_ref, session = %read.session, %cut, reason, %error,
                                    "could not check a frozen session for ended-server work")
                                }
                            }
                            continue;
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                HeldHost::PiHead(_) => None,
            };
            let withdrawn = match next {
                Some(next) => self.settle_on_next_host(&session_ref, &read, next).await?,
                None => BTreeSet::new(),
            };
            ended.extend(self.end_held_session(
                &session_ref,
                &read,
                reason,
                &withdrawn,
                Some(host),
                Default::default(),
            )?);
        }
        Ok(ended)
    }

    // A move requires no active or pending runs and no undelivered sends. An old
    // outcome-unknown receipt can still have host metadata after its send settled.
    fn frozen_ending_work(&self, session_ref: &str, can_withdraw: bool) -> Result<bool, Error> {
        use thalamus_harness::ledger::ReceiptState;
        self.store.snapshot(session_ref, |tx| {
            if !tx.live_runs::<RunRecord>()?.is_empty() {
                return Ok(true);
            }
            for (_, delivery_id) in tx.in_flight_sends()? {
                if tx.delivery_receipt(&delivery_id)?.is_some_and(|receipt| {
                    receipt.state == ReceiptState::HandedToHost
                        || (can_withdraw
                            && receipt.state == ReceiptState::OutcomeUnknown
                            && receipt.host_metadata.is_some())
                }) {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }

    /// The holder has proved its private host gone. Unlike a requested park, this
    /// transition must also settle a busy session. Match the stored host identity,
    /// not the native session id (which the replacement can reuse).
    #[cfg(any(unix, windows))]
    pub async fn park_exited_generation(
        &self,
        reference: &str,
        key: &str,
        generation: &str,
        reason: &str,
        unlanded: &BTreeSet<String>,
    ) -> Result<(), Error> {
        let mut guard = Some(self.lock(reference).await);
        // A departure leaves the old handle in a permanently frozen snapshot.
        // Its process is gone, but parking the snapshot can never succeed and
        // would hold up every new launch at startup. A temporary freeze still
        // needs settlement if the move is cancelled.
        if self.store.cuts.gate.closed(reference) || self.has_left(reference) {
            return Ok(());
        }
        let Some(session) = self
            .store
            .snapshot(reference, |tx| tx.session::<SessionRecord>())?
            .filter(|session| {
                session.key == key
                    && !session.parked
                    && session.ended_reason.is_none()
                    && session.expired_at.is_none()
                    && session
                        .host
                        .as_ref()
                        .is_some_and(|host| host.host.id.0 == generation)
            })
        else {
            return Ok(());
        };
        let runs = self
            .store
            .snapshot(reference, |tx| tx.live_runs::<RunRecord>())?;
        let mut structured = std::collections::BTreeMap::new();
        for run in runs.into_iter().filter(|run| run.has_journal_submits()) {
            let attempts = self
                .read_journal_submits(reference, &session, &run, &mut guard)
                .await?;
            structured.insert(run.run_id, attempts);
        }
        self.end_held_session(reference, &session, reason, unlanded, None, structured)?;
        self.forget_host_activity(reference);
        self.wake.notify_one();
        Ok(())
    }

    // The caller holds the session guard. For a private process, the parked flag,
    // cleared handle and settled runs must become visible in the same write.
    fn end_held_session(
        &self,
        session_ref: &str,
        read: &SessionRecord,
        reason: &str,
        withdrawn: &BTreeSet<String>,
        shared: Option<&HeldHost>,
        mut structured: std::collections::BTreeMap<String, Vec<super::structured::JournalSubmit>>,
    ) -> Result<Vec<String>, Error> {
        if self.block_order_on(&read.harness)
            && self.store.snapshot(session_ref, |tx| {
                Ok(tx
                    .session::<SessionRecord>()?
                    .is_some_and(|session| shared.is_none_or(|host| host.runs(&session))))
            })?
        {
            self.abandon_ordered_display(session_ref, |_, _| true)?;
        }
        let stopping_for_update =
            self.host_drain_phase(read) == Some(super::host_drain::Phase::Stopping);
        let unknown = self.settle_handed(session_ref, withdrawn)?;
        let now = self.now();
        // Taken before the store's writer, as every ledger change takes it, and only
        // when this write changes receipts.
        let ledger = if withdrawn.is_empty() {
            None
        } else {
            Some(self.ledger.lock().map_err(|_| "ledger mutex poisoned")?)
        };
        let mut notices = Vec::new();
        let mut after = read.clone();
        if shared.is_none() {
            after.host = None;
            after.parked = true;
            after.parked_recovery = false;
        }
        let written = self.write_patch(
            session_ref,
            &record_patch::RecordPatch::between(read, &after),
            |tx, session| {
                let mut ended = Vec::new();
                if shared.is_some_and(|host| !host.runs(session)) {
                    return Ok(ended);
                }
                let mut proven = BTreeSet::new();
                if let Some(ledger) = &ledger {
                    for id in withdrawn {
                        if let Some(notice) = tx.never_forwarded(ledger, id, now)? {
                            notices.push(notice);
                            proven.insert(id.clone());
                        }
                    }
                }
                // A restart needs the calls and steer membership of each live run,
                // but not those of any earlier turn on the same host.
                let mut runs = tx
                    .live_run_rows()?
                    .into_iter()
                    .map(|(id, _)| {
                        tx.run::<RunRecord>(&id)?
                            .ok_or(rusqlite::Error::InvalidQuery)
                    })
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for run in runs.iter_mut() {
                    if run.lineage != session.lineage || run.terminal() || run.is_spend_paused() {
                        continue;
                    }
                    let mut restartable = run.state == "active";
                    if run.state == "pending" {
                        // A pending run may already have a settled send.
                        let Some(mut send) = tx.send::<SendRecord>(&run.send_id)?.filter(|send| {
                            send.run_id == run.run_id && send.send_id == run.send_id
                        }) else {
                            continue;
                        };
                        // A landed prompt belongs to the ended host even if observation
                        // hasn't made its run active. A prompt still waiting can run on
                        // the next host and must not take this holder's end reason.
                        let uncertain = unknown.contains(&send.delivery_id);
                        if !uncertain
                            && !tx
                                .delivery_receipt(&send.delivery_id)?
                                .is_some_and(|receipt| {
                                    matches!(
                                        receipt.state,
                                        thalamus_harness::ledger::ReceiptState::Landed { .. }
                                    )
                                })
                        {
                            continue;
                        }
                        restartable = !uncertain;
                        if uncertain && send.delivered.is_none() {
                            send.delivered = Some(Delivered::new("unknown"));
                            tx.put_send(&send.send_id, &send)?;
                            tx.event(json!({"event": "delivered",
                                    "send_id": send.send_id, "as": "unknown"}));
                        }
                    }
                    if self.resume_after_restart() && restartable {
                        // Its prompt has landed, so the run has started, also when no
                        // observation has said so yet.
                        run.state = "active".into();
                        self.seal_restart_cut(tx, run, now, reason)?;
                        if run.terminal() {
                            ended.push(run.run_id.clone());
                        }
                        continue;
                    }
                    run.state = "interrupted".into();
                    run.reason = Some(reason.to_owned());
                    run.ended_at = Some(now);
                    if run.has_journal_submits() {
                        run.finish_journal_submits(
                            structured.remove(&run.run_id).unwrap_or_default(),
                        );
                    }
                    tx.put_run(&run.run_id, &*run)?;
                    tx.event(json!({"event": "run_ended", "run_id": run.run_id,
                            "state": run.state, "reason": run.reason}));
                    ended.push(run.run_id.clone());
                }
                if proven.is_empty() && !stopping_for_update {
                    return Ok(ended);
                }
                for send in &mut tx.live_sends_on::<SendRecord>(&session.lineage)? {
                    // A steer accepted just before the stop fence could still be
                    // waiting for its first hand-over. The dead turn cannot take it.
                    let never_handed = stopping_for_update
                        && send.delivery == "steer"
                        && send.prompt.is_some()
                        && tx.delivery_receipt(&send.delivery_id)?.is_none();
                    if proven.contains(&send.delivery_id) || never_handed {
                        // A withdrawn steer may name a turn that ended before the
                        // host did. Preserve the distinction between its own send
                        // and a joined send without loading that turn's calls.
                        if !runs.iter().any(|r| r.run_id == send.run_id) {
                            if let Some(run) = tx.run_state::<RunRecord>(&send.run_id)? {
                                runs.push(run);
                            }
                        }
                        hand_over_withdrawn(
                            tx,
                            session_ref,
                            session,
                            send,
                            &mut runs,
                            now,
                            never_handed,
                        )?;
                    }
                }
                Ok(ended)
            },
        )?;
        drop(ledger);
        self.publish_restart_wait(session_ref)?;
        if let Some((_, runs)) = written {
            for notice in notices {
                notice.publish();
            }
            if !runs.is_empty() {
                self.dispatched_calls.forget(session_ref);
                tracing::warn!(target: "runner", session_ref, reason, runs = ?runs,
                        "the runs on an ended held host end interrupted");
            }
            return Ok(runs);
        }
        Ok(Vec::new())
    }

    /// Land prompts found in the replacement's history and return the deliveries it
    /// proves never reached the model. Leave unproven deliveries for `settle_handed`.
    async fn settle_on_next_host(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        next: &dyn NextHost,
    ) -> Result<BTreeSet<String>, Error> {
        use thalamus_harness::{contract::DeliveryId, ledger::ReceiptState};
        let mut withdrawn = BTreeSet::new();
        let Some(native) = session.host.as_ref().map(|host| host.id.0.clone()) else {
            return Ok(withdrawn);
        };
        let sends = self
            .store
            .snapshot(session_ref, |tx| tx.in_flight_sends())?;
        for (send_id, delivery_id) in sends {
            let id = DeliveryId(delivery_id.clone());
            let Some(receipt) = self.receipts.record(&id)? else {
                continue;
            };
            let Some(ids) = receipt.host_metadata.filter(|_| {
                // Still handed, or already given an unknown outcome by the stop's sweep of
                // what was in flight, which ran before this host's runs could end.
                matches!(
                    receipt.state,
                    ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                )
            }) else {
                continue;
            };
            match next.withdraw_unstored(&native, &ids.message_id.0).await {
                Ok(PromptDisposition::Withdrawn) => {
                    tracing::info!(target: "runner", session_ref, send = %send_id,
                        "a prompt the ended host never took in was withdrawn; its send is handed over again");
                    withdrawn.insert(delivery_id);
                }
                Ok(PromptDisposition::Stored) => {
                    tracing::info!(target: "runner", session_ref, send = %send_id,
                        "the next host holds a prompt the ended host was handed; its receipt lands");
                    self.land_from_history(&id, ids)?;
                }
                Ok(PromptDisposition::Unknown) => {}
                Err(error) => {
                    tracing::warn!(target: "runner", session_ref, send = %send_id, %error,
                        "whether the ended host took a prompt in can't be told; its outcome is unknown");
                }
            }
        }
        Ok(withdrawn)
    }

    /// Land delivery `id`'s receipt because the next host holds its prompt as the message
    /// `ids` names, recording what the host's own history intake records when it reads
    /// that message. A receipt already landed, by that intake or earlier, stays as it is,
    /// so a later read of the same message changes nothing.
    fn land_from_history(
        &self,
        id: &thalamus_harness::contract::DeliveryId,
        ids: thalamus_harness::ledger::HostDeliveryMetadata,
    ) -> Result<(), Error> {
        use thalamus_harness::{
            contract::LandedVia,
            ledger::{LandedEvidence, ReceiptState, Timestamp},
        };
        let mut ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
        let Some(receipt) = ledger.record(id)? else {
            return Ok(());
        };
        let now = Timestamp(self.now());
        match receipt.state {
            ReceiptState::HandedToHost => {
                ledger.land_named(id, ids, now)?;
            }
            ReceiptState::OutcomeUnknown => {
                ledger.transition(
                    id,
                    ReceiptState::Landed {
                        via: LandedVia::Native,
                        evidence: LandedEvidence::HostHistory {
                            message_id: ids.message_id,
                        },
                    },
                    now,
                )?;
            }
            // Landed by the history intake while the next host was asked, or settled
            // otherwise: receipts only move forward.
            _ => {}
        }
        Ok(())
    }

    /// Every delivery of `session_ref`'s sends that is still in flight to a host that has
    /// ended, but for those in `withdrawn` (which provably never reached it), gets an
    /// unknown outcome. Answers the delivery ids whose outcome is unknown now, those
    /// already so included. Each delivery's state is looked up first, so a session with
    /// thousands of settled deliveries holds the ledger only for the few still in flight.
    fn settle_handed(
        &self,
        session_ref: &str,
        withdrawn: &BTreeSet<String>,
    ) -> Result<BTreeSet<String>, Error> {
        use thalamus_harness::{
            contract::DeliveryId,
            ledger::{ReceiptState, Timestamp},
        };
        let mut sends = self
            .store
            .snapshot(session_ref, |tx| tx.in_flight_sends())?;
        sends.retain(|(_, delivery)| !withdrawn.contains(delivery));
        if sends.is_empty() {
            return Ok(BTreeSet::new());
        }
        let mut ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
        let mut unknown = BTreeSet::new();
        // In the order the sends came.
        for (_, delivery_id) in sends {
            let id = DeliveryId(delivery_id.clone());
            let Some(receipt) = ledger.record(&id)? else {
                continue;
            };
            match receipt.state {
                ReceiptState::HandedToHost => {
                    ledger.transition(&id, ReceiptState::OutcomeUnknown, Timestamp(self.now()))?;
                    unknown.insert(delivery_id);
                }
                ReceiptState::OutcomeUnknown => {
                    unknown.insert(delivery_id);
                }
                _ => {}
            }
        }
        Ok(unknown)
    }
}

/// What the replacement host can prove about a prompt handed to the ended host.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromptDisposition {
    /// The prompt was never stored and cannot run later: it was withdrawn or never queued.
    Withdrawn,
    /// The host has the prompt under its recorded message ID.
    Stored,
    /// The host cannot prove either outcome, for example because it doesn't hold the session.
    Unknown,
}

/// The host that follows an ended one over the same sessions.
#[async_trait::async_trait]
pub trait NextHost: Send + Sync {
    /// Probe history and, if the prompt still waits in the inbox, withdraw it.
    async fn withdraw_unstored(
        &self,
        session: &str,
        message: &str,
    ) -> Result<PromptDisposition, String>;
}

/// In the write that ends the runs of an ended host, give `send`, whose delivery
/// provably never reached that host's model (its receipt recorded so in the same write),
/// its next hand-over, as [`Runner::end_held_runs_through`] describes. `runs` are the
/// session's runs as this write left them.
fn hand_over_withdrawn(
    tx: &mut store::Tx<'_>,
    session_ref: &str,
    session: &SessionRecord,
    send: &mut SendRecord,
    runs: &mut Vec<RunRecord>,
    now: u64,
    never_handed: bool,
) -> rusqlite::Result<()> {
    // A send settled otherwise, or on a session that takes nothing more, is left to the
    // observation, which reads the receipt as `not_sent`.
    if session.ended_reason.is_some()
        || send.delivered.as_ref().is_some_and(|delivered| {
            delivered.r#as != cortexkit_role_llm_runner::send::delivered_as::PENDING
        })
    {
        return Ok(());
    }
    let Some(text) = tx
        .delivery_receipt(&send.delivery_id)?
        .map(|receipt| receipt.request.text)
        .or_else(|| {
            if never_handed {
                send.prompt.clone()
            } else {
                None
            }
        })
    else {
        return Ok(());
    };
    let own = runs
        .iter()
        .position(|run| run.run_id == send.run_id && run.send_id == send.send_id);
    let earlier = match own {
        // The send starts its own run, which hasn't started: the rule for every prompt
        // whose hand-over provably never reached its host (the observation's
        // `not_forwarded` handling), applied here so that no later send can be handed over
        // ahead of it. It goes again once; a second time it reads `not_delivered`.
        Some(index) if runs[index].state == "pending" => {
            let stopped = super::events::stopped_before_start(send, runs);
            if send.redelivered || stopped {
                let mut events = Vec::new();
                let mut changed = BTreeSet::new();
                super::events::not_delivered(
                    send,
                    runs,
                    if stopped {
                        cortexkit_role_llm_runner::send::REASON_WITHDRAWN
                    } else {
                        cortexkit_role_llm_runner::send::REASON_HANDOVER_FAILED
                    },
                    Some(thalamus_harness::ledger::not_forwarded_causes::NOT_FORWARDED),
                    now,
                    &mut events,
                    &mut changed,
                );
                for run in runs.iter().filter(|run| changed.contains(&run.run_id)) {
                    tx.put_run(&run.run_id, run)?;
                }
                for event in events {
                    tx.event(event);
                }
                tx.put_send(&send.send_id, send)?;
                tracing::warn!(target: "runner", session_ref, send = %send.send_id, stopped,
                    "a prompt withdrawn from an ended host isn't handed over again; it reads not_delivered");
                return Ok(());
            }
            let earlier = super::send::hand_over_again(send, text);
            send.redelivered = true;
            earlier
        }
        Some(_) => return Ok(()),
        None if send.delivery != "steer" => return Ok(()),
        // A steer: it joins another send's run.
        None => {
            let joined = runs.iter().position(|run| run.run_id == send.run_id);
            if joined.is_some_and(|index| !runs[index].terminal()) {
                super::send::rejoin_withdrawn_steer(send, text)
            } else {
                // Its run is over, so it is never put into that run, or into a tool result
                // of another: it starts a run of its own, as a message that arrives after
                // its turn has ended does.
                let left = send.run_id.clone();
                if let Some(index) = joined {
                    runs[index].steers.retain(|steer| *steer != send.send_id);
                }
                tx.leave_run(&left, &send.send_id)?;
                let earlier = super::send::start_withdrawn_steer(send, session_ref, text);
                if never_handed {
                    send.redelivered = false;
                }
                let run = RunRecord {
                    held_calls: Vec::new(),
                    restart: None,
                    tag_rendered: session.render_tags,
                    directives: send.directives.clone().unwrap_or_default(),
                    run_id: send.run_id.clone(),
                    lineage: session.lineage.clone(),
                    send_id: send.send_id.clone(),
                    scope: session.launch.scope.clone(),
                    agent_id: send.agent_id.clone(),
                    budget_hold: None,
                    spend_checks: None,
                    refuses_limit: send.refuses_limit,
                    state: "pending".into(),
                    reason: None,
                    error: None,
                    end_detail: None,
                    causes: None,
                    context_ceiling: None,
                    calls: vec![],
                    call_cursors: BTreeMap::new(),
                    calls_lineage_changed: false,
                    start_message: None,
                    first_reply: None,
                    steers: vec![],
                    cancel_requested: false,
                    stopped_by_person: false,
                    started_at: None,
                    ended_at: None,
                    structured_output: None,
                    structured_request: None,
                    accepted_submits: Vec::new(),
                    // Provisional, as for a send's run: landing fixes them from the plan
                    // in effect as the run starts.
                    rich_ui: super::rich_ui::for_start(session),
                    rich_ui_steps: Vec::new(),
                    reply_method: None,
                    reply_method_steps: Vec::new(),
                    turn_end_stamp: None,
                    reminded: None,
                    answered: None,
                    route_decision_id: send.route_decision_id.clone(),
                    requested_tier: super::service_tier::starting(send, session),
                    applied_tier: Default::default(),
                    temperature: super::temperature::starting(send),
                    persistent: send.persistent,
                    routed_limits: None,
                    model_change: None,
                    model_boundaries: Vec::new(),
                    model: send.model.clone(),
                    effort_change_cache: None,
                    cache: super::cache_policy::of_frozen(&session.frozen),
                    hook_generation: session.hook_generation(),
                    // Only programs a holder keeps come here, and those are checked
                    // whole, not run by run.
                    catalog: None,
                };
                tx.put_run(&run.run_id, &run)?;
                runs.push(run);
                tx.event(
                    json!({"event": "send_requeued", "send_id": send.send_id, "run_id": left}),
                );
                tracing::info!(target: "runner", session_ref, send = %send.send_id, run = %left,
                    next = %send.run_id, "a steer its ended host never took in starts a run of its own");
                earlier
            }
        }
    };
    tx.copy_send_uploads(&earlier, &send.delivery_id)?;
    tx.put_send(&send.send_id, send)
}
