//! Ordered native-window ingestion, shared by the bridge and pending-prefix drain.
use super::dispatched_calls::DispatchMark;
use super::host_journal::PiHostFacts;
use super::window::unreadable;
use super::{store, Runner};
use crate::bridge::shim_v4::{Assigned, Batch, BatchAck, Step, StepFacts};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

mod opencode_steers;
pub use opencode_steers::OpencodeOrder;

#[derive(Clone, Copy)]
pub enum Observe<'a> {
    Default,
    Publish(PiHostFacts<'a>),
    /// One of the batches a read of the host's history is stored in.
    Part(PartOfRead<'a>),
}

/// One batch of a read of the host's history that is stored in several.
#[derive(Clone, Copy)]
pub struct PartOfRead<'a> {
    /// The rows' places in OpenCode's ordered history. It may also name messages already
    /// stored, as witnesses, not as writes.
    pub order: Option<&'a OpencodeOrder>,
    /// The same one for every batch of the read, in the order they are stored.
    pub so_far: &'a ReadSoFar,
    /// What the read goes on with after this batch.
    pub then: Then,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Then {
    /// Nothing: the runs are observed.
    End,
    /// The host accounted for its whole history; close the first intake with this batch.
    HistoryEnd,
    /// The person's next prompt. The runs are observed if the turn before it is over, so
    /// that a long history's runs end as it is taken in, and not all in one write.
    Prompt,
    /// More of the same turn, or a reply the caller has yet to look at. The runs are not
    /// observed: they would be seen without the rest of the turn's replies.
    MoreOfTheTurn,
}

/// What the batches of a read stored so far say about the rows after them, so that how a
/// read is cut into batches doesn't decide which of its turns are runs of their own.
#[derive(Default)]
pub struct ReadSoFar {
    /// When the turn of the last row stored ended, by the reply that ended it.
    turn_ended_at: std::sync::Mutex<Option<u64>>,
}

impl ReadSoFar {
    fn turn_ended_at(&self) -> Option<u64> {
        *self.turn_ended_at.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn set_turn_ended_at(&self, at: Option<u64>) {
        *self.turn_ended_at.lock().unwrap_or_else(|p| p.into_inner()) = at;
    }

    /// The next row follows one that isn't stored.
    pub fn row_left_out(&self) {
        self.set_turn_ended_at(None);
    }
}

impl Runner {
    /// Whether every step of `steps` is a confirmation, naming its model request, that
    /// the session's last recorded step already is: the same request id through the same
    /// entry. A step that names no request is never one.
    fn confirms_again(&self, session_ref: &str, steps: &[Step]) -> Result<bool, super::Error> {
        if steps.is_empty() {
            return Ok(false);
        }
        let (_, state) = self.store.read(session_ref, |tx| tx.transport())?;
        let last = &state["last_step"];
        Ok(steps.iter().all(|step| {
            step.included_through_mid.is_some()
                && step
                    .request_id
                    .as_deref()
                    .is_some_and(|id| last["request_id"] == id)
                && last["included_through_mid"] == json!(step.included_through_mid)
        }))
    }

    /// Take in `batch`, rows of the host read with the session's lock released. `read_at`
    /// is where the hand-outs of calls stood when that read began
    /// ([`super::dispatched_calls`]): a reply stored now drops only the calls handed out
    /// before it.
    pub async fn batch_locked(
        &self,
        session_ref: &str,
        batch: Batch,
        observe: bool,
        guard: &mut Option<super::session_lock::SessionGuard>,
        read_at: DispatchMark,
    ) -> Result<BatchAck, &'static str> {
        // Reads can ingest newly finished host messages while installing a shorter
        // context window. Heap-allocate intake's large future so those nested async
        // calls do not overflow the executor thread's stack.
        Box::pin(self.batch_locked_inner(
            session_ref,
            batch,
            observe.then_some(Observe::Default),
            guard,
            None,
            read_at,
        ))
        .await
    }

    /// [`crate::bridge::shim_v4::WindowIngest::batch`] for rows the host began reading at
    /// `read_at` ([`Runner::dispatch_mark`], noted before the read): a host that reads its
    /// rows itself says when it began, so a call handed out while it read, or while the
    /// batch waited for the session's lock, stays out when the batch stores a reply.
    pub async fn batch_read_at(
        &self,
        session_ref: &str,
        batch: Batch,
        read_at: DispatchMark,
    ) -> Result<BatchAck, &'static str> {
        self.stored_model_answer(session_ref, &batch).await;
        let mut guard = Some(self.bridge_lock(session_ref).await?);
        self.batch_locked(session_ref, batch, true, &mut guard, read_at)
            .await
    }

    /// Take in one batch of a read of the host's history that is stored in several. When
    /// the last of them says [`Then::MoreOfTheTurn`], the caller reports the host once it
    /// has dealt with what follows ([`Runner::host_reported`]).
    pub async fn batch_of_read(
        &self,
        session_ref: &str,
        batch: Batch,
        read_at: DispatchMark,
        part: PartOfRead<'_>,
    ) -> Result<BatchAck, &'static str> {
        self.stored_model_answer(session_ref, &batch).await;
        let mut guard = Some(self.bridge_lock(session_ref).await?);
        Box::pin(self.batch_locked_inner(
            session_ref,
            batch,
            Some(Observe::Part(part)),
            &mut guard,
            None,
            read_at,
        ))
        .await
    }

    /// Publish the host's in-memory facts from this batch after the rows commit and
    /// before observing runs under the same guard. A refused write publishes nothing.
    pub async fn batch_with_host_facts(
        &self,
        session_ref: &str,
        batch: Batch,
        kept: Option<usize>,
        read_at: DispatchMark,
        facts: PiHostFacts<'_>,
    ) -> Result<BatchAck, &'static str> {
        self.stored_model_answer(session_ref, &batch).await;
        let mut guard = Some(self.bridge_lock(session_ref).await?);
        let rewrite = kept.map(|count| super::lineage::PrefixRewrite {
            count,
            earlier_ids: Default::default(),
        });
        Box::pin(self.batch_locked_inner(
            session_ref,
            batch,
            Some(Observe::Publish(facts)),
            &mut guard,
            rewrite,
            read_at,
        ))
        .await
    }

    /// [`Self::batch_locked`] for a host that rewrote the session's history after its
    /// first `rewrite.count` entries, `batch` holding every message after those: the cut
    /// (or a copy of the kept entries, see [`super::lineage::PrefixPlan`]) and intake are
    /// one write, so no reader sees the kept entries without what follows them. A write
    /// that doesn't finish changes nothing.
    pub(super) async fn batch_locked_after_prefix(
        &self,
        session_ref: &str,
        rewrite: super::lineage::PrefixRewrite,
        batch: Batch,
        guard: &mut Option<super::session_lock::SessionGuard>,
        read_at: DispatchMark,
    ) -> Result<BatchAck, &'static str> {
        Box::pin(self.batch_locked_inner(
            session_ref,
            batch,
            Some(Observe::Default),
            guard,
            Some(rewrite),
            read_at,
        ))
        .await
    }

    async fn batch_locked_inner(
        &self,
        session_ref: &str,
        mut batch: Batch,
        observe: Option<Observe<'_>>,
        guard: &mut Option<super::session_lock::SessionGuard>,
        rewrite: Option<super::lineage::PrefixRewrite>,
        read_at: DispatchMark,
    ) -> Result<BatchAck, &'static str> {
        let mut retry = super::lineage::Retry::default();
        // Only PREFIX_UNFIT and PREFIX_FOLD_STALE reach this retry; retirement's
        // PREFIX_MOVED is returned as SESSION_BUSY. Live writers of a line's window
        // boundary and of its runs use the session lock held from planning to write, so no
        // current writer produces either here: they guard against a future writer outside
        // that lock. The failed transaction leaves no cut or batch intake, so each is
        // retried once: PREFIX_UNFIT with copying forced, and PREFIX_FOLD_STALE with a new
        // plan whose write folds the runs itself if they changed again. Neither can then
        // come back, which bounds the loop; any other refusal ends it immediately.
        //
        // A retry reuses `batch.messages`; it does not read the journal again. Every step
        // an attempt takes before its write is safe to run twice on the same messages:
        // settling a turn that had no owner commits on its own and then finds nothing left
        // to settle, and the place an attempt reserves for these messages in the session's
        // live event stream (`next_order`) publishes nothing when no write follows. The
        // one that isn't runs only the first time (`Retry::prepared`): a Pi message is
        // stored without the mark the module puts in front of text Pi would otherwise run
        // as a command (`pi_head::unmark_entry`), and a second pass would also remove a
        // mark the author typed.
        loop {
            let result = self
                .batch_locked_attempt(
                    session_ref,
                    &mut batch,
                    observe,
                    guard,
                    rewrite.as_ref().map(|rewrite| (rewrite, retry)),
                    read_at,
                )
                .await;
            retry.prepared = true;
            match result {
                Err(super::lineage::PREFIX_UNFIT) if !retry.force_copy => retry.force_copy = true,
                Err(super::lineage::PREFIX_FOLD_STALE) if !retry.fold_in_write => {
                    retry.fold_in_write = true;
                }
                result => return result,
            }
        }
    }

    /// Validate, plan and write one batch. `rewrite` pairs the host's prefix rewrite
    /// with what an earlier attempt at this batch settled. `PREFIX_UNFIT` and
    /// `PREFIX_FOLD_STALE` ask the wrapper to retry; other errors are batch refusals.
    pub async fn batch_locked_attempt(
        &self,
        session_ref: &str,
        batch: &mut Batch,
        observe: Option<Observe<'_>>,
        guard: &mut Option<super::session_lock::SessionGuard>,
        rewrite: Option<(&super::lineage::PrefixRewrite, super::lineage::Retry)>,
        read_at: DispatchMark,
    ) -> Result<BatchAck, &'static str> {
        let mut session = self
            .session(session_ref)
            .map_err(unreadable!())?
            .ok_or("session_missing")?;
        if session.lineage != batch.lineage {
            return Err("reopen");
        }
        if session.expired_at.is_some() {
            return Err("session_expired");
        }
        // A chat that is being brought back from the backup takes in what its host's store
        // holds beyond this index. All of it was written on the computer that the backup is
        // from, so it is over: it belongs to no run here and starts none.
        let history = self.store.cuts.gate.settling(session_ref);
        if session.parked && !history {
            return Err("host_parked");
        }
        if !session.excluded_message_ids.is_empty() {
            batch
                .messages
                .retain(|message| !session.excluded_message_ids.contains(&message.mid));
            for step in &mut batch.steps {
                step.step_facts
                    .retain(|facts| !session.excluded_message_ids.contains(&facts.mid));
            }
        }
        // A retry of a Pi model request (its first attempt committed, and the module
        // stopped before keeping the answer) confirms what the session's last step already
        // confirms for that same request. Recorded again, it would count the request's
        // render a second time. Only the window intake writes the last step, always under
        // the session's bridge lock, which is held from this read to the write below, so
        // the step read here is the one that write would replace.
        if rewrite.is_none()
            && batch.messages.is_empty()
            && batch.refusal.is_none()
            && self
                .confirms_again(session_ref, &batch.steps)
                .map_err(unreadable!())?
        {
            return Ok(BatchAck::default());
        }
        // A cut needs only the entry index, with no kept body read from the host. A copy
        // reads the kept bodies and replaces `session` with its planned new-line record.
        let moving = match rewrite {
            Some((rewrite, retry)) => {
                // Settle a previously unowned turn on the line where it was stored,
                // before the cut removes entries or the copy moves to another line.
                self.settle_deferred_turns(session_ref, &session)
                    .await
                    .map_err(unreadable!())?;
                let moving = self
                    .plan_prefix_rewrite(session_ref, &mut session, rewrite.count, retry, guard)
                    .await?;
                Some((moving, &rewrite.earlier_ids))
            }
            None => None,
        };
        // The plan carries a removed entry's run, write time and delivery for the same
        // message stored again, including a new id mapped by earlier_ids. The surviving
        // mid_owner table is consulted below only for user ids, parent ids and the messages a
        // change of harness brought along: any other reply with no parent needs the plan's
        // run, or it would take the newest kept entry's run. Usage/step marks, recorded calls and part numbers survive the cut separately
        // (store::truncate's module notes); they don't supply that reply's run.
        let replayed = match (moving.is_none(), observe) {
            (true, Some(Observe::Publish(PiHostFacts { replay, .. }))) => {
                let replay = replay.lock().unwrap();
                batch
                    .messages
                    .iter()
                    .filter(|message| replay.had(&session.lineage, &message.mid))
                    .map(|message| (message.mid.clone(), replay.removed[&message.mid].clone()))
                    .collect::<BTreeMap<_, _>>()
            }
            _ => BTreeMap::new(),
        };
        let restored = |mid: &str| -> Option<&super::lineage::RemovedEntry> {
            match &moving {
                Some((moving, earlier)) => moving
                    .removed(mid)
                    .or_else(|| earlier.get(mid).and_then(|earlier| moving.removed(earlier))),
                None => replayed.get(mid),
            }
        };
        let prepared = rewrite.is_some_and(|(_, retry)| retry.prepared);
        if session.harness == "pi" && !prepared {
            for message in &mut batch.messages {
                pi_served(message)?;
            }
        }
        // A message the host is still writing (`live`), or one the module would have to
        // read back from the host itself (`point_read`), was only ever sent by OpenCode 1's
        // plugin. No host sends either now: Pi's extension never sets them, and the
        // OpenCode 2 driver and the Claude Code host build their batches without them.
        if batch
            .messages
            .iter()
            .any(|message| message.live || message.point_read)
        {
            return Err("invalid_message");
        }
        #[cfg(any(test, feature = "test-seams"))]
        let part = super::tests_intake_cost::part("batch: decode");
        let now = self.now();
        let codec = store::entry_codec::for_session(&session).map_err(unreadable!())?;
        let mut decoded: Vec<_> = batch
            .messages
            .iter()
            .map(|message| {
                store::entry_codec::decode_with_id(codec, &message.message, &message.mid)
            })
            .collect();
        let facts_of = facts_by_mid(&batch.steps);
        for (message, entry) in batch.messages.iter().zip(&mut decoded) {
            for facts in facts_of.get(message.mid.as_str()).into_iter().flatten() {
                fill_step_facts(&mut entry.run_facts, facts);
                if facts.continues_turn {
                    entry.turn = false;
                }
                if facts.pictures.is_some() {
                    entry.pictures.clone_from(&facts.pictures);
                }
            }
        }
        let raw: Vec<_> = batch
            .messages
            .iter()
            .map(|m| m.message.to_string())
            .collect();
        let tags: Vec<Vec<store::window::RenderedTag>> = batch
            .messages
            .iter()
            .map(|m| {
                m.tags
                    .iter()
                    .map(|t| store::window::RenderedTag {
                        part_id: t.part_id.clone(),
                        n: t.n,
                    })
                    .collect()
            })
            .collect();
        if batch
            .messages
            .iter()
            .zip(&decoded)
            .any(|(m, entry)| entry.mid != Some(m.mid.as_str()))
        {
            let run = self
                .store
                .write(session_ref, |tx| {
                    let (_, mut state) = tx.transport()?;
                    // The line the session is on; the rewrite is not written here.
                    state["lineage"] = json!(batch.lineage);
                    state["ingest_error"] = json!("invalid_message");
                    state["refusal"] = json!({"reason":"transcript_unreadable"});
                    tx.put_transport(&state)?;
                    Ok(tx
                        .live_runs::<super::RunRecord>()?
                        .into_iter()
                        .rev()
                        .find(|run| run.state == "active")
                        .map(|run| run.run_id))
                })
                .map_err(unreadable!())?;
            if let Some(run_id) = run {
                self.set_step_refusal(
                    session_ref,
                    Some(super::StepRefusal {
                        run_id,
                        reason: "transcript_unreadable".into(),
                    }),
                );
            }
            return Err("invalid_message");
        }
        #[cfg(any(test, feature = "test-seams"))]
        drop(part);
        #[cfg(any(test, feature = "test-seams"))]
        let part = super::tests_intake_cost::part("batch: attribute before the write");
        // A turn stored earlier without an owner may have one by now. Settle it first, so
        // the entries below follow its run (a rewrite settled it before planning its cut or copy).
        if moving.is_none() {
            self.settle_deferred_turns(session_ref, &session)
                .await
                .map_err(unreadable!())?;
        }
        // Whether a delivery handed to the host may yet turn out to be one of this batch's
        // user entries. Read before the receipts below: a delivery that lands after this
        // read is bound by the time they are read, so an entry is taken for a person's turn
        // only when no delivery could still name it.
        let awaiting = session.head
            && self
                .store
                .snapshot(session_ref, |tx| tx.delivery_awaiting_binding())
                .map_err(unreadable!())?;
        // A steer the host took in with a later run than its own belongs to that run, and so
        // does the reply below it in this batch.
        self.join_late_steers(session_ref, &session)
            .map_err(unreadable!())?;
        let sends: Vec<super::SendRecord> = self
            .store
            .read(session_ref, |tx| tx.live_sends())
            .map_err(unreadable!())?;
        let mut messages = {
            let ledger = &self.receipts;
            let mut messages = std::collections::BTreeMap::new();
            for send in &sends {
                if let Some(receipt) = ledger
                    .record(&thalamus_harness::contract::DeliveryId(
                        send.delivery_id.clone(),
                    ))
                    .map_err(unreadable!())?
                {
                    if let Some(ids) = receipt.host_metadata {
                        messages.insert(ids.message_id.0, send.run_id.clone());
                    }
                }
            }
            messages
        };
        let mut deliveries = self.entry_deliveries(&sends).map_err(unreadable!())?;
        let entry_host = self.host_for(&session).ok();
        let opencode = session.harness == super::host::OPENCODE2;
        let limit_marker = |message: &Value| {
            if opencode {
                super::cut_steps::opencode_refused_continuation(message)
            } else {
                entry_host.is_some_and(|host| host.is_limit_stop_entry(message))
            }
        };
        let promotion = match observe {
            Some(Observe::Publish(facts)) => facts.promotion,
            _ => None,
        };
        let native_order = match observe {
            Some(Observe::Part(PartOfRead {
                order: Some(order), ..
            })) if opencode && moving.is_none() => Some(order),
            _ => None,
        };
        // The runs of the messages that a change of harness brought into this session. They
        // ended on the other harness, so a message has the one that it had there: none of
        // them passes to the messages that follow it.
        let mut brought: BTreeMap<String, String> = BTreeMap::new();
        let (mut current, fresh_users, mut active_run, limit_stop, promotion_owners) = self
            .store
            .snapshot(session_ref, |tx| {
                let current = match &moving {
                    // The planned cut or copy has not been written yet.
                    Some((moving, _)) => moving.newest_kept_run(),
                    None => tx.newest_entry_run(&session.lineage)?.flatten(),
                };
                // A run without a record ended before the chat came here, so nothing new belongs
                // to it. Only a history that is still being brought back can go on with one.
                let current = match current {
                    Some(run) if !history && !tx.has_run_record(&run)? => None,
                    current => current,
                };
                let active_run = if session.head {
                    tx.live_runs::<super::RunRecord>()?
                        .into_iter()
                        .rev()
                        .find(|run| run.state == "active")
                        .map(|run| run.run_id)
                } else {
                    None
                };
                let mut fresh = std::collections::BTreeSet::new();
                for (message, entry) in batch.messages.iter().zip(&decoded) {
                    let user = entry.role == Some("user");
                    let parent = if user {
                        Some(message.mid.as_str())
                    } else {
                        entry.parent_mid
                    };
                    let from_before = tx.brought_run(&message.mid)?;
                    let parent =
                        parent.filter(|mid| from_before.is_none() || *mid != message.mid.as_str());
                    if let Some(mid) = parent {
                        if let Some((owner, delivery)) = tx.mid_owner(mid)? {
                            messages.insert(mid.into(), owner);
                            if let Some(delivery) = delivery {
                                deliveries.insert(mid.into(), delivery);
                            }
                        }
                    }
                    // A send delivered here can have been stored under the id that a brought
                    // message has, where ids follow from the content. Its receipt says so.
                    if let Some(run) = from_before.filter(|_| !messages.contains_key(&message.mid))
                    {
                        brought.insert(message.mid.clone(), run);
                    }
                    let unnumbered = match tx.message_assignment(&message.mid)? {
                        None => true,
                        // A number the rewrite forgets before the message is stored.
                        Some(assigned) => moving.as_ref().is_some_and(|(moving, _)| {
                            moving.forgets(&message.mid, assigned.ordinal)
                        }),
                    };
                    if user && unnumbered {
                        fresh.insert(message.mid.clone());
                    }
                }
                let limit_stop = if batch
                    .messages
                    .iter()
                    .any(|message| limit_marker(&message.message))
                {
                    if opencode {
                        super::cut_steps::refused_continuation_run(tx, &session.lineage)?
                    } else {
                        match tx
                            .step_refusal()?
                            .filter(super::StepRefusal::stops_at_run_limit)
                        {
                            Some(stop) => Some(stop.run_id),
                            None => {
                                super::cut_steps::refused_continuation_run(tx, &session.lineage)?
                            }
                        }
                    }
                } else {
                    None
                };
                let mut promotion_owners = BTreeMap::new();
                if let Some(promotion) = promotion {
                    if let Some(run) = tx
                        .run_state::<super::RunRecord>(&promotion.run_id)?
                        .filter(|run| !run.terminal() && run.lineage == session.lineage)
                    {
                        if tx.pi_resume_of(&run)?.as_ref() == Some(&promotion.resume) {
                            for message in &batch.messages {
                                if promotion.mids.contains(&message.mid) {
                                    let owner = tx
                                        .entry_index_by_mid(&session.lineage, &message.mid)?
                                        .and_then(|entry| entry.run_id)
                                        .unwrap_or_else(|| run.run_id.clone());
                                    promotion_owners.insert(message.mid.as_str(), owner);
                                }
                            }
                        }
                    }
                }
                Ok((current, fresh, active_run, limit_stop, promotion_owners))
            })
            .map_err(unreadable!())?;
        // Turns the person types in their own app on a head are runs too (llm-runner,
        // `adopt`): a user message no send wrote (its id isn't runner-reserved) starts a
        // run with no `send_id`, or joins the head's active run, as OpenCode folds a
        // message typed mid-turn into its running loop.
        let mut person_runs: Vec<(String, String)> = Vec::new();
        let mut owners = Vec::with_capacity(batch.messages.len());
        // Several typed turns can arrive in one batch, for example after the plugin was
        // cut off for a while. OpenCode's loop ends when an answer finishes without a
        // newer user message waiting (`read::outcome`), so a turn typed after that answer
        // completed is a new loop, and so a new run, not part of the active one. A turn
        // typed before it completed was folded into the running loop and joins it.
        let mut latest_user: Option<String> = None;
        let so_far = match observe {
            Some(Observe::Part(part)) => Some(part.so_far),
            _ => None,
        };
        let mut loop_ended_at = so_far.and_then(ReadSoFar::turn_ended_at);
        // Whether the newest user turn came after the loop before it ended.
        let mut new_loop = false;
        // Turns that would start or join a person's run while a delivery handed to the host
        // isn't yet bound to the entry it was stored as. Any of them may be that delivery,
        // so they are stored with no run and settled once the host says which entry the
        // delivery is, or the delivery settles unsent (`settle_deferred_turns`).
        let mut deferred: Vec<Value> = Vec::new();
        for (m, entry) in batch.messages.iter().zip(&decoded) {
            if entry.role == Some("user") && entry.turn {
                // A turn whose body names no time can't be placed after the loop's end.
                let created = (entry.created > 0).then_some(entry.created);
                new_loop = session.head
                    && loop_ended_at.is_some_and(|ended| created.is_some_and(|at| at >= ended));
                if new_loop {
                    active_run = None;
                }
                loop_ended_at = None;
                latest_user = Some(m.mid.clone());
            } else if session.head && entry.role == Some("assistant") {
                let mut rows =
                    super::read::parse_rows(vec![serde_json::value::RawValue::from_string(
                        m.message.to_string(),
                    )
                    .map_err(unreadable!())?]);
                // No host's reply names the user turn it answers: a reply after this
                // batch's newest turn answers it. One before any turn of the batch answers
                // a turn that is stored already, which nothing newer has followed.
                let answers = latest_user.as_deref().unwrap_or("a stored turn");
                for row in &mut rows {
                    row.parent = Some(answers.to_owned());
                }
                let rows: Vec<&super::read::Row> = rows.iter().collect();
                if super::read::outcome(&rows, false, Some(answers)).is_some() {
                    loop_ended_at = entry.finished_at;
                }
            }
            // A user row nobody took a turn with (a host's own switch note) belongs to the
            // run it happened in, as other rows do.
            let owner = if let Some(owner) = promotion_owners.get(m.mid.as_str()) {
                // Pi's control entry is omitted from the transcript. Intake names
                // the entries of the turn that the matched trigger started.
                current = Some(owner.clone());
                current.clone()
            } else if let Some(owner) = brought.get(&m.mid) {
                Some(owner.clone())
            } else if entry.role == Some("user") && entry.turn {
                let earlier_run = restored(&m.mid).map(|removed| removed.run_id.clone());
                let mut owner = match &earlier_run {
                    Some(run) => run.clone(),
                    None => messages.get(&m.mid).cloned(),
                };
                if earlier_run.is_none() && fresh_users.contains(&m.mid) {
                    if let (Some(order), Some(original)) = (native_order, owner.as_deref()) {
                        if let Some(successor) = self
                            .opencode_steer_owner(
                                (session_ref, &session.lineage),
                                order,
                                m,
                                original,
                                (&batch.messages, &owners),
                                &person_runs,
                            )
                            .map_err(unreadable!())?
                        {
                            owner = Some(successor);
                        }
                    }
                }
                if earlier_run.is_none()
                    && owner.is_none()
                    && session.head
                    && !history
                    && fresh_users.contains(&m.mid)
                    && session
                        .hosted_since
                        .is_none_or(|since| entry.created >= since)
                {
                    if awaiting {
                        deferred.push(json!({"mid": m.mid, "new_loop": new_loop}));
                    } else {
                        let run_id = active_run.clone().unwrap_or_else(|| {
                            let run_id = person_run_id(session_ref, &session.lineage, &m.mid);
                            person_runs.push((run_id.clone(), m.mid.clone()));
                            run_id
                        });
                        active_run = Some(run_id.clone());
                        messages.insert(m.mid.clone(), run_id.clone());
                        owner = Some(run_id);
                    }
                }
                if fresh_users.contains(&m.mid) {
                    current = owner.clone();
                }
                owner
            } else if let Some(removed) = restored(&m.mid) {
                removed.run_id.clone()
            } else if limit_stop.is_some() && limit_stop == current && limit_marker(&m.message) {
                // Preserve the host's stopped attempt without making it the run's
                // last model step: the request did not reach the model.
                None
            } else if let Some(parent) = entry.parent_mid {
                messages.get(parent).cloned().or_else(|| {
                    session
                        .excluded_message_ids
                        .contains(parent)
                        .then(|| current.clone())
                        .flatten()
                })
            } else {
                current.clone()
            };
            owners.push(owner);
        }
        let policy = self
            .store
            .snapshot(session_ref, |tx| {
                let mut policy = std::collections::BTreeMap::new();
                for owner in owners.iter().flatten() {
                    if !policy.contains_key(owner) {
                        if let Some(run) = tx.run_state::<super::RunRecord>(owner)? {
                            policy.insert(owner.clone(), (run.tag_rendered,
                                run.structured_request.as_ref().is_some_and(|r| r.mode == cortexkit_role_llm_runner::structured_output::Mode::FinalText)));
                        }
                    }
                }
                Ok(policy)
            })
            .map_err(unreadable!())?;
        let inputs: Vec<_> = raw
            .iter()
            .zip(&tags)
            .zip(&batch.messages)
            .zip(&owners)
            .zip(&decoded)
            .map(
                |((((raw, tags), message), owner), entry)| store::window::WindowInput {
                    entry: store::transcript::NewEntry {
                        raw,
                        written_at: restored(&message.mid)
                            .map_or_else(|| entry.written_at(now), |removed| removed.written_at),
                        run_id: owner.as_deref(),
                        // A message a rewrite removed and stores again is the same message:
                        // it keeps how its removed entry says it was delivered, which only
                        // its first storing could tell (a legacy send's mode, say), unless
                        // a delivery now names it.
                        delivered_as: deliveries.get(&message.mid).map(String::as_str).or_else(
                            || {
                                restored(&message.mid)
                                    .and_then(|removed| removed.delivered_as.as_deref())
                            },
                        ),
                        // A session answering its structured output as final text stores
                        // every reply as never cleaned, whatever the plugin reported: that
                        // text is the output, and a tag-like string inside it is the value.
                        tag_rendered: !owner
                            .as_ref()
                            .and_then(|id| policy.get(id))
                            .is_some_and(|(_, raw)| *raw)
                            && if entry.codec.profile()
                                == crate::compaction::GEMINI_SERIALIZER_PROFILE
                            {
                                // The agent's journal does not say whether the request
                                // showed numbers. Freeze the fallback at first intake;
                                // a plan change must not reclassify a stored answer.
                                entry.role == Some("assistant")
                                    && restored(&message.mid)
                                        .map(|prior| prior.tag_rendered)
                                        .or(message.tag_rendered)
                                        .unwrap_or_else(|| session.replies().is_cleaned())
                            } else {
                                message.tag_rendered.unwrap_or_else(|| {
                                    owner
                                        .as_ref()
                                        .and_then(|owner| policy.get(owner))
                                        .map(|(tags, _)| *tags)
                                        .unwrap_or(session.render_tags)
                                })
                            },
                    },
                    tags,
                },
            )
            .collect();
        let mut closed_result = false;
        let mut reply_stored = false;
        // OpenCode 2 messages stored now get their control events in production order
        // with the live text the session's replies streamed, so a reader sees a reply's
        // words before the message finishes (`subscribe::record_stored_opencode2`). So do
        // Claude Code's, whose answers stream through the module's gateway
        // (`subscribe::record_anthropic`), and Antigravity's steps
        // (`subscribe::record_stored_step`).
        let claude_code = session.harness == crate::runner::host::CLAUDE_CODE;
        let block_order_at = self
            .block_order_on(&session.harness)
            .then(|| self.next_display_order(session_ref));
        let antigravity = session.harness == crate::runner::host::ANTIGRAVITY;
        let stored_order = (session.harness == crate::runner::host::OPENCODE2
            || claude_code
            || antigravity)
            .then(|| {
                self.live_events
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .entry(session_ref.to_owned())
                    .or_default()
                    .next_order()
            });
        let start_generation = session
            .change
            .pending
            .as_ref()
            .map(|pending| pending.generation);
        let mut started_person = None;
        let person_effort_fact = if person_runs.is_empty() {
            None
        } else {
            self.person_effort_fact(&session)
        };
        #[cfg(any(test, feature = "test-seams"))]
        drop(part);
        let harness = session.harness.clone();
        let rows = if self.intake_running(session_ref) {
            super::subscribe::WindowRows::History {
                more: matches!(observe, Some(Observe::Part(part)) if !matches!(part.then, Then::End | Then::HistoryEnd)),
            }
        } else {
            super::subscribe::WindowRows::Live
        };
        let (assigned, commit_seq, cut_ready) = self
            .write_sealed_window(session_ref, &harness, block_order_at, rows, |tx| {
                if let Some((moving, earlier)) = &moving {
                    moving.write(tx, now)?;
                    super::lineage::rewrite_step(session_ref, super::lineage::RewriteStep::Moved)?;
                    // A step counted under the id its message had before is the same
                    // step stored again: it isn't counted twice.
                    for (mid, earlier) in *earlier {
                        if let Some(removed) = moving.removed(earlier).filter(|_| mid != earlier) {
                            tx.count_step_as(earlier, mid, removed.run_id.as_deref())?;
                        }
                    }
                    super::lineage::rewrite_step(
                        session_ref,
                        super::lineage::RewriteStep::Rekeyed,
                    )?;
                }
                if let Some(base) = &batch.base {
                    if !tx
                        .message_assignment(&base.mid)?
                        .is_some_and(|a| a.ordinal == base.ordinal)
                    {
                        return Err(rusqlite::Error::InvalidParameterName(
                            "cursor_mismatch".into(),
                        ));
                    }
                }
                for (run_id, mid) in &person_runs {
                    if tx.run_state::<super::RunRecord>(run_id)?.is_none() {
                        started_person = Some(run_id.clone());
                        super::rich_ui::record_start(tx, &mut session, now)?;
                        let run = person_run(
                            &session,
                            run_id,
                            mid,
                            now,
                            person_effort_fact,
                            self.run_catalog_period(&session),
                        );
                        tx.put_run(run_id, &run)?;
                        tx.event(run.started_event());
                    }
                }
                let mut seen = std::collections::BTreeSet::new();
                let fresh: Vec<_> = batch
                    .messages
                    .iter()
                    .map(|message| {
                        tx.message_assignment(&message.mid)
                            .map(|a| a.is_none() && seen.insert(message.mid.clone()))
                    })
                    .collect::<rusqlite::Result<_>>()?;
                let assigned = tx.ingest_decoded_window(&session, &inputs, &decoded, None)?;
                let assigned_mids: BTreeSet<&str> =
                    assigned.iter().map(|entry| entry.mid.as_str()).collect();
                if moving.is_some() {
                    super::lineage::rewrite_step(session_ref, super::lineage::RewriteStep::Stored)?;
                }
                for (at, message) in batch.messages.iter().enumerate() {
                    if decoded[at].run_facts.errored && assigned_mids.contains(message.mid.as_str())
                        && super::answer_check::applicable(&session).is_some() {
                        if let Some(owner) = &owners[at] {
                            super::answer_check::note_stored_failure(tx, owner, &message.mid, &message.message)?;
                        }
                    }
                    if decoded[at].run_facts.errored
                        && session.harness == crate::runner::host::CLAUDE_CODE
                        && assigned_mids.contains(message.mid.as_str())
                    {
                        if let Some(owner) = &owners[at] {
                            if let Some(mut run) = tx.run_state::<super::RunRecord>(owner)? {
                                // While a Claude Code run is spend-paused, do not set its
                                // run error from journal error rows. The pause supplies the
                                // reason; this includes the gateway's own spend-limit 403.
                                if run.error.is_none() && !run.is_spend_paused() {
                                    let text = message.message["content"]
                                        .as_str()
                                        .map(str::to_owned)
                                        .unwrap_or_else(|| {
                                            message.message["content"]
                                                .as_array()
                                                .into_iter()
                                                .flatten()
                                                .filter_map(|block| block["text"].as_str())
                                                .collect::<Vec<_>>()
                                                .join("\n")
                                        });
                                    run.error = Some(
                                        serde_json::to_value(
                                            cortexkit_role_llm_runner::run::RunError::new(
                                                "provider",
                                                text,
                                                "api_error",
                                            ),
                                        )
                                        .map_err(|_| rusqlite::Error::InvalidQuery)?,
                                    );
                                    tx.put_run_state(owner, &run)?;
                                }
                            }
                        }
                    }
                }
                // Until the host is captured (a head, or any session since its relaunch),
                // its plugin sends messages only after a step has captured OpenCode's array,
                // so its first non-empty batch reports the history the host held. From then
                // on the module may also read its own pending messages from the host
                // (`host_captured`).
                if observe.is_some() && !inputs.is_empty() {
                    let (_, mut state) = tx.transport()?;
                    let uncaptured = state["host_captured"] == false
                        || (session.head && state["host_captured"] != true);
                    if uncaptured {
                        state["host_captured"] = json!(true);
                        tx.put_transport(&state)?;
                    }
                }
                let mut fresh = fresh;
                for (at, message) in batch.messages.iter().enumerate() {
                    if !assigned_mids.contains(message.mid.as_str()) {
                        fresh[at] = false;
                    }
                }
                // Only a turn this write stored waits for its owner; one left unstored is
                // weighed again when the host sends it next.
                let stored: Vec<_> = deferred
                    .iter()
                    .filter(|turn| {
                        turn["mid"]
                            .as_str()
                            .is_some_and(|mid| assigned_mids.contains(mid))
                    })
                    .collect();
                if !stored.is_empty() {
                    let (_, mut state) = tx.transport()?;
                    let mut waiting = state[DEFERRED_TURNS]
                        .as_array()
                        .cloned()
                        .unwrap_or_default();
                    for turn in stored {
                        if !waiting.iter().any(|known| known["mid"] == turn["mid"]) {
                            waiting.push(turn.clone());
                        }
                    }
                    state[DEFERRED_TURNS] = json!(waiting);
                    tx.put_transport(&state)?;
                }
                let call_keys = super::call_identity::CallKeys::of(&session);
                let names = super::model_names::ModelNames::for_session(&session);
                for ((message, fresh), owner) in batch.messages.iter().zip(&fresh).zip(&owners) {
                    if *fresh {
                        // No reader waits for the calls of a run that ended elsewhere.
                        let owner = owner
                            .as_ref()
                            .filter(|_| !brought.contains_key(&message.mid));
                        super::call_records::results_stored(tx, codec, &message.message, now)?;
                        super::call_records::bind_chained_result(
                            tx,
                            codec,
                            &call_keys,
                            &session.lineage,
                            &message.mid,
                            &message.message,
                        )?;
                        super::output_refs::record(tx, &session, &message.mid, &message.message)?;
                        if session.harness == crate::runner::host::OPENCODE2 {
                            super::subscribe::record_stored_opencode2(
                                tx,
                                &message.message,
                                owner.map(String::as_str),
                                stored_order,
                                batch.historical,
                            )?;
                        } else if claude_code {
                            // A Claude Code body names no id: its lifecycle is recorded
                            // under the id it is stored as, with the facts its rows gave.
                            // Pi's extension reports its own lifecycle as canonical frames.
                            let entry = super::subscribe::AnthropicEntry {
                                mid: &message.mid,
                                owner: owner.map(String::as_str),
                                order: stored_order,
                                facts: facts_of
                                    .get(message.mid.as_str())
                                    .and_then(|facts| facts.first().copied()),
                            };
                            super::subscribe::record_anthropic(tx, &message.message, &entry)?;
                        } else if antigravity {
                            super::subscribe::record_stored_step(
                                tx,
                                &message.message,
                                owner.map(String::as_str),
                                stored_order.expect("an Antigravity batch has an order"),
                            )?;
                        } else if session.harness == crate::runner::host::PI {
                            super::subscribe::call_times::pi_result(
                                tx,
                                &message.mid,
                                &message.message,
                            )?;
                        }
                    }
                }
                // A user message whose start waited for it to be stored can start now.
                super::subscribe::release_held_starts(tx)?;
                if matches!(
                    session.harness.as_str(),
                    crate::runner::host::PI | crate::runner::host::CLAUDE_CODE
                ) {
                    super::subscribe::call_times::observed(tx)?;
                }
                if batch
                    .steps
                    .iter()
                    .any(|step| step.included_through_mid.is_some())
                {
                    tx.capture_output_ref_request(&session)?;
                }
                // A finished reply stored now is the session's newest: from here on its
                // stored history says whether a tool result is still to be sent. Not so
                // where an answer is stored before its calls' results, which come in a later
                // message (`EntryCodec::answer_stored_before_its_results`): there the calls
                // handed to their tools still count as awaiting their results
                // (`dispatched_calls`) until a message holding results, or an answer that
                // made no call, is stored.
                let results_later = codec.answer_stored_before_its_results();
                reply_stored = fresh.iter().zip(&decoded).zip(&batch.messages).any(
                    |((fresh, entry), message)| {
                        *fresh
                            && if results_later {
                                results_of_handed_out_calls_sent(
                                    &message.message,
                                    entry.run_facts.step,
                                )
                            } else {
                                entry.run_facts.step
                            }
                    },
                );
                for ((((message, assigned), owner), fresh), decoded) in batch
                    .messages
                    .iter()
                    .zip(&assigned)
                    .zip(&owners)
                    .zip(&fresh)
                    .zip(&decoded)
                {
                    tx.clear_live_message(&message.mid)?;
                    if !fresh {
                        continue;
                    }
                    if let Some(step) = facts_of
                        .get(message.mid.as_str())
                        .and_then(|facts| facts.first())
                        .and_then(|facts| facts.submit_step.as_ref())
                    {
                        super::structured::finish_split_step(tx, step, &session.lineage, now)?;
                    }
                    let Some(owner) = owner else { continue };
                    let Some(run) = tx.run_state::<super::RunRecord>(owner)? else {
                        continue;
                    };
                    // No call of a finished history is still to be answered here.
                    if run.calls_lineage_changed || history {
                        continue;
                    }
                    for call in super::tool_calls::calls(
                        tx,
                        codec,
                        &message.message,
                        assigned.ordinal,
                        &session.registrations,
                        &names,
                    )? {
                        closed_result |= tx.upsert_call(owner, &message.mid, &call)?;
                    }
                    if !batch.historical {
                        super::cut_steps::record(
                            tx,
                            &session.lineage,
                            owner,
                            &message.mid,
                            decoded,
                        )?;
                    }
                    if session.harness == crate::runner::host::OPENCODE2 {
                        super::structured::finish_step(tx, codec, &message.message, owner, now)?;
                    }
                }
                self.window_step_evidence(tx, &batch.steps)?;
                let (_, mut state) = tx.transport()?;
                state["ingest_error"] = Value::Null;
                if state["refusal"]["reason"] == "window_ingest_failed" {
                    state["refusal"] = Value::Null;
                }
                if let Some(step) = batch
                    .steps
                    .iter()
                    .rev()
                    .find(|s| s.included_through_mid.is_some())
                {
                    // Conversation transforms report their actual renders here;
                    // title passthrough does not tag the conversation or emit a Step.
                    let render_seq = tx.record_renders(
                        batch
                            .steps
                            .iter()
                            .filter(|step| step.included_through_mid.is_some())
                            .count() as u64,
                    )?;
                    state["render_seq"] = json!(render_seq);
                    state["last_step"] = json!(step);
                }
                if let Some(refusal) = &batch.refusal {
                    tx.refuse_window(&refusal.reason, now)?;
                    state["refusal"] = json!(refusal);
                }
                let seq = tx.put_transport(&state)?;
                if matches!(observe, Some(Observe::Part(PartOfRead { then: Then::HistoryEnd, .. }))) {
                    tx.close_history_intake(&session.lineage)?;
                }
                if moving.is_some() {
                    super::lineage::rewrite_step(
                        session_ref,
                        super::lineage::RewriteStep::Finished,
                    )?;
                }
                let mut ordered_parts = Vec::new();
                // Moved or imported rows are stored history, not live activity: they get
                // no seal, no row and no announcement.
                if block_order_at.is_some() && !batch.historical {
                    for (((message, entry), fresh), run) in
                        batch.messages.iter().zip(&decoded).zip(&fresh).zip(&owners)
                    {
                        if entry.role != Some("assistant") {
                            continue;
                        }
                        // Intake has already reconciled any existing row against the
                        // new seal. A known old message without a row stays unordered.
                        let pi_cut = matches!(observe, Some(Observe::Publish(facts))
                            if facts.cut_mids.contains(&message.mid));
                        let replaced = moving
                            .as_ref()
                            .is_some_and(|(plan, _)| plan.removed(&message.mid).is_some())
                            || replayed.contains_key(&message.mid)
                            || pi_cut;
                        tracing::trace!(target: "thalamus-harness.display", session_ref, mid = %message.mid,
                            fresh, replaced, "classifying the stored reply for block order");
                        if !*fresh || replaced || tx.has_block_orders(&message.mid)? {
                            continue;
                        }
                        let served = store::harness_content::served_message(
                            codec.profile(),
                            session.replies().newest(),
                            entry.value,
                        )
                        .map_err(|error| {
                            store::entries::refusal(store::entries::EntryError::ContentUnreadable(
                                error,
                            ))
                        })?;
                        ordered_parts.push((
                            message.mid.clone(),
                            run.clone(),
                            super::block_order::WindowBlocks::from_entry(entry, &served),
                        ));
                    }
                }
                Ok((
                    (
                        assigned
                            .into_iter()
                            .map(|a| Assigned {
                                mid: a.mid,
                                ordinal: a.ordinal,
                            })
                            .collect::<Vec<_>>(),
                        seq,
                        state["cut_ready"].as_bool(),
                    ),
                    ordered_parts,
                ))
            })
            .map_err(|error| {
                let detail = error.to_string();
                if detail.contains(super::lineage::PREFIX_MOVED) {
                    // Retirement can run under the send gate without this session lock
                    // (sweep and send's expiry path), invalidating the plan. This write
                    // rolled back; SESSION_BUSY asks the host to read and submit again.
                    return crate::bridge::shim_v4::SESSION_BUSY;
                }
                if detail.contains(super::lineage::PREFIX_FOLD_STALE) {
                    // As with an unfit cut: the wrapper plans again instead of handing
                    // the signal to the host.
                    return super::lineage::PREFIX_FOLD_STALE;
                }
                if detail.contains(super::lineage::PREFIX_UNFIT) {
                    // Defensive against a future retained-window writer outside the
                    // session lock. Leave it unrecorded: batch_locked_inner retries once
                    // with a copy instead of handing the signal to the host.
                    return super::lineage::PREFIX_UNFIT;
                }
                // A test stopped the module mid-write: nothing after that point runs.
                if super::lineage::rewrite_interrupted(&detail) {
                    return "rewrite_interrupted";
                }
                self.observation_errors
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(session_ref.into(), detail.clone());
                let _ = self.store.write(session_ref, |tx| {
                    let (_, mut state) = tx.transport()?;
                    state["ingest_error"] = json!(detail);
                    state["refusal"] = json!({"reason":"window_ingest_failed"});
                    tx.put_transport(&state)
                });
                self.store.window_changed(session_ref);
                "window_ingest_failed"
            })?;
        if let Some((moving, _)) = &moving {
            moving.remember_folds(&self.store, session_ref);
        }
        if let Some(Observe::Publish(PiHostFacts {
            publish, replay, ..
        })) = observe
        {
            if let Some((moving, _)) = moving {
                *replay.lock().unwrap() = super::host_journal::PiReplay {
                    lineage: session.lineage.clone(),
                    removed: moving.into_removed(),
                };
            }
            publish();
        }
        self.forget_committed_submissions(session_ref);
        if let Some(run_id) = started_person {
            // A crash after recording the start can leave this metadata-only change
            // pending for one more run; no model-request bytes depend on the write.
            self.apply_no_surface_at_start(session_ref, start_generation, Some(run_id))
                .await
                .map_err(unreadable!())?;
        }
        for message in &batch.messages {
            self.finish_display(session_ref, &message.mid, &message.message);
        }
        // The calls handed out before the rows were read belong to the steps the stored
        // reply ended. One handed out since belongs to a step the rows don't show yet,
        // and stays.
        if reply_stored {
            self.dispatched_calls.forget_before(session_ref, read_at);
        }
        if closed_result {
            #[cfg(feature = "runner-crash-hooks")]
            super::crash_hook::reached(cortexkit_role_llm_runner::points::TOOL_RESULT_RECORDED);
        }
        if let Some(so_far) = so_far {
            so_far.set_turn_ended_at(loop_ended_at);
        }
        let observes = match observe {
            None => false,
            Some(Observe::Publish(facts)) => facts.observes,
            Some(Observe::Default) => true,
            Some(Observe::Part(PartOfRead { then, .. })) => match then {
                Then::End | Then::HistoryEnd => true,
                Then::MoreOfTheTurn => false,
                Then::Prompt => {
                    loop_ended_at.is_some()
                        && !self
                            .store
                            .snapshot(session_ref, |tx| tx.live_runs::<super::RunRecord>())
                            .map_err(unreadable!())?
                            .is_empty()
                }
            },
        };
        if observes {
            #[cfg(any(test, feature = "test-seams"))]
            let _part = super::tests_intake_cost::part("batch: observe the runs");
            Box::pin(self.observe_locked(session_ref, guard)).await;
        }
        self.settle_output_refs(&session, session_ref);
        self.store.window_changed(session_ref);
        Ok(BatchAck {
            staged: assigned.len() != batch.messages.len(),
            reopen: false,
            assigned,
            seq: Some(commit_seq),
            cut_ready,
        })
    }

    /// Give each user turn the ingest stored without an owner ([`DEFERRED_TURNS`]) its
    /// run, once whose turn it is can be known. A turn the host stored as a runner
    /// delivery goes to that send's run, as soon as the delivery's receipt names its
    /// entry. Any other turn waits while a delivery handed to the host isn't yet bound to
    /// the entry it was stored as, since it may be that delivery's; once none is (each
    /// landed, or settled unsent), it is a person's turn, decided as the ingest decides
    /// one: it joins the head's active run, or starts a run of its own. The replies the
    /// turn's host stored with no owner move with it (`Tx::attribute_turn`).
    ///
    /// A turn whose entry is gone from the current history line (it moved on) is dropped.
    pub(super) async fn settle_deferred_turns(
        &self,
        session_ref: &str,
        session: &super::SessionRecord,
    ) -> Result<(), super::Error> {
        let deferred = self.store.snapshot(session_ref, |tx| {
            Ok(tx.transport()?.1[DEFERRED_TURNS]
                .as_array()
                .cloned()
                .unwrap_or_default())
        })?;
        if deferred.is_empty() {
            return Ok(());
        }
        let codec = store::entry_codec::for_session(session)?;
        let now = self.now();
        let start_generation = session
            .change
            .pending
            .as_ref()
            .map(|pending| pending.generation);
        let mut started_person = None;
        let settled = self.store.write(session_ref, |tx| {
            let mut session = session.clone();
            // Read again under the write, so a turn recorded since the read above is kept.
            let deferred = tx.transport()?.1[DEFERRED_TURNS]
                .as_array()
                .cloned()
                .unwrap_or_default();
            // One transaction holds the receipts still and reads them all: a delivery that
            // isn't awaiting its binding here has its entry named below, if it has one.
            let awaiting = tx.delivery_awaiting_binding()?;
            let mut active = tx
                .live_runs::<super::RunRecord>()?
                .into_iter()
                .rev()
                .find(|run| run.state == "active")
                .map(|run| run.run_id);
            let mut waiting = Vec::new();
            let mut settled = false;
            for turn in &deferred {
                let Some(mid) = turn["mid"].as_str() else {
                    continue;
                };
                let Some(entry) = tx.entry_index_by_mid(&session.lineage, mid)? else {
                    continue;
                };
                let owner = match tx.delivered_run(mid)?.or(entry.run_id) {
                    Some(owner) => owner,
                    None if awaiting => {
                        waiting.push(turn.clone());
                        continue;
                    }
                    None => {
                        // A turn typed after the loop before it ended starts a new run.
                        let joined = active.clone().filter(|_| turn["new_loop"] != true);
                        let started = joined.is_none();
                        let run_id = joined
                            .unwrap_or_else(|| person_run_id(session_ref, &session.lineage, mid));
                        if started && tx.run_state::<super::RunRecord>(&run_id)?.is_none() {
                            started_person = Some(run_id.clone());
                            let person_effort_fact = self.person_effort_fact(&session);
                            super::rich_ui::record_start(tx, &mut session, now)?;
                            let run = person_run(
                                &session,
                                &run_id,
                                mid,
                                now,
                                person_effort_fact,
                                self.run_catalog_period(&session),
                            );
                            tx.put_run(&run_id, &run)?;
                            tx.event(run.started_event());
                        }
                        active = Some(run_id.clone());
                        run_id
                    }
                };
                let moved = tx.attribute_turn(&session.lineage, mid, &owner, codec)?;
                // The calls of replies stored with no owner were recorded for no run.
                if tx
                    .run_state::<super::RunRecord>(&owner)?
                    .is_some_and(|run| !run.calls_lineage_changed)
                {
                    let names = super::model_names::ModelNames::for_session(&session);
                    for entry in &moved {
                        let message: Value = serde_json::from_str(&entry.raw)
                            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                        for call in super::tool_calls::calls(
                            tx,
                            codec,
                            &message,
                            entry.ordinal,
                            &session.registrations,
                            &names,
                        )? {
                            tx.upsert_call(&owner, &entry.mid, &call)?;
                        }
                    }
                }
                settled = true;
            }
            let (_, mut state) = tx.transport()?;
            if waiting.is_empty() {
                if let Some(state) = state.as_object_mut() {
                    state.remove(DEFERRED_TURNS);
                }
            } else {
                state[DEFERRED_TURNS] = json!(waiting);
            }
            tx.put_transport(&state)?;
            Ok(settled)
        })?;
        if let Some(run_id) = started_person {
            // As with immediate intake, an interrupted metadata write can wait for
            // the next run without changing what the model receives.
            self.apply_no_surface_at_start(session_ref, start_generation, Some(run_id))
                .await
                .map_err(|error| error.message)?;
        }
        if settled {
            self.store.window_changed(session_ref);
        }
        Ok(())
    }
}

/// Where a session's transport state keeps the user turns the ingest stored without an
/// owner, in the order it stored them, each `{mid, new_loop}`: `new_loop` says the turn
/// came after the loop before it ended, so it joins no run already active.
const DEFERRED_TURNS: &str = "deferred_turns";

/// The run a person's turn starting at `mid` gets on a head: named from the message, so
/// the same turn always names the same run.
fn person_run_id(session_ref: &str, lineage: &str, mid: &str) -> String {
    format!(
        "run_{}",
        super::send::short(&format!("{session_ref}:{lineage}:person:{mid}"))
    )
}

/// The record of `run_id`, a run the person started on the head by typing `mid`, as it
/// starts at `now`.
fn person_run(
    session: &super::SessionRecord,
    run_id: &str,
    mid: &str,
    now: u64,
    effort_change_cache: Option<bool>,
    catalog: Option<super::catalog_trust::Held>,
) -> super::RunRecord {
    super::RunRecord {
        held_calls: Vec::new(),
        restart: None,
        tag_rendered: session.render_tags,
        directives: Vec::new(),
        run_id: run_id.to_owned(),
        lineage: session.lineage.clone(),
        send_id: String::new(),
        scope: session.launch.scope.clone(),
        agent_id: None,
        budget_hold: None,
        spend_checks: None,
        refuses_limit: false,
        state: "active".into(),
        reason: None,
        error: None,
        end_detail: None,
        causes: None,
        context_ceiling: None,
        calls: vec![],
        call_cursors: std::collections::BTreeMap::new(),
        calls_lineage_changed: false,
        start_message: Some(mid.to_owned()),
        first_reply: None,
        steers: vec![],
        cancel_requested: false,
        stopped_by_person: false,
        started_at: Some(now),
        ended_at: None,
        structured_output: None,
        structured_request: None,
        accepted_submits: Vec::new(),
        rich_ui: super::rich_ui::of_frozen(&session.frozen),
        rich_ui_steps: Vec::new(),
        reply_method: super::reply_method::for_start(session),
        reminded: None,
        answered: super::answer_check::Answered::starting(session),
        reply_method_steps: Vec::new(),
        turn_end_stamp: super::turn_end_stamp::Recorded::for_start(session),
        // A run the person started in the host carries no decision, and runs under
        // whatever model the host has in use.
        route_decision_id: None,
        requested_tier: Default::default(),
        applied_tier: Default::default(),
        temperature: None,
        persistent: false,
        routed_limits: None,
        model_change: None,
        model_boundaries: Vec::new(),
        model: None,
        effort_change_cache,
        // It starts now, under the session's latest accepted cache policy.
        cache: super::cache_policy::of_frozen(&session.frozen),
        hook_generation: session.hook_generation(),
        catalog,
    }
}

/// Whether storing `message`, a Messages API body (`{role, content}`) of a harness that
/// stores an answer before its calls' results
/// ([`store::entry_codec::EntryCodec::answer_stored_before_its_results`]), means every
/// tool call the module ran for the session since its newest stored reply has had its
/// result sent: it holds results, or it is an answer, a model step (`step`), that made no call.
/// An answer that made calls says nothing of the kind: its calls' results are sent in a
/// later message.
fn results_of_handed_out_calls_sent(message: &Value, step: bool) -> bool {
    let has = |kind: &str| {
        message["content"]
            .as_array()
            .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == kind))
    };
    match message["role"].as_str() {
        Some("user") => has("tool_result"),
        Some("assistant") => step && !has("tool_use"),
        _ => false,
    }
}

#[cfg(any(test, feature = "test-seams"))]
impl Runner {
    /// Each entry of `session_ref`'s current history line with the run it belongs to,
    /// oldest first.
    pub fn entry_runs(&self, session_ref: &str) -> Vec<(String, Option<String>)> {
        let lineage = self.session(session_ref).unwrap().unwrap().lineage;
        self.store
            .snapshot(session_ref, |tx| {
                Ok(tx
                    .full_entry_index(&lineage)?
                    .entries
                    .into_iter()
                    .map(|entry| (entry.mid, entry.run_id))
                    .collect())
            })
            .unwrap()
    }

    /// Run `run_id`'s send (empty for a run a person started) and state, if it exists.
    pub fn run_origin(&self, session_ref: &str, run_id: &str) -> Option<(String, String)> {
        self.store
            .snapshot(session_ref, |tx| tx.run_state::<super::RunRecord>(run_id))
            .unwrap()
            .map(|run| (run.send_id, run.state))
    }

    /// The run a person's turn starting at `mid` gets on the head `session_ref`.
    pub fn person_run_of(&self, session_ref: &str, mid: &str) -> String {
        let lineage = self.session(session_ref).unwrap().unwrap().lineage;
        person_run_id(session_ref, &lineage, mid)
    }

    /// The session events `session_ref` has stored, oldest first.
    pub fn event_log(&self, session_ref: &str) -> Vec<Value> {
        self.store
            .events_after(session_ref, None, 100_000)
            .unwrap()
            .into_iter()
            .map(|(_, event)| event)
            .collect()
    }
}

/// The facts reported with a batch by the message they are about, in the order the host gave
/// them. A host that rewrote a long history sends one batch of thousands of messages with
/// facts for each, and part of the batch is written while no other session can write, so no
/// message may search all the facts for its own.
fn facts_by_mid(steps: &[Step]) -> BTreeMap<&str, Vec<&StepFacts>> {
    let mut found: BTreeMap<&str, Vec<&StepFacts>> = BTreeMap::new();
    for facts in steps.iter().flat_map(|step| &step.step_facts) {
        found.entry(facts.mid.as_str()).or_default().push(facts);
    }
    found
}

/// Lay the facts a host reported about the model step that wrote a message (see
/// [`crate::bridge::shim_v4::StepFacts`]) over what the message's codec read from its body,
/// filling only what the body didn't say: a body that names its provider or model keeps
/// it, and one that reports any usage keeps all of its usage, so one step's counts never
/// come from two sources.
pub fn fill_step_facts(
    entry: &mut super::usage::EntryFacts,
    facts: &crate::bridge::shim_v4::StepFacts,
) {
    let bare = entry.provider.is_empty() && entry.model.is_empty();
    if entry.host_request_id.is_none() {
        entry.host_request_id.clone_from(&facts.host_request_id);
    }
    if entry.host_message_id.is_none() {
        entry.host_message_id.clone_from(&facts.host_message_id);
    }
    if entry.finish.is_none() {
        entry.finish.clone_from(&facts.finish_reason);
    }
    if bare
        && matches!(
            facts.row_kind,
            Some(
                crate::bridge::shim_v4::RowKind::Synthetic
                    | crate::bridge::shim_v4::RowKind::ApiError
            )
        )
    {
        entry.assistant = false;
        entry.step = false;
        entry.completed_step = false;
        entry.errored |= facts.row_kind == Some(crate::bridge::shim_v4::RowKind::ApiError);
    }
    if entry.provider.is_empty() {
        entry.provider.clone_from(&facts.provider);
    }
    if entry.model.is_empty() {
        entry.model.clone_from(&facts.model);
    }
    if entry.usage == cortexkit_role_llm_runner::run::StepUsage::unreported() {
        let usage = &mut entry.usage;
        usage.input_tokens = facts.input_tokens;
        usage.cached_input_tokens = facts.cached_input_tokens;
        usage.cache_write_tokens = facts.cache_write_tokens;
        usage.output_tokens = facts.output_tokens;
        usage.reasoning_tokens = facts.reasoning_tokens;
    }
    if bare {
        if let Some(timing) = &facts.step_timing {
            // An API-error row is not an answer, but an observed model request still
            // finished: count it once and publish its failed or stopped ending.
            entry.step_timing = Some(timing.clone());
            entry.step = true;
            entry.completed_step = timing.ending == crate::bridge::shim_v4::StepEnding::Completed;
            entry.errored = !entry.completed_step;
        }
        entry.reply_marker = facts.reply_marker;
        entry.cache_write_split = facts.cache_write_split;
        entry.gateway_usage.clone_from(&facts.stopped_gateway_usage);
    }
}

#[cfg(test)]
mod step_facts_tests {
    use super::*;
    use cortexkit_role_llm_runner::run::StepUsage;

    /// A message's facts are found without searching the batch's. More than one report about
    /// a message keeps the host's order, also across the batch's steps: the first one counts
    /// where a single one is asked for.
    #[test]
    fn a_batchs_facts_are_kept_by_message_in_the_hosts_order() {
        let facts = |mid: &str, model: &str| StepFacts {
            mid: mid.into(),
            model: model.into(),
            ..Default::default()
        };
        let step = |step_facts| Step {
            step_facts,
            ..Default::default()
        };
        let steps = [
            step(vec![facts("a", "first"), facts("b", "only")]),
            step(vec![facts("a", "second")]),
        ];
        let found = facts_by_mid(&steps);
        let models = |mid: &str| -> Vec<&str> {
            let facts = found.get(mid).into_iter().flatten();
            facts.map(|facts| facts.model.as_str()).collect()
        };
        assert_eq!(models("a"), ["first", "second"]);
        assert_eq!(models("b"), ["only"]);
        assert!(models("c").is_empty());
    }

    /// Facts a host reports for message `m`, each unlike what any body below says.
    fn reported() -> StepFacts {
        StepFacts {
            mid: "m".into(),
            provider: "reported".into(),
            model: "reported-model".into(),
            input_tokens: Some(1),
            cached_input_tokens: Some(2),
            cache_write_tokens: Some(3),
            output_tokens: Some(4),
            reasoning_tokens: Some(5),
            step_timing: Some(crate::bridge::shim_v4::StepTiming {
                started_at_ms: 10,
                finished_at_ms: 20,
                ending: crate::bridge::shim_v4::StepEnding::Failed,
            }),
            ..Default::default()
        }
    }

    fn summary(facts: &super::super::usage::EntryFacts) -> (String, String, StepUsage) {
        (facts.provider.clone(), facts.model.clone(), facts.usage)
    }

    /// OpenCode 2 messages and Pi entries name their step's model and usage, so facts
    /// reported beside them change nothing, not even a count the body leaves out (a Pi
    /// entry's reasoning): their run facts are what their codecs read.
    #[test]
    fn reported_facts_never_replace_what_a_body_says() {
        let opencode2 = json!({"id": "m", "type": "assistant", "agent": "build",
            "model": {"providerID": "anthropic", "id": "claude-opus-5-5"},
            "time": {"created": 10, "completed": 20}, "finish": "stop",
            "content": [{"type": "text", "text": "hi"}],
            "tokens": {"input": 5, "output": 7, "reasoning": 3, "cache": {"read": 100, "write": 20}}});
        let pi = json!({"type": "message", "id": "m", "timestamp": "2026-01-01T00:00:00Z",
            "message": {"role": "assistant", "content": [], "stopReason": "stop",
                "provider": "probe", "model": "probe-model",
                "usage": {"input": 11, "cacheRead": 0, "cacheWrite": 0, "output": 2}}});
        for (profile, body) in [
            (crate::compaction::OPENCODE2_SERIALIZER_PROFILE, &opencode2),
            (crate::compaction::PI_SERIALIZER_PROFILE, &pi),
        ] {
            let codec = store::entry_codec::for_profile(profile).unwrap();
            let read = store::entry_codec::decode_with_id(codec, body, "m");
            assert!(read.run_facts.step, "{profile}");
            assert!(!read.run_facts.model.is_empty(), "{profile}");
            assert!(read.run_facts.usage.output_tokens.is_some(), "{profile}");
            let mut filled = store::entry_codec::decode_with_id(codec, body, "m");
            fill_step_facts(&mut filled.run_facts, &reported());
            assert_eq!(
                summary(&filled.run_facts),
                summary(&read.run_facts),
                "{profile}"
            );
            assert_eq!(filled.run_facts.step_timing, None, "{profile}");
            let ended = filled.run_facts.finished_at();
            assert!(ended.is_some(), "{profile}");
            assert_eq!(ended, read.finished_at, "{profile}");
            assert_eq!(
                filled.run_facts.errored, read.run_facts.errored,
                "{profile}"
            );
            assert_eq!(
                filled.run_facts.completed_step, read.run_facts.completed_step,
                "{profile}"
            );
        }
    }

    /// A bare Messages API message names no model and no usage: the facts its host
    /// reported fill them, and a count the host didn't report stays unknown.
    #[test]
    fn reported_facts_fill_what_a_bare_message_cannot_say() {
        let codec =
            store::entry_codec::for_profile(crate::compaction::ANTHROPIC_SERIALIZER_PROFILE)
                .unwrap();
        let body = json!({"role": "assistant", "content": [{"type": "text", "text": "hi"}]});
        let mut entry = store::entry_codec::decode_with_id(codec, &body, "m");
        assert_eq!(
            summary(&entry.run_facts),
            (String::new(), String::new(), StepUsage::unreported())
        );
        let facts = StepFacts {
            reasoning_tokens: None,
            ..reported()
        };
        fill_step_facts(&mut entry.run_facts, &facts);
        assert_eq!(entry.run_facts.finished_at(), Some(20));
        assert_eq!(
            summary(&entry.run_facts),
            (
                "reported".into(),
                "reported-model".into(),
                StepUsage::unreported()
                    .with_input_tokens(1)
                    .with_cached_input_tokens(2)
                    .with_cache_write_tokens(3)
                    .with_output_tokens(4)
            )
        );
    }
}

/// A Pi entry as the runner stores and serves it: the entry with the active path's last
/// `context_edit` of it applied, the replacement content standing in for its own (or
/// removed, for a null replacement), and without the mark the module put in front of a
/// message Pi would take for a command (`pi_head::unmark_entry`). That body, not the
/// journal line, is what its parts, tags and digest describe, and what the model sees.
/// An unedited, unmarked entry is unchanged.
pub(super) fn pi_served(message: &mut crate::bridge::shim_v4::Message) -> Result<(), &'static str> {
    if store::entry_codec::pi_delivery::unmark_entry(&mut message.message) {
        message.digest = store::transcript::digest(&message.message);
    }
    pi_edited(message)
}

/// [`pi_served`]'s `context_edit`: the active path's last edit of the entry applied.
fn pi_edited(message: &mut crate::bridge::shim_v4::Message) -> Result<(), &'static str> {
    use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
    let Some(edit) = message.edit.take() else {
        return Ok(());
    };
    if message.live
        || message.point_read
        || edit["type"] != "context_edit"
        || edit["targetId"].as_str() != Some(message.mid.as_str())
    {
        return Err("invalid_message");
    }
    let applied = if edit["replacement"].is_null() {
        PiEdit::Removed
    } else {
        PiEdit::Replaced(&edit["replacement"])
    };
    let served = pi_served_body(&message.message, applied).map_err(|_| "invalid_message")?;
    message.digest = store::transcript::digest(&served);
    message.message = served;
    Ok(())
}

#[cfg(test)]
mod pi_served_tests {
    use super::*;
    use crate::bridge::shim_v4::Message;

    fn reported(entry: Value, edit: Option<Value>) -> Message {
        Message {
            mid: entry["id"].as_str().unwrap().to_owned(),
            live: false,
            point_read: false,
            tag_rendered: None,
            digest: store::transcript::digest(&entry),
            edit,
            tags: vec![],
            message: entry,
        }
    }

    fn user(id: &str, text: &str) -> Value {
        json!({"type": "message", "id": id, "parentId": null, "timestamp": "2026-10-31T10:00:00.000Z",
            "message": {"role": "user", "content": [{"type": "text", "text": text}]}})
    }

    /// The module stores what the model sees: the entry with its last edit applied, and
    /// the digest of that body, so a read back from the journal under the same edit
    /// matches it.
    #[test]
    fn a_pi_entry_is_stored_with_its_last_edit_applied() {
        let edit = json!({"type": "context_edit", "id": "e", "parentId": "u", "targetId": "u",
            "replacement": {"content": [{"type": "text", "text": "edited"}]}});
        let mut message = reported(user("u", "original"), Some(edit));
        pi_served(&mut message).unwrap();
        assert_eq!(message.message, user("u", "edited"));
        assert_eq!(
            message.digest,
            store::transcript::digest(&user("u", "edited"))
        );
        assert!(message.edit.is_none());

        let mut plain = reported(user("p", "plain"), None);
        pi_served(&mut plain).unwrap();
        assert_eq!(
            plain.message,
            user("p", "plain"),
            "an unedited entry is stored as reported"
        );

        // An edit naming another entry is refused, never applied to this one.
        let other = json!({"type": "context_edit", "id": "e", "parentId": "u", "targetId": "x",
            "replacement": null});
        assert_eq!(
            pi_served(&mut reported(user("u", "original"), Some(other))),
            Err("invalid_message")
        );
    }
}
