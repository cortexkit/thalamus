//! Durable session controls and the best-effort display lane share a subscription.
use super::call_identity::Dispatched;
use super::events::RECOVERY_WAIT;
use super::*;
use cortexkit_role_llm_runner::display::Limits;
use cortexkit_role_llm_runner::live::block_kinds;
use cortexkit_role_llm_runner::live::SubscribeLanes;
use cortexkit_role_llm_runner::subscribe::{kinds, SubscribeFrom};
use std::collections::HashMap;

pub(super) mod call_times;
mod in_flight;
#[cfg(test)]
mod lanes_tests;
mod ordered;
#[cfg(test)]
mod ordered_tests;
#[cfg(test)]
mod run_start_tests;
mod untold_calls;
mod withdrawn;
pub(super) use ordered::WindowRows;
use ordered::{Ordered, PartKey};

/// Emit the two measured controls from a real-host test, without run-specific IDs or arguments.
#[cfg(any(test, feature = "test-seams"))]
pub fn print_call_times_sample(host: &str, started: &Value, finished: &Value) {
    if std::env::var_os("THALAMUS_RECORD_CALL_TIMES").is_none() {
        return;
    }
    let key = if host == "pi" {
        "sample-session/sample-reply/sample-call"
    } else {
        "sample-reply/sample-call"
    };
    let mut started = started.clone();
    let mut finished = finished.clone();
    for event in [&mut started, &mut finished] {
        event["mid"] = json!("sample-reply");
        event["tool_call_id"] = json!("sample-call");
        event["call_key"] = json!(key);
    }
    started["arguments"] = json!("{}");
    println!(
        "CALL_TIMES_SAMPLE {host} {}",
        json!([
            {"kind": "control", "event": started},
            {"kind": "control", "event": finished}
        ])
    );
}

const SUBSCRIBE_BATCH: usize = 256;

/// The refusal of a well-formed resume cursor the runner no longer holds. A subscriber
/// drops it, attaches `live` and reads the session's head.
/// Whether `lanes` of a subscribe request asks for the live words, too. Without the member a
/// subscription has both lanes.
fn follows_words(lanes: Option<&Value>) -> Result<bool, Refusal> {
    let Some(lanes) = lanes else {
        return Ok(true);
    };
    SubscribeLanes::deserialize(lanes)
        .map(SubscribeLanes::display)
        .map_err(|_| Refusal::invalid("lanes"))
}

fn cursor_expired() -> Refusal {
    Refusal::new(
        errors::CURSOR_EXPIRED,
        "the subscription cursor is no longer held",
        None,
    )
}

/// The position just before `cursor`, so that a subscription after it reads `cursor`'s
/// event first. An event's position is its write's `wal_seq` and its index within that
/// write, so the one before a write's first event is past every index of the write
/// before it.
fn just_before(cursor: &Cursor) -> Cursor {
    Cursor {
        epoch: cursor.epoch.clone(),
        wal_seq: if cursor.sub_index == 0 {
            cursor.wal_seq.saturating_sub(1)
        } else {
            cursor.wal_seq
        },
        sub_index: if cursor.sub_index == 0 {
            i64::MAX as u64
        } else {
            cursor.sub_index - 1
        },
        session: cursor.session.clone(),
    }
}

/// Where the step a run is in the middle of began in the event log, as
/// `(wal_seq, sub_index)`: the first control of the reply being written now. `None`
/// between steps, and while the step has sent no control yet.
///
/// A reply is in flight from its first control until it is stored with every call it
/// started finished. On OpenCode 2 a reply reaches the store only once finished, so an
/// announced reply is in flight while unstored. Pi runs a reply's calls before the
/// runner stores the reply, and holds the reply's start back until then, so a Pi reply
/// is in flight while any of its calls runs, and its first control may be a call's
/// start. A Claude Code answer is stored, and its calls started, while they run, and is in
/// flight until the results of all of them are stored. A reply whose calls belong to a run
/// no longer active is left from an earlier run, not a step of this one.
pub(super) fn step_in_flight(tx: &store::Tx<'_>) -> rusqlite::Result<Option<(u64, u64)>> {
    Ok(flight(tx)?.map(|(start, _)| start))
}

type Flight = ((u64, u64), String);

fn answer_stored_before_its_results(tx: &store::Tx<'_>) -> rusqlite::Result<bool> {
    Ok(tx
        .session::<SessionGlance>()?
        .and_then(|session| store::entry_codec::for_harness(&session.harness).ok())
        .is_some_and(|codec| codec.answer_stored_before_its_results()))
}

fn flight(tx: &store::Tx<'_>) -> rusqlite::Result<Option<Flight>> {
    let active: Vec<String> = tx
        .live_runs::<RunRecord>()?
        .into_iter()
        .filter(|run| run.state == "active")
        .map(|run| run.run_id)
        .collect();
    if active.is_empty() {
        return Ok(None);
    }
    let (_, state) = tx.transport()?;
    let mut newest = None;
    // Where an answer is stored before its calls' results, which come in a later message
    // (`EntryCodec::answer_stored_before_its_results`), each call the answer started
    // finishes only once the message holding its result is stored (`record_anthropic`
    // keeps those calls until then): an answer with a call of an active run not finished
    // yet is in flight.
    let results_later = answer_stored_before_its_results(tx)?;
    let mut open: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let unfinished = state[ANTHROPIC_CALLS]
        .as_object()
        .filter(|_| results_later)
        .into_iter()
        .flatten();
    for (call, recorded) in unfinished {
        let (Some(mid), Some(run)) = (recorded["mid"].as_str(), recorded["run"].as_str()) else {
            continue;
        };
        if active.iter().any(|active| active == run) {
            open.entry(mid).or_default().push(call.clone());
        }
    }
    for (mid, calls) in open {
        newest = newest.max(
            tx.controls_start(mid, true, &calls)?
                .map(|start| (start, mid.to_owned())),
        );
    }
    let Some(controls) = state["canonical_controls"].as_object() else {
        return Ok(newest);
    };
    for (mid, recorded) in controls {
        if recorded["started"] != true {
            continue;
        }
        // A start held back for the message's stored row hasn't gone out yet.
        let announced = !recorded["held"].is_object();
        let started: Vec<(&String, &Value)> = recorded["tools"]
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(_, tool)| tool["started"] == true)
            .collect();
        if started.iter().any(|(_, tool)| {
            tool["run_id"]
                .as_str()
                .is_some_and(|run| !active.iter().any(|active| active == run))
        }) {
            continue;
        }
        let running = started.iter().any(|(_, tool)| tool["finished"] != true);
        let writing = announced && tx.message_assignment(mid)?.is_none();
        if !running && !writing {
            continue;
        }
        let calls: Vec<String> = started.iter().map(|(call, _)| (*call).clone()).collect();
        // Of two replies in flight, the newer one's start is where this step began.
        newest = newest.max(
            tx.controls_start(mid, announced, &calls)?
                .map(|start| (start, mid.clone())),
        );
    }
    Ok(newest)
}

/// Snapshot only previously announced, unstored messages at instance start. Their
/// display deltas may have been lost, so resuming an older stored cursor emits a
/// conservative display_gap instead of replaying those deltas. Completed or idle
/// sessions, stored messages and cursors begun in this instance never earn a gap.
pub(super) fn restart_display_gaps(
    store: &store::Store,
) -> Result<BTreeMap<String, Cursor>, Error> {
    let mut gaps = BTreeMap::new();
    for reference in store.session_refs()? {
        let unstored = store.snapshot(&reference, |tx| {
            if !tx
                .live_runs::<RunRecord>()?
                .iter()
                .any(|run| run.state == "active")
            {
                return Ok(false);
            }
            let (_, state) = tx.transport()?;
            for (mid, control) in state["canonical_controls"]
                .as_object()
                .into_iter()
                .flatten()
            {
                if control["started"] == true
                    && control["finished"] != true
                    && !control["held"].is_object()
                    && tx.message_assignment(mid)?.is_none()
                {
                    return Ok(true);
                }
            }
            // A message that showed words or blocks before it was stored, on a live path
            // that reports no `message_started` first.
            for (id, _) in state[DISPLAY_ACTIVE].as_object().into_iter().flatten() {
                if tx.message_assignment(id)?.is_none() {
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        if unstored {
            if let Some(cursor) = store.last_cursor(&reference)? {
                gaps.insert(reference, cursor);
            }
        }
    }
    Ok(gaps)
}

/// One open subscription, its durable position, and its change signal.
#[derive(Debug)]
pub struct Subscription {
    pub session_ref: String,
    pub after: Option<Cursor>,
    /// The route the subscription was opened on. Its caller is admitted again before
    /// every page goes out, so a plan change that drops a reader ends that reader's
    /// open subscriptions, not only its later ones.
    binding: Binding,
    check_parent_link: bool,
    changes: tokio::sync::watch::Receiver<store::Changes>,
    /// The live words. `None` for a subscriber that asked for the control lane alone.
    display: Option<tokio::sync::broadcast::Receiver<Value>>,
    /// The change signal as the last page was read.
    seen: store::Changes,
    attach: Vec<Value>,
    replay_through: Option<Cursor>,
    restart_gap: bool,
    seq: u64,
    limits: Option<Limits>,
    lineage: String,
    /// The session's history version when the subscription opened. An undo cuts the
    /// removed entries off the end of the session's history line and raises this version
    /// without a new line, and ends the subscription as a move to a new line does.
    history_version: u64,
    invalidated: bool,
    /// Whether the subscriber asked for live text of messages not stored yet, keyed by
    /// `live_id` (runner contract `live_ids`).
    live_ids: bool,
    block_order: bool,
    /// Where the attach snapshot falls among ordered frames: it shows the live text as
    /// of subscribing, so ordered events before this point come before it.
    attach_order: u64,
    /// For an ordered subscriber, the newest durable event when the subscription opened,
    /// while its attach snapshot hasn't gone out: a control after it comes after the
    /// snapshot. Other subscribers keep the existing merge behaviour.
    attach_through: Option<Cursor>,
    /// The replies it was sent live words of, and no end.
    shown: withdrawn::Shown,
}

impl Runner {
    pub(super) fn restart_display_ids(&self, session: &str) -> Vec<String> {
        let states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        states.get(session).map_or_else(Vec::new, |state| {
            state
                .parts
                .values()
                .filter_map(|part| part["mid"].as_str())
                .chain(
                    state
                        .withdrawn
                        .iter()
                        .filter(|(_, stored_id)| **stored_id)
                        .map(|(mid, _)| mid.as_str()),
                )
                .map(str::to_owned)
                .collect()
        })
    }

    /// Attach at the start, the live head, or a previously issued durable cursor.
    pub async fn subscribe(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Subscription, Refusal> {
        Box::pin(self.check_unscoped_settlement(binding, ops::SESSION_SUBSCRIBE)).await?;
        if let Ok(reference) = binding.session_ref() {
            self.check_left(&reference, ops::SESSION_SUBSCRIBE)?;
            self.check_held_elsewhere(&reference, ops::SESSION_SUBSCRIBE)?;
        }
        self.admit_session(binding, ops::SESSION_SUBSCRIBE)?;
        if let Some(name) = params.as_object().and_then(|p| {
            p.keys().find(|k| {
                !matches!(
                    k.as_str(),
                    "from" | "limits" | "live_ids" | "block_order" | "lanes"
                )
            })
        }) {
            return Err(Refusal::invalid(name.clone()));
        }
        let from = match params.get("from") {
            None | Some(Value::Null) => SubscribeFrom::Live,
            Some(value) => {
                serde_json::from_value(value.clone()).map_err(|_| Refusal::invalid("from"))?
            }
        };
        // A cursor object is checked for its shape first: one that isn't a cursor this
        // runner could have issued is malformed, which is a different answer from a
        // well-formed cursor it no longer holds (below).
        let resume = match &from {
            SubscribeFrom::After(head) => Some(
                serde_json::from_value::<Cursor>(Value::Object(head.clone()))
                    .map_err(|_| Refusal::invalid("from"))?,
            ),
            _ => None,
        };
        let live_ids = match params.get("live_ids") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(asked)) => *asked,
            Some(_) => return Err(Refusal::invalid("live_ids")),
        };
        // Only a runner declaring the group sends `live_id`, so only it accepts the ask.
        if live_ids && !super::declares_group(binding.harness(), groups::LIVE_IDS) {
            return Err(Refusal::invalid("live_ids"));
        }
        let block_order = match params.get("block_order") {
            None | Some(Value::Bool(false)) => false,
            Some(Value::Bool(true)) if self.block_order_on(binding.harness()) => true,
            _ => return Err(Refusal::invalid("block_order")),
        };
        // Without the words there is nothing that those two change.
        let words = follows_words(params.get("lanes"))?;
        let (live_ids, block_order) = (live_ids && words, block_order && words);
        let session_ref = binding.session_ref()?;
        let limits = params
            .get("limits")
            .filter(|value| !value.is_null())
            .map(|value| {
                serde_json::from_value(value.clone()).map_err(|_| Refusal::invalid("limits"))
            })
            .transpose()?;
        self.wait_for_recovery(&session_ref, tokio::time::Instant::now() + RECOVERY_WAIT)
            .await?;
        if let Some(session) = self.session(&session_ref)? {
            if let Some(at) = session.expired_at {
                return Err(Refusal::expired(at));
            }
        }
        self.follow_later_scope(&session_ref).await?;
        let _guard = self.lock(&session_ref).await;
        // A session never written has no lineage and no events yet. As its reads answer
        // an empty page (llm-runner §4.2), its subscription is accepted and waits: it
        // follows the first lineage once a send creates it. A cursor, which such a
        // session can't have handed out, is one this runner doesn't hold.
        let (lineage, history_version, check_parent_link) = match self.session(&session_ref)? {
            Some(session) => {
                let check = binding.stamp.is_none() && session.needs_parent();
                (session.lineage, session.history_version, check)
            }
            None if resume.is_some() => return Err(cursor_expired()),
            None => (String::new(), 0, binding.stamp.is_none()),
        };
        let first = self.store.lineage_cursor(&session_ref, &lineage)?;
        let before_first = first.as_ref().map(just_before);
        // Register before reading the position so an intervening commit still wakes us.
        let changes = self.store.changes(&session_ref);
        // Read before the head, so the head is at or past every control of the step.
        let flight = if matches!(from, SubscribeFrom::Live) {
            self.store.snapshot(&session_ref, flight)?
        } else {
            None
        };
        let step = flight.as_ref().map(|(start, _)| *start);
        let stored_snapshot = match flight.as_ref().filter(|_| block_order) {
            Some((_, mid)) => self.stored_block_snapshot(&session_ref, mid)?,
            None => Vec::new(),
        };
        let stored_words = match flight.as_ref().filter(|_| words && !block_order) {
            Some((_, mid)) => self.stored_words(&session_ref, mid)?,
            None => Vec::new(),
        };
        let pending_attach = if block_order {
            self.store.snapshot(&session_ref, |tx| {
                let mut stored = std::collections::BTreeSet::new();
                for mid in tx.pending_displays()?.into_keys() {
                    if tx.message_assignment(&mid)?.is_some() {
                        stored.insert(mid);
                    }
                }
                Ok(stored)
            })?
        } else {
            Default::default()
        };
        let last = self.store.last_cursor(&session_ref)?;
        let requested_after = matches!(&from, SubscribeFrom::After(_));
        let after = match (from, resume) {
            (SubscribeFrom::Start, _) => before_first,
            // A live attach made while a step is in flight first replays that step's
            // controls, up to the head (runner contract §7, attach replay): a reader that
            // opens a session mid-step learns of the reply being written and of the calls
            // already running, which no later event repeats until each call finishes.
            (SubscribeFrom::Live, _) => match step {
                Some((wal_seq, sub_index)) => Some(just_before(&Cursor {
                    epoch: self.store.epoch(),
                    wal_seq,
                    sub_index,
                    session: Some(Cursor::session_of(&session_ref)),
                })),
                None => last.clone(),
            },
            (SubscribeFrom::After(_), Some(mut cursor)) => {
                // A well-formed cursor the runner no longer holds: one issued for another
                // session, from before a restore of its store (the epoch changes on
                // restore, so a reused event position never replays or skips events),
                // from an earlier history line of the session, or past its newest event.
                let own = Cursor::session_of(&session_ref);
                if cursor
                    .session
                    .as_ref()
                    .is_some_and(|session| *session != own)
                {
                    return Err(cursor_expired());
                }
                // A cursor issued before cursors named their session is taken as this
                // session's own, and compared as one.
                cursor.session = Some(own);
                if cursor.epoch != self.store.epoch()
                    || first.as_ref().is_some_and(|first| &cursor < first)
                    || last.as_ref().is_none_or(|last| &cursor > last)
                    || !self.store.holds_event(&session_ref, &cursor)?
                {
                    return Err(cursor_expired());
                }
                Some(cursor)
            }
            (SubscribeFrom::After(_), None) => return Err(Refusal::invalid("from")),
        };
        let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        let state = states.entry(session_ref.clone()).or_default();
        let display = words.then(|| {
            if block_order {
                state.ordered_sender.subscribe()
            } else {
                state.sender.subscribe()
            }
        });
        let mut attach = if !words {
            Vec::new()
        } else if block_order {
            let mut frames = stored_snapshot;
            frames.extend(state.ordered_replay(live_ids, &pending_attach));
            if !frames.is_empty() {
                frames.insert(0, json!({"type":"display_reset"}));
            }
            frames
        } else {
            state.replay(live_ids)
        };
        // The step in flight as it stands follows its replayed controls, opened by a
        // reset even when it has no live words yet (a reply whose calls are running, say).
        if words && step.is_some() && attach.is_empty() {
            attach.push(json!({"type":"display_reset"}));
        }
        // Words of the next reply can be there already. They follow the stored one's.
        attach.splice(attach.len().min(1)..attach.len().min(1), stored_words);
        // Later than the end of any run that the replayed controls hold.
        let attach_order = state.next_order();
        let attach_through = last.clone().filter(|_| block_order && !attach.is_empty());
        let restart_gap = words
            && requested_after
            && after.as_ref().is_some_and(|after| {
                self.restart_display_gaps
                    .get(&session_ref)
                    .is_some_and(|boundary| after <= boundary)
            });
        Ok(Subscription {
            session_ref,
            after,
            binding: binding.clone(),
            check_parent_link,
            changes,
            display,
            seen: Default::default(),
            attach,
            replay_through: last,
            restart_gap,
            seq: 0,
            limits,
            lineage,
            history_version,
            invalidated: false,
            live_ids,
            block_order,
            attach_order,
            attach_through,
            shown: Default::default(),
        })
    }

    /// Follow commits without polling an idle session on a timer.
    pub async fn next_events(&self, subscription: &mut Subscription) -> Result<Vec<Value>, Error> {
        loop {
            subscription.changes.borrow_and_update();
            let before = subscription.after.clone();
            let events = self.poll_later(subscription).await?;
            if !events.is_empty() {
                if subscription.check_parent_link {
                    if let Err(refusal) =
                        Box::pin(self.check_unscoped_settlement(
                            &subscription.binding,
                            ops::SESSION_SUBSCRIBE,
                        ))
                        .await
                    {
                        subscription.invalidated = true;
                        return Err(Box::new(ReadRevoked(refusal)));
                    }
                }
                return Ok(events);
            }
            if before != subscription.after {
                continue;
            }
            let seen = subscription.seen;
            let words = subscription.display.is_some();
            let changed = subscription
                .changes
                .wait_for(|now| now.stored != seen.stored || (words && *now != seen))
                .await;
            if changed.is_err() {
                return Err("the session's change signal closed".into());
            }
        }
    }

    /// Read the next bounded page and advance the durable position. The calls of the
    /// page's tool events are read from the harness on the calling thread, with no store
    /// connection held; [`Self::poll_later`] awaits that read instead.
    pub fn poll(&self, subscription: &mut Subscription) -> Result<Vec<Value>, Error> {
        let page = match self.poll_events(subscription)? {
            Ok(page) => page,
            Err(frames) => return Ok(frames),
        };
        let tools = if wanted_tools(&page.events).is_empty() {
            HashMap::new()
        } else {
            let (live, stored) = self
                .store
                .entries_unlocked(&subscription.session_ref, |tx| {
                    tool_index(
                        tx,
                        &subscription.lineage,
                        &page.events,
                        subscription.block_order,
                    )
                })?;
            tool_sources(
                &page.harness,
                &page.events,
                live,
                stored,
                subscription.block_order,
            )?
        };
        self.poll_page(subscription, page, tools)
    }

    /// [`Self::poll`], awaiting the harness's answer for the page's tool calls instead of
    /// blocking the calling thread on it.
    pub async fn poll_later(&self, subscription: &mut Subscription) -> Result<Vec<Value>, Error> {
        let page = match self.poll_events(subscription)? {
            Ok(page) => page,
            Err(frames) => return Ok(frames),
        };
        let tools = if wanted_tools(&page.events).is_empty() {
            HashMap::new()
        } else {
            let (live, stored) = self
                .store
                .entries_runs_later(
                    &subscription.session_ref,
                    &subscription.lineage,
                    true,
                    |tx| {
                        tool_index(
                            tx,
                            &subscription.lineage,
                            &page.events,
                            subscription.block_order,
                        )
                    },
                )
                .await?;
            tool_sources(
                &page.harness,
                &page.events,
                live,
                stored,
                subscription.block_order,
            )?
        };
        self.poll_page(subscription, page, tools)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(super) async fn poll_across_write_for_test(
        &self,
        subscription: &mut Subscription,
        write: impl std::future::Future<Output = ()>,
    ) -> Vec<Value> {
        let page = self.poll_events(subscription).unwrap().unwrap();
        assert!(page.events.is_empty());
        write.await;
        self.poll_page(subscription, page, ToolSources::new())
            .unwrap()
    }

    /// The next page's events, or the frames that answer the poll at once: the gap that
    /// ends a subscription whose session moved to another history line or expired. The
    /// subscription of a chat that went to live elsewhere ends with the refusal that a new one
    /// would get.
    fn poll_events(
        &self,
        subscription: &mut Subscription,
    ) -> Result<Result<EventPage, Vec<Value>>, Error> {
        if subscription.invalidated {
            return Err("subscription source changed; reattach".into());
        }
        if let Some(held) = self.store.cuts.gate.elsewhere(&subscription.session_ref) {
            subscription.invalidated = true;
            return Err(Box::new(ReadRevoked(held.into())));
        }
        // Whatever the snapshot below misses raises the signal again ([`Self::events_follow`]).
        subscription.seen = *subscription.changes.borrow_and_update();
        // Check the lineage and fetch its page in one snapshot so a concurrent prune
        // cannot remove events from a page that still sees the previous lineage.
        let page = self.store.snapshot(&subscription.session_ref, |tx| {
            let session = tx.session::<SessionGlance>()?;
            if session.as_ref().is_some_and(|session| {
                session.expired_at.is_some()
                    || (!subscription.lineage.is_empty()
                        && (session.lineage != subscription.lineage
                            || session.history_version != subscription.history_version))
            }) {
                return Ok(None);
            }
            let rows =
                self.store
                    .event_rows_after(tx, subscription.after.as_ref(), SUBSCRIBE_BATCH)?;
            Ok(Some((session, rows)))
        })?;
        let Some((session, rows)) = page else {
            subscription.invalidated = true;
            subscription.seq += 1;
            return Ok(Err(vec![
                json!({"kind":"display","seq":subscription.seq,"event":{"type":"display_gap","dropped":1}}),
            ]));
        };
        let session_harness = session.as_ref().map(|session| session.harness.clone());
        let changed_messages = session.as_ref().is_some_and(|s| s.changed_messages);
        let names = session
            .as_ref()
            .map(|session| super::model_names::ModelNames::from_names(&session.baseline.tool_names))
            .unwrap_or_default();
        let keys = session.as_ref().map_or_else(Default::default, |session| {
            super::call_identity::CallKeys::new(
                session.session.clone(),
                session.imported_calls.clone(),
                session.content.as_ref(),
            )
        });
        // A subscription opened before the session was written follows its first
        // lineage; any later change of lineage invalidates it as usual.
        if let Some(session) = session.filter(|_| subscription.lineage.is_empty()) {
            subscription.lineage = session.lineage;
            subscription.history_version = session.history_version;
        }
        Ok(Ok(EventPage {
            full: rows.len() >= SUBSCRIBE_BATCH,
            events: store::decode_event_rows(rows)?,
            harness: session_harness.unwrap_or_default(),
            keys,
            changed_messages,
            names,
        }))
    }

    /// Say on the start or the finish of a stored message which modules replaced text of it.
    fn name_who_changed(&self, session_ref: &str, event: &mut Value) -> Result<(), Error> {
        let of_message = matches!(
            event["type"].as_str(),
            Some("message_started" | "message_finished")
        );
        let Some(mid) = event["mid"].as_str().filter(|_| of_message) else {
            return Ok(());
        };
        let facts = self
            .store
            .snapshot(session_ref, |tx| tx.message_send_facts(mid))?;
        if !facts.changed_by.is_empty() {
            event["changed_by"] = json!(facts.changed_by);
        }
        Ok(())
    }

    /// Whether an event was stored after the page was read that the subscriber doesn't have
    /// yet. The harness can take a while to hand over the calls of a page, and a run can start
    /// and speak meanwhile. Its words then wait for the next page, which has its start. The same
    /// goes for a full page ([`EventPage::full`]).
    fn events_follow(&self, subscription: &Subscription) -> Result<bool, Error> {
        if !subscription.changes.has_changed().unwrap_or(false) {
            return Ok(false);
        }
        let rows = self.store.snapshot(&subscription.session_ref, |tx| {
            self.store
                .event_rows_after(tx, subscription.after.as_ref(), 1)
        })?;
        Ok(!rows.is_empty())
    }

    /// One page's frames from its events and the calls of its tool events (`tools`, read
    /// in one call to the harness rather than one per event: a replay from the start
    /// walks every call the session ever made), advancing the durable position.
    fn poll_page(
        &self,
        subscription: &mut Subscription,
        page: EventPage,
        tools: ToolSources,
    ) -> Result<Vec<Value>, Error> {
        let EventPage {
            full,
            events,
            harness,
            keys,
            changed_messages,
            names,
        } = page;
        let mut result = Vec::new();
        let tool_versions = self.tool_versions_on(&harness);
        let reply_method = super::reply_method::enabled(&harness);
        let turn_end_stamp = self.serves_turn_end_stamps();
        let replaying = subscription.replay_through.as_ref().is_some_and(|through| {
            subscription
                .after
                .as_ref()
                .is_none_or(|after| after < through)
        });
        // The page stops before an event that waits for live frames: the end of a message for
        // its last words, or a call for its place among them.
        let mut awaits_words = false;
        for (cursor, mut event) in events {
            if replaying
                && subscription
                    .replay_through
                    .as_ref()
                    .is_some_and(|through| &cursor > through)
            {
                break;
            }
            if subscription.block_order && event["event"]["type"] == "message_finished" {
                if let Some(mid) = event["event"]["mid"].as_str() {
                    if self.finish_waits(&subscription.session_ref, mid)? {
                        awaits_words = true;
                        break;
                    }
                }
            }
            let before = subscription.after.replace(cursor.clone());
            if subscription
                .attach_through
                .as_ref()
                .is_some_and(|through| &cursor > through)
            {
                event["_after_attach"] = json!(true);
            }
            if !tool_versions && event["event"]["type"] == "tool_changed" {
                continue;
            }
            if !reply_method && event["event"]["type"] == "reply_method_changed" {
                continue;
            }
            if !turn_end_stamp && event["event"]["type"] == "turn_end_word_changed" {
                continue;
            }
            if !self.takes_mid_run_model() && super::model_change::is_model_change_event(&event) {
                continue;
            }
            if !event["event"].is_object() {
                let legacy = event
                    .as_object_mut()
                    .and_then(|object| object.remove("event"))
                    .unwrap_or(Value::Null);
                let typed = match legacy.as_str().unwrap_or("") {
                    "run_started" => {
                        let mut started = json!({"type":"run_started","run_id":event["run_id"]});
                        // The runs that a person started in the program itself have no send.
                        let run: Option<super::read::RunMeta> = match event["run_id"].as_str() {
                            Some(run_id) => self
                                .store
                                .snapshot(&subscription.session_ref, |tx| tx.run_summary(run_id))?,
                            None => None,
                        };
                        if let Some(run) = run.filter(|run| !run.send_id.is_empty()) {
                            started["send_id"] =
                                json!(super::notices::caller_send_id(&run.send_id));
                        }
                        if let Some(stamp) = event.get("rich_ui").filter(|stamp| !stamp.is_null()) {
                            started["rich_ui"] = stamp.clone();
                        }
                        if let Some(method) =
                            event.as_object_mut().and_then(|e| e.remove("reply_method"))
                        {
                            if reply_method {
                                started["reply_method"] = method;
                            }
                        }
                        if let Some(word) = event
                            .as_object_mut()
                            .and_then(|e| e.remove("turn_end_word"))
                        {
                            if turn_end_stamp {
                                started["turn_end_word"] = word;
                            }
                        }
                        started
                    }
                    "run_ended" => {
                        let mut finished = json!({"type":"run_finished","run_id":event["run_id"],"reason":event.get("reason").filter(|r| !r.is_null()).unwrap_or(&event["state"])});
                        // A completed run has neither a wait nor a reason of its own.
                        if let Some(run_id) = event["run_id"]
                            .as_str()
                            .filter(|_| event["state"] != "completed")
                        {
                            // Read the same end as run.status, including errors already in the log.
                            let run: Option<super::read::RunMeta> = self
                                .store
                                .snapshot(&subscription.session_ref, |tx| tx.run_summary(run_id))?;
                            if let Some(run) =
                                run.filter(|run| event["state"] == run.state.as_str())
                            {
                                if event["reason"].is_null() {
                                    if let Some(reason) = &run.reason {
                                        event["reason"] = json!(reason);
                                    }
                                }
                                if let Some(wait) = run.ending_awaits(self.now()) {
                                    finished["awaits"] = json!(wait);
                                    event["awaits"] = json!(wait);
                                }
                            }
                        }
                        finished
                    }
                    "message" => json!({"type":"message_finished","mid":event["mid"]}),
                    _ => Value::Null,
                };
                event["runner_event"] = legacy;
                if !typed.is_null() {
                    event["event"] = typed;
                }
            }
            // Looked up as the event goes out, so a replay says the same as the first time.
            // `get_mut`, because indexing would give a frame without a live event an `event: null`,
            // which a reader can take for a broken one.
            if let Some(event) = event.get_mut("event").filter(|_| changed_messages) {
                self.name_who_changed(&subscription.session_ref, event)?;
            }
            event["kind"] = json!(kinds::CONTROL);
            event["cursor"] = Value::Object(cursor.to_head());
            let mut tool_source = None;
            let mut recorded_name = None;
            if matches!(
                event["event"]["type"].as_str(),
                Some("tool_started" | "tool_finished")
            ) {
                if event["event"]["type"] == "tool_started"
                    || event["event"].get("call_key").is_none()
                {
                    tool_source = tools
                        .get(&(
                            event["event"]["mid"].as_str().unwrap_or("").to_owned(),
                            event["event"]["tool_call_id"]
                                .as_str()
                                .unwrap_or("")
                                .to_owned(),
                        ))
                        .cloned()
                        .flatten();
                }
                if event["event"].get("call_key").is_none() {
                    if let Some((_, _, Some(key), _)) = &tool_source {
                        event["event"]["call_key"] = json!(key);
                    }
                }
                let pi = harness == crate::runner::host::PI;
                let claude_code = harness == crate::runner::host::CLAUDE_CODE;
                let mid = event["event"]["mid"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let call = event["event"]["tool_call_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let own = event["event"]["call_key"].as_str().map(str::to_owned);
                // A harness that takes in the history of a changed chat can report its calls.
                let kept = self.store.snapshot(&subscription.session_ref, |tx| {
                    if let Some(key) = &own {
                        if tx.call_dispatch(key)?.is_some() {
                            return Ok(None);
                        }
                    }
                    Ok(tx.kept_calls(&mid)?.take(&call))
                })?;
                // The key the call is served under, replays included: a call a moved
                // session imported keeps its old runner's key and names that runner.
                let served = self.store.snapshot(&subscription.session_ref, |tx| {
                    if kept.is_some() {
                        return Ok(None);
                    }
                    let index = super::call_identity::index_of(tx);
                    let keyed = if pi && !call.is_empty() {
                        Some(keys.pi_named(&index, &mid, &call)?)
                    } else {
                        own.map(|own| keys.derived(&index, &mid, own)).transpose()?
                    };
                    let Some(keyed) = keyed else {
                        return Ok(None);
                    };
                    let dispatched =
                        super::call_identity::dispatch_or_refusal_of(tx, &keyed, &call, pi)?;
                    let name = if event["event"]["type"] == "tool_started" {
                        keyed.recorded(|key| tx.recorded_tool(key))?
                    } else {
                        None
                    };
                    let pin = match dispatched {
                        Some(Dispatched::To(_, pin)) => Some(pin),
                        // A refused call ran under no definition. Its record still names the
                        // one it was offered under, which must not be told as a dispatch.
                        Some(Dispatched::Refused(_)) => None,
                        // A Claude Code call's pin is the one its MCP gate dispatched it
                        // under, kept on the gate's record of the call while that is kept,
                        // as its display row serves it.
                        None if claude_code => tx
                            .tool_call_record(&keyed.key)?
                            .map(|record| record.schema_pin)
                            .filter(|pin| !pin.is_empty()),
                        None => None,
                    };
                    Ok(Some((keyed, pin, name)))
                })?;
                if let Some((keyed, pin, name)) = served {
                    recorded_name = name;
                    event["event"]["call_key"] = json!(keyed.key);
                    match keyed.carrier {
                        Some(carrier) => event["event"]["call_carrier"] = json!(carrier),
                        None => {
                            if let Some(event) = event["event"].as_object_mut() {
                                event.remove("call_carrier");
                            }
                        }
                    }
                    if let Some(pin) = pin {
                        event["event"]["schema_pin"] = json!(pin);
                    }
                }
                if let Some(kept) = kept {
                    super::read::kept::announce(&mut event["event"], &kept);
                    recorded_name = kept.time.and_then(|time| time.name);
                }
            }
            if event["event"]["type"] == "tool_started" {
                let Some((name, arguments, _, stored_order)) = tool_source else {
                    subscription.invalidated = true;
                    result
                        .push(json!({"kind":"display","event":{"type":"display_gap","dropped":1}}));
                    break;
                };
                let name = recorded_name.unwrap_or_else(|| {
                    let name = if harness == crate::runner::host::CLAUDE_CODE {
                        super::output_refs::claude_code_tool_name(&name)
                    } else {
                        &name
                    };
                    names.plan_name(name).to_owned()
                });
                if subscription.block_order {
                    let mid = event["event"]["mid"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned();
                    let call = event["event"]["tool_call_id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned();
                    let (live_order, waiting) = {
                        let states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
                        states
                            .get(&subscription.session_ref)
                            .map_or((None, false), |s| {
                                (
                                    s.ordered.tool_order(&mid, &call),
                                    s.ordered.waiting_for_storage(&mid),
                                )
                            })
                    };
                    let found = match (live_order, stored_order) {
                        (_, CallOrder::Pending) => CallOrder::Unknown,
                        (Some(order), _) => CallOrder::Known(order),
                        (None, found) => found,
                    };
                    let found = match found {
                        // A missing start can arrive in a later batch or be supplied
                        // by storage.
                        CallOrder::Unknown if waiting => None,
                        CallOrder::Unknown => {
                            self.committed_call_order(&subscription.session_ref, &mid, &call)?
                        }
                        found => Some(found),
                    };
                    match found {
                        Some(CallOrder::Known(order)) => event["event"]["order"] = json!(order),
                        // The stored message has no orders; neither does its call.
                        Some(CallOrder::Unordered) => {}
                        // Keep the durable cursor before the call until its order is known.
                        None => {
                            subscription.after = before;
                            awaits_words = true;
                            break;
                        }
                        // Its order can no longer be known: the reader must reattach.
                        Some(CallOrder::Unknown | CallOrder::Pending) => {
                            subscription.invalidated = true;
                            result.push(
                                json!({"kind":"display","event":{"type":"display_gap","dropped":1}}),
                            );
                            break;
                        }
                    }
                }
                let arguments = serde_json::to_string(&arguments)?;
                let (text, truncated) = subscription.limits.as_ref().map_or_else(
                    || (arguments.clone(), false),
                    |limits| {
                        cortexkit_role_llm_runner::display::cut(&arguments, limits.arguments_bytes)
                    },
                );
                event["event"]["name"] = json!(name);
                event["event"]["arguments"] = json!(text);
                event["event"]["arguments_truncated"] = json!(truncated);
            }
            result.push(event);
        }
        let replay_done = subscription.replay_through.as_ref().is_none_or(|through| {
            subscription
                .after
                .as_ref()
                .is_some_and(|after| after >= through)
        });
        // The two lanes are merged in the order their events were made. Controls keep
        // their durable order, so cursors only rise; a live frame from an extension that
        // reports its own lifecycle carries its production order (`_order`), as its
        // controls do, and goes out just before the first control made after it. The
        // attach snapshot falls where the subscription opened. Unordered live text
        // keeps today's place, after the page's controls.
        let controls: Vec<(Option<u64>, bool, Value)> = result
            .into_iter()
            .map(|mut event| {
                // A `message_started` names the `live_id` its words streamed under only to
                // a subscriber that asked for live ids (runner contract `live_ids`).
                if !subscription.live_ids {
                    if let Some(event) = event.get_mut("event").and_then(Value::as_object_mut) {
                        event.remove("live_id");
                    }
                }
                let after_attach = event
                    .as_object_mut()
                    .and_then(|event| event.remove("_after_attach"))
                    .is_some();
                (take_order(&mut event), after_attach, event)
            })
            .collect();
        let mut displays: Vec<(u64, Value)> = Vec::new();
        let mut block_frames = BTreeMap::new();
        let mut block_seals = BTreeMap::new();
        let mut attached_now = false;
        let events_first = subscription.display.is_some()
            && replay_done
            && !awaits_words
            && (full || self.events_follow(subscription)?);
        // The control page may have been read before a stamp change committed. Check
        // under the same lock as the drain so new words cannot slip past that control.
        let states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        let display = states.get(&subscription.session_ref);
        let stamp_seen = display
            .and_then(|state| state.stamp_fence.as_ref())
            .is_none_or(|fence| {
                subscription
                    .after
                    .as_ref()
                    .is_some_and(|after| after >= fence)
            });
        if replay_done && !subscription.invalidated && stamp_seen && !events_first {
            if std::mem::take(&mut subscription.restart_gap) {
                displays.push((
                    0,
                    json!({"kind":"display","event":{"type":"display_gap","dropped":1}}),
                ));
            }
            subscription.replay_through = None;
            let active = |mid: &str| display.is_some_and(|state| state.active.contains(mid));
            attached_now = !subscription.attach.is_empty();
            displays.extend(
                std::mem::take(&mut subscription.attach)
                    .into_iter()
                    .filter_map(|mut event| {
                        let stored = in_flight::was_stored(&mut event);
                        let shown = stored
                            || subscription.block_order
                            || event["mid"].as_str().is_none_or(active);
                        shown.then(|| {
                            (
                                subscription.attach_order,
                                json!({"kind":"display","event":event}),
                            )
                        })
                    }),
            );
            while let Some(words) = &mut subscription.display {
                match words.try_recv() {
                    Ok(mut event) => {
                        let order = take_order(&mut event);
                        // Text keyed by `live_id` goes only to a subscriber that asked for
                        // it; the catch-up sent when such a message is stored goes only to
                        // one that didn't, since the other already has those words.
                        if event.get("live_id").is_some() && !subscription.live_ids {
                            continue;
                        }
                        if event.as_object_mut().and_then(|e| e.remove("_plain")).is_some()
                            && subscription.live_ids
                        {
                            continue;
                        }
                        if let Some((mid, at)) = event["mid"].as_str().zip(order) {
                            if event["type"] == "_block_order_sealed" {
                                block_seals.insert(mid.to_owned(), at);
                                continue;
                            }
                            if event["type"] == "block_started" {
                                block_frames.insert((mid.to_owned(), event["order"].as_u64()), at);
                            }
                        }
                        // An ordered frame can't arrive after the control that ended its
                        // message, so only unordered text needs the live-message check.
                        if order.is_none() && !event["mid"].as_str().is_none_or(active)
                        {
                            continue;
                        }
                        displays.push((order.unwrap_or(u64::MAX), json!({"kind":"display","event":event})));
                    }
                    Err(tokio::sync::broadcast::error::TryRecvError::Lagged(dropped)) if subscription.block_order => {
                        // The frames after a lag start mid-stream: a start or its words
                        // may be missing. The gap goes right after the frames trusted so
                        // far, nothing after it is sent, and the reader must reattach.
                        let at = displays
                            .iter()
                            .map(|(order, _)| *order)
                            .filter(|order| *order != u64::MAX)
                            .max()
                            .map_or(0, |order| order.saturating_add(1));
                        displays.push((at, json!({"kind":"display","event":{"type":"display_gap","dropped":dropped}})));
                        subscription.invalidated = true;
                        break;
                    }
                    Err(tokio::sync::broadcast::error::TryRecvError::Lagged(dropped)) => displays.push((u64::MAX, json!({"kind":"display","event":{"type":"display_gap","dropped":dropped}}))),
                    Err(_) => break,
                }
            }
        }
        drop(states);
        if attached_now {
            subscription.attach_through = None;
        }
        if subscription.block_order {
            // A reset carries the stored step's announcements as they stood when it was
            // made; they follow it at its place in the stream.
            let mut rebuilt = Vec::with_capacity(displays.len());
            for (at, mut frame) in displays {
                let stored = frame["event"]
                    .as_object_mut()
                    .and_then(|event| event.remove("_stored_frames"));
                rebuilt.push((at, frame));
                if let Some(Value::Array(stored)) = stored {
                    rebuilt.extend(
                        stored
                            .into_iter()
                            .map(|event| (at, json!({"kind":"display", "event":event}))),
                    );
                }
            }
            displays = rebuilt;
        }
        displays.sort_by_key(|(order, _)| *order);
        let mut displays = displays.into_iter().peekable();
        let mut result: Vec<Value> = Vec::new();
        for (mut order, after_attach, control) in controls {
            // The attach snapshot separates the replay from what came after it, whatever
            // order a later control was given when it was made.
            if attached_now && after_attach {
                let barrier = subscription.attach_order.saturating_add(1);
                order = Some(order.map_or(barrier, |order| order.max(barrier)));
            }
            if subscription.block_order && !replaying {
                let event = &control["event"];
                if let Some(mid) = event["mid"].as_str() {
                    let after_display = match event["type"].as_str() {
                        Some("tool_started") => {
                            block_frames.get(&(mid.to_owned(), event["order"].as_u64()))
                        }
                        Some("message_finished") => block_seals.get(mid),
                        _ => None,
                    };
                    if let Some(at) = after_display {
                        order = order.max(Some(at.saturating_add(1)));
                    }
                }
            }
            if let Some(order) = order {
                while let Some((_, display)) = displays.next_if(|(made, _)| *made < order) {
                    result.push(display);
                }
            }
            result.push(control);
        }
        result.extend(displays.map(|(_, event)| event));
        let stored = |mid: &str| self.holds_message(&subscription.session_ref, mid);
        let mut result = subscription.shown.withdraw_before_ends(result, stored)?;
        for frame in &mut result {
            if frame["event"]["type"] == "tool_input_delta" {
                if let Some(name) = frame["event"]["tool_name"].as_str() {
                    let name = if harness == crate::runner::host::CLAUDE_CODE {
                        super::output_refs::claude_code_tool_name(name)
                    } else {
                        name
                    };
                    frame["event"]["tool_name"] = json!(names.plan_name(name));
                }
            }
        }
        // Every frame of this page was read before this check: a frame made after a plan
        // change that dropped the caller is read after the change too, so the check sees
        // the change and nothing of the page goes out.
        if let Err(refusal) = self.admit_session(&subscription.binding, ops::SESSION_SUBSCRIBE) {
            subscription.invalidated = true;
            tracing::info!(target: "runner", session = %subscription.session_ref,
                code = %refusal.code, "a session.subscribe stream ended: its caller may no longer read the session");
            return Err(Box::new(ReadRevoked(refusal)));
        }
        self.filter_route_reply(&subscription.binding, &mut result)
            .map_err(|refusal| refusal.message)?;
        for event in &mut result {
            subscription.seq += 1;
            event["seq"] = json!(subscription.seq);
        }
        Ok(result)
    }
}

/// The caller of an open subscription may no longer read its session (a plan change
/// dropped it from the readers, or the chat lives elsewhere now): the subscription ends, and
/// a new one is refused with the same refusal.
#[derive(Debug)]
pub struct ReadRevoked(pub Refusal);

impl std::fmt::Display for ReadRevoked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the subscription's caller may no longer read the session ({})",
            self.0.code
        )
    }
}

impl std::error::Error for ReadRevoked {}

/// Remove and return the production order an event was given, if any.
fn take_order(event: &mut Value) -> Option<u64> {
    event
        .as_object_mut()
        .and_then(|object| object.remove("_order"))
        .and_then(|order| order.as_u64())
}

/// How long the live event intake may wait for its session's lock before the wait is
/// logged. Session work normally holds the lock for milliseconds, while a model step's
/// live text can start and finish within a second, so a wait of half a second can hold
/// a whole step's text back until the step has finished.
const SLOW_EVENT_INTAKE_MS: u64 = 500;

/// The clock that production orders follow, in microseconds. So an event that is written
/// without a look at the live frames, such as a run's end, still finds its place among them.
pub(super) fn production_clock() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_micros() as u64)
}

/// Only unfinished display parts live here; finished bodies belong to history.
pub struct DisplayState {
    sender: tokio::sync::broadcast::Sender<Value>,
    ordered_sender: tokio::sync::broadcast::Sender<Value>,
    ordered: Ordered,
    block_order: bool,
    /// Each live text or reasoning part's frame, its `delta` holding the whole text
    /// readers have been shown so far.
    parts: BTreeMap<(String, PartKey), Value>,
    /// Each live part's text as the host reported it, before cleaning.
    raw: BTreeMap<(String, PartKey), String>,
    /// Whether the model's text is cleaned of tag markers before readers see it, as
    /// the transcript cleans it: the session renders tags and does not answer its
    /// structured output as final text.
    pub(super) cleaning: Cleaning,
    active: std::collections::BTreeSet<String>,
    /// The replies whose host finished them, and that aren't stored yet.
    unread: std::collections::BTreeSet<String>,
    /// The replies whose blocks were withdrawn before anything of them was stored, while
    /// readers that didn't ask for the order of blocks showed their words. Their parts are
    /// already forgotten here. When a restart cut such a reply, those readers still have to
    /// be told to drop the words (`display_reset`), and the message is left out of the chat.
    /// `true` for one shown under the id the host stores it with, `false` for one under a
    /// `live_id`.
    withdrawn: BTreeMap<String, bool>,
    /// The last production order given to an ordered live frame or control. It is never
    /// behind the clock ([`production_clock`]), so orders keep rising across a restart.
    pub(super) order: u64,
    /// The latest stamp control committed before the next request can stream words.
    stamp_fence: Option<Cursor>,
}
impl Default for DisplayState {
    fn default() -> Self {
        Self {
            order: production_clock(),
            sender: tokio::sync::broadcast::channel(256).0,
            ordered_sender: tokio::sync::broadcast::channel(256).0,
            ordered: Ordered::default(),
            block_order: false,
            parts: BTreeMap::new(),
            raw: BTreeMap::new(),
            cleaning: Cleaning::AsWritten,
            active: Default::default(),
            unread: Default::default(),
            withdrawn: BTreeMap::new(),
            stamp_fence: None,
        }
    }
}
impl DisplayState {
    /// How many subscriptions are listening for this session's live frames.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn subscribers(&self) -> usize {
        self.sender.receiver_count()
    }

    /// How many of them asked for the blocks of a reply in order.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn ordered_subscribers(&self) -> usize {
        self.ordered_sender.receiver_count()
    }

    /// The live parts a new subscriber starts from. Parts of a message not stored yet,
    /// keyed by `live_id`, go only to a subscriber that asked for them.
    fn replay(&self, live_ids: bool) -> Vec<Value> {
        if self
            .active
            .iter()
            .all(|mid| self.ordered.pending.contains(mid))
        {
            return Vec::new();
        }
        let mut replay = vec![json!({"type":"display_reset"})];
        let mut parts: Vec<_> = self.parts.iter().collect();
        parts.sort_by_key(|((mid, key), _)| (mid, &key.1));
        replay.extend(
            parts
                .into_iter()
                .filter(|((mid, _), _)| !self.ordered.pending.contains(mid))
                .map(|(_, part)| part)
                .filter(|part| part["delta"].as_str().is_some_and(|s| !s.is_empty()))
                .filter(|part| live_ids || part.get("live_id").is_none())
                .cloned(),
        );
        replay
    }
    pub(super) fn next_order(&mut self) -> u64 {
        self.order = production_clock().max(self.order + 1);
        self.order
    }

    fn canonical_with_reset_blocks(&mut self, event: &Value, blocks: Vec<Value>) {
        self.ordered.reset_blocks = blocks;
        self.canonical(event);
        self.ordered.reset_blocks.clear();
    }

    /// Take one canonical display frame (`text_delta`, `reasoning_delta` or
    /// `display_reset`) from an extension that streams its own live text, as Pi's does.
    /// Deltas extend the part's text as reported; a reset drops every live part, and
    /// the extension then resends each one's whole text.
    /// A delta names its message by `mid` or, before the message is stored, by its
    /// `live_id`; the two never collide, so both key the same parts map.
    fn canonical(&mut self, event: &Value) {
        let order = self.next_order();
        match event["type"].as_str().unwrap_or("") {
            "display_reset" => {
                if self.block_order {
                    self.ordered_reset(order);
                }
                let live = !self.parts.is_empty() || !self.active.is_empty();
                self.parts.clear();
                self.raw.clear();
                self.active.clear();
                if live {
                    let _ = self
                        .sender
                        .send(json!({"type":"display_reset","_order":order}));
                }
            }
            kind @ ("text_delta" | "reasoning_delta") => {
                let live_id = event["live_id"]
                    .as_str()
                    .filter(|id| cortexkit_role_llm_runner::live::validate_live_id(id).is_ok());
                let (Some(key), Some(part), Some(delta)) = (
                    event["mid"].as_str().or(live_id),
                    event["part"].as_str(),
                    event["delta"].as_str(),
                ) else {
                    return;
                };
                let kind = kind.strip_suffix("_delta").expect("delta type");
                let key = key.to_owned();
                self.active.insert(key.clone());
                let slot = (key, PartKey::new(part));
                if self.lengthen(&slot, kind, delta, order) {
                    return;
                }
                let mut raw = self.raw.remove(&slot).unwrap_or_default();
                raw.push_str(delta);
                self.show_as(
                    &slot.0,
                    event["mid"].is_null(),
                    part,
                    kind,
                    raw,
                    Some(order),
                );
            }
            "tool_input_delta" => self.tool_input(event, order),
            _ => {}
        }
    }

    /// Put `delta` at the end of a part that readers see as it was written, and send it to
    /// them. A long reply comes in thousands of pieces, so its text isn't copied for each.
    /// `false`, with nothing changed, for a part that isn't shown like that.
    fn lengthen(&mut self, slot: &(String, PartKey), kind: &str, delta: &str, order: u64) -> bool {
        if self.cleaning != Cleaning::AsWritten && kind == "text" {
            return false;
        }
        let (Some(whole), Some(raw)) = (self.parts.get_mut(slot), self.raw.get_mut(slot)) else {
            return false;
        };
        let same_kind = whole["type"]
            .as_str()
            .and_then(|t| t.strip_suffix("_delta"))
            == Some(kind);
        if !same_kind || whole["delta"].as_str().map(str::len) != Some(raw.len()) {
            return false;
        }
        if let Value::String(shown) = &mut whole["delta"] {
            shown.push_str(delta);
        }
        raw.push_str(delta);
        if !delta.is_empty() {
            let mut chunk = with_delta(whole, delta, None);
            chunk["_order"] = json!(order);
            self.send_delta(chunk);
        }
        true
    }

    /// Take a chunk of a tool call's arguments as the model writes them. Readers can parse
    /// a call's streamed arguments only from their start, so a call streams only once its
    /// first chunk is seen, and that chunk, the first a reader gets of the call (its first
    /// after a reset, and the whole text a new subscriber starts from), carries the call's
    /// `tool_name`. The host names the tool on its first chunk; a call whose first chunk
    /// came without a name isn't streamed, and readers get it once it is stored.
    /// Arguments are shown as written: tag markers are a reply text's, not a call's.
    fn tool_input(&mut self, event: &Value, order: u64) {
        let live_id = event["live_id"]
            .as_str()
            .filter(|id| cortexkit_role_llm_runner::live::validate_live_id(id).is_ok());
        let (Some(key), Some(part), Some(call), Some(delta)) = (
            event["mid"].as_str().or(live_id),
            event["part"].as_str(),
            event["tool_call_id"].as_str(),
            event["delta"].as_str(),
        ) else {
            return;
        };
        let live = event["mid"].is_null();
        let slot = (key.to_owned(), PartKey::new(part));
        let mut chunk = match self.parts.get_mut(&slot) {
            Some(whole) if whole["tool_call_id"] == call && whole["tool_name"].is_string() => {
                if let Value::String(written) = &mut whole["delta"] {
                    written.push_str(delta);
                }
                with_delta(whole, delta, Some("tool_name"))
            }
            Some(_) => return,
            None => {
                let Some(name) = event["tool_name"].as_str().filter(|name| !name.is_empty()) else {
                    // Kept with no text, so the call's later chunks are known to have
                    // lost their start and are dropped too.
                    self.parts.insert(
                        slot,
                        json!({"type": "tool_input_delta", "tool_call_id": call, "delta": ""}),
                    );
                    return;
                };
                let mut whole = json!({"type": "tool_input_delta", "part": part,
                    "tool_call_id": call, "tool_name": name, "delta": delta});
                whole[if live { "live_id" } else { "mid" }] = json!(key);
                self.parts.insert(slot, whole.clone());
                self.active.insert(key.to_owned());
                whole
            }
        };
        if delta.is_empty() {
            return;
        }
        chunk["_order"] = json!(order);
        self.send_delta(chunk);
    }

    /// Move a message's live parts from its `live_id` to the `mid` it was stored under.
    /// A subscriber that asked for live ids already has those words and rekeys them on
    /// the `message_started` naming both; one that didn't gets them now, under `mid`.
    pub(super) fn rekey(&mut self, live_id: &str, mid: &str, order: u64) {
        if self.block_order {
            self.ordered_rekey(live_id, mid, order);
        }
        let mut moved: Vec<_> = self
            .parts
            .keys()
            .filter(|(key, _)| key == live_id)
            .cloned()
            .collect();
        moved.sort_by(|(_, a), (_, b)| a.1.cmp(&b.1));
        for (key, part) in moved {
            let Some(mut whole) = self.parts.remove(&(key.clone(), part.clone())) else {
                continue;
            };
            if let Some(object) = whole.as_object_mut() {
                object.remove("live_id");
                object.insert("mid".into(), json!(mid));
            }
            if whole["delta"].as_str().is_some_and(|text| !text.is_empty()) {
                let mut catch_up = whole.clone();
                catch_up["_plain"] = json!(true);
                catch_up["_order"] = json!(order);
                let _ = self.sender.send(catch_up);
            }
            self.parts.insert((mid.to_owned(), part.clone()), whole);
            if let Some(raw) = self.raw.remove(&(key, part.clone())) {
                self.raw.insert((mid.to_owned(), part), raw);
            }
        }
        if self.active.remove(live_id) {
            self.active.insert(mid.to_owned());
        }
    }

    /// A stored message's live parts are done: readers take its text from history.
    pub(super) fn finish(&mut self, mid: &str) {
        if self.ordered.pending.contains(mid) {
            self.active.remove(mid);
            return;
        }
        self.ordered.forget(mid);
        self.finish_legacy(mid);
    }

    /// Keep in mind that the words of reply `mid`, which was never stored, are still shown.
    fn note_withdrawn(&mut self, mid: &str) {
        let shown = self.parts.iter().find(|((shown, _), _)| shown == mid);
        if let Some((_, part)) = shown {
            self.withdrawn
                .insert(mid.to_owned(), part["mid"].is_string());
        }
    }

    fn finish_legacy(&mut self, mid: &str) {
        self.unread.remove(mid);
        self.active.remove(mid);
        self.parts.retain(|(message, _), _| message != mid);
        self.raw.retain(|(message, _), _| message != mid);
    }

    /// The host finished reply `mid`, but it isn't stored yet. Keep its words for readers that
    /// attach before it is. Another reply starts only once this one is stored, or never will
    /// be, so it ends the wait ([`Self::next_reply`]).
    fn finish_unread(&mut self, mid: &str) {
        if self.active.contains(mid) {
            self.unread.insert(mid.to_owned());
        }
    }

    /// Reply `mid` starts: drop what is left of finished ones.
    fn next_reply(&mut self, mid: &str) {
        for earlier in std::mem::take(&mut self.unread) {
            if earlier != mid {
                self.finish_legacy(&earlier);
            }
        }
    }

    /// Whether taking in this display frame can reset the display: a reset itself, or
    /// cleaned text that no longer extends what readers were shown ([`Self::show_as`]).
    /// Raw text and reasoning only ever grow, so only cleaned text can rewrite.
    fn may_reset(&self, event: &Value) -> bool {
        if event["type"] == "display_reset" {
            return true;
        }
        if self.cleaning == Cleaning::AsWritten || event["type"] != "text_delta" {
            return false;
        }
        let (Some(id), Some(part), Some(delta)) = (
            event["mid"].as_str().or(event["live_id"].as_str()),
            event["part"].as_str(),
            event["delta"].as_str(),
        ) else {
            return false;
        };
        let key = (id.to_owned(), PartKey::new(part));
        let mut raw = self.raw.get(&key).cloned().unwrap_or_default();
        raw.push_str(delta);
        let shown = self
            .parts
            .get(&key)
            .and_then(|whole| whole["delta"].as_str())
            .unwrap_or("");
        !showable(&raw, "text", self.cleaning).starts_with(shown)
    }

    /// Show a live part's text as the host now reports it, keyed by `mid` or, when
    /// `live`, by a `live_id`: readers get only what extends the text they were shown, or
    /// a reset and the whole text when it no longer extends it. An ordered frame carries
    /// its production order to the subscription's merge.
    fn show_as(
        &mut self,
        mid: &str,
        live: bool,
        id: &str,
        kind: &str,
        raw: String,
        order: Option<u64>,
    ) {
        let key = (mid.to_owned(), PartKey::new(id));
        let shown = showable(&raw, kind, self.cleaning);
        let before = self
            .parts
            .get(&key)
            .and_then(|whole| whole["delta"].as_str())
            .unwrap_or("");
        let suffix = shown.strip_prefix(before).map(str::to_owned);
        let rewrite = suffix.is_none();
        if rewrite {
            let mut reset = json!({"type":"display_reset"});
            if let Some(order) = order {
                reset["_order"] = json!(order);
            }
            let _ = self.sender.send(reset);
        }
        let delta = suffix.unwrap_or_else(|| shown.clone());
        let mut fields = serde_json::Map::new();
        fields.insert("type".into(), json!(format!("{kind}_delta")));
        fields.insert("message_id".into(), json!(""));
        fields.insert((if live { "live_id" } else { "mid" }).into(), json!(mid));
        fields.insert("part".into(), json!(id));
        fields.insert("delta".into(), json!(shown));
        let whole = Value::Object(fields);
        let mut chunk = with_delta(&whole, &delta, None);
        self.parts.insert(key.clone(), whole);
        self.raw.insert(key, raw);
        if !delta.is_empty() && !rewrite {
            if let Some(order) = order {
                chunk["_order"] = json!(order);
            }
            self.send_delta(chunk);
        } else if rewrite {
            if !delta.is_empty() {
                if let Some(order) = order {
                    chunk["_order"] = json!(order);
                }
                let _ = self.sender.send(chunk);
            }
            let frames = if self.block_order {
                self.ordered_replay(true, &self.ordered.pending)
            } else {
                Vec::new()
            };
            if !frames.is_empty() {
                self.send_ordered(self.ordered_reset_frame(), order);
                for frame in frames {
                    self.send_ordered(frame, order);
                }
            }
        }
    }
}

/// The live part `whole` with `delta` in place of its text, without its member `left_out`.
fn with_delta(whole: &Value, delta: &str, left_out: Option<&str>) -> Value {
    let members = whole.as_object().into_iter().flatten();
    members
        .filter(|(name, _)| Some(name.as_str()) != left_out)
        .map(|(name, value)| match name.as_str() {
            "delta" => (name.clone(), json!(delta)),
            _ => (name.clone(), value.clone()),
        })
        .collect()
}

/// How a session's live model text is cleaned of tag markers: as the stored reply will be.
fn cleans_model_text(members: &IntakeMembers, tags_moved: bool) -> Cleaning {
    let replies = super::replies_of(
        members.render_tags.unwrap_or(false) && !tags_moved,
        members.compaction.is_some(),
        members.frozen.as_deref().unwrap_or(&Map::new()),
        members.signs_after,
    );
    replies.newest()
}

/// The members of a session record live-text intake needs. A host streams a reply as
/// many small batches, each taken under the session lock, so decoding the whole record
/// (a head's holds its plan, hundreds of kilobytes) for each one would stretch every
/// batch's hold by the size of the plan. Members absent from the record read as null,
/// hence the options.
#[derive(serde::Deserialize)]
struct IntakeMembers {
    lineage: String,
    harness: String,
    expired_at: Option<u64>,
    render_tags: Option<bool>,
    compaction: Option<serde::de::IgnoredAny>,
    frozen: Option<super::Shared<Map<String, Value>>>,
    project_root: String,
    /// The host session id, which decides whether the session moved here without its
    /// tag ledger ([`Runner::tags_moved`]).
    native_id: Option<String>,
    excluded_message_ids: Option<std::collections::BTreeSet<String>>,
    signs_after: Option<u64>,
}

impl IntakeMembers {
    const PATHS: &'static [&'static str] = &[
        "$.lineage",
        "$.harness",
        "$.expired_at",
        "$.render_tags",
        "$.compaction",
        "$.frozen",
        "$.project_root",
        "$.host.native_id",
        "$.excluded_message_ids",
        "$.signs_after",
    ];
}

/// How many trailing characters, from a `§` to the end of the text, may still be a tag
/// marker the model is writing (`§123§`, or a run of digits after a `§`). Sixteen holds
/// a marker with a number of up to fourteen digits, far past any tag a session reaches,
/// while a lone `§` in ordinary text holds back at most that many characters.
const OPEN_MARKER_CHARS: usize = 16;

/// The text readers may see of a live part. A text part's text is cleaned of tag
/// markers by the contract's rule, as the transcript cleans it, when the session
/// renders tags; any other part (reasoning) is shown as written.
/// A short tail from the last `§`, with no whitespace in it, is held back: later text
/// could still make it a marker, and showing it would put a marker on the screen that
/// the stored message never shows.
fn showable(raw: &str, kind: &str, cleaning: Cleaning) -> String {
    if cleaning == Cleaning::AsWritten || kind != "text" {
        return raw.to_owned();
    }
    let settled = match raw.rfind('§') {
        Some(at)
            if raw[at..].chars().count() <= OPEN_MARKER_CHARS
                && !raw[at..].contains(char::is_whitespace) =>
        {
            &raw[..at]
        }
        _ => raw,
    };
    cleaning.clean(settled)
}

fn message_control(tx: &mut store::Tx<'_>, event: Value) {
    tx.event(json!({"event":event}));
}

/// The control events of a message OpenCode 2 stored, all at once. OpenCode 2's messages
/// reach the runner only once finished (`opencode2::driver`), so the message starts (unless
/// its reply already started live, as its text streamed), each
/// of its tool calls starts and finishes with the times OpenCode 2 recorded on the call
/// (`ran` and `completed`), and the message finishes with its id, its ordinal once
/// assigned and its role (runner contract `live_events`). A call OpenCode 2 left neither completed nor failed was cut off, so it
/// finishes `interrupted`. A call whose start went out while it ran (`record_canonical`)
/// doesn't start again, and one a run's end already finished doesn't finish again.
/// A call that didn't complete in a run a caller stopped (`run.cancel`, `session.stop_all`
/// or an interrupting send, all of which mark the run `cancel_requested`) finishes
/// `cancelled`, as the contract's live outcome names a call stopped because a caller
/// asked; OpenCode 2's own text for the stopped call says nothing the runner relies on.
/// `owner` is the run the message belongs to, when the runner knows it.
/// Moved-file history is served by reads, not replayed as live activity: a
/// `historical` batch publishes nothing from this lifecycle path.
pub(super) fn record_stored_opencode2(
    tx: &mut store::Tx<'_>,
    message: &Value,
    owner: Option<&str>,
    order: Option<u64>,
    historical: bool,
) -> rusqlite::Result<()> {
    if historical {
        return Ok(());
    }
    // Its live text went out under earlier orders, so readers get it before these.
    let message_control = |tx: &mut store::Tx<'_>, event: Value| match order {
        Some(order) => tx.event(json!({"event": event, "_order": order})),
        None => message_control(tx, event),
    };
    let Some(mid) = message["id"].as_str() else {
        return Ok(());
    };
    if tx.source_retired(mid)? {
        return Ok(());
    }
    // A reply whose text streamed live already started then (`opencode2::driver`). A
    // message of a history the runner takes in has nothing recorded, and then the state,
    // which grows with the replies stored before it, is neither copied nor written.
    let (_, state) = tx.transport_shared()?;
    let mut state = if state["canonical_controls"][mid].is_null() && !call_times::any_waits(&state)
    {
        json!({})
    } else {
        std::rc::Rc::unwrap_or_clone(state)
    };
    let live = state["canonical_controls"]
        .as_object_mut()
        .and_then(|controls| controls.remove(mid));
    let mut changed = live.is_some();
    if live
        .as_ref()
        .is_none_or(|recorded| recorded["started"] != true)
    {
        message_control(tx, json!({"type":"message_started","mid":mid}));
    }
    for item in message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item["type"] == "tool")
    {
        let Some(call) = item["id"].as_str() else {
            continue;
        };
        let recorded = live.as_ref().map(|recorded| &recorded["tools"][call]);
        let key = super::call_identity::opencode2_key(message, item);
        // A stored answer also ends a call that was refused before dispatch.
        if let Some(key) = &key {
            changed |= call_times::release(tx, &mut state, key)?;
        }
        // The same times the call's tool time on `session.read` and its display row carry.
        let (ran, completed) = super::read::opencode2_tool_times(item);
        if recorded.is_none_or(|recorded| recorded["started"] != true) {
            let mut started = json!({"type":"tool_started","mid":mid,"tool_call_id":call});
            if let Some(at) = ran {
                started["started_at"] = json!(at);
            }
            if let Some(key) = &key {
                started["call_key"] = json!(key);
            }
            message_control(tx, started);
        }
        if recorded.is_some_and(|recorded| recorded["finished"] == true) {
            continue;
        }
        // The call's run: the one its start was kept under while it ran, else the
        // message's own.
        let run = recorded
            .and_then(|recorded| recorded["run_id"].as_str())
            .or(owner);
        let stopped = opencode2_run_stopped(tx, run)?;
        let outcome = match item["state"]["status"].as_str() {
            Some("completed") => "ok",
            _ if stopped => "cancelled",
            Some("error") => "error",
            _ => "interrupted",
        };
        // `output_bytes` measures the text the display row stores, including a failure's
        // saved message. Successful text blocks have no separator in their stored content.
        let state = &item["state"];
        let output_bytes = if state["status"] == "error" {
            let error = &state["error"];
            error["message"]
                .as_str()
                .or_else(|| error.as_str())
                .map_or_else(|| error.to_string().len(), str::len) as u64
        } else {
            state["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|block| block["type"] == "text")
                .filter_map(|block| block["text"].as_str())
                .map(|text| text.len() as u64)
                .sum()
        };
        let mut finished = json!({"type":"tool_finished","mid":mid,"tool_call_id":call,
            "outcome":outcome,"output_bytes":output_bytes});
        if let Some(at) = completed {
            finished["finished_at"] = json!(at);
        }
        if let Some(key) = &key {
            finished["call_key"] = json!(key);
            // The host stores a refusal like any other tool error, so only the runner's own
            // record tells that the call was never sent.
            if outcome == "error" {
                if let Some(Dispatched::Refused(why)) = tx.dispatch_or_refusal(key)? {
                    super::cut_steps::annotate_finish(&mut finished, &why);
                }
            }
        }
        message_control(tx, finished);
    }
    if changed {
        tx.put_transport(&state)?;
    }
    let assigned = tx.message_assignment(mid)?;
    let mut finished = json!({"event":{"type":"message_finished","mid":mid},"runner_event":"message",
        "mid":mid,"ordinal":assigned.map(|a| a.ordinal),
        "role":crate::runner::store::entry_codec::opencode2::model_role(message)});
    if let Some(order) = order {
        finished["_order"] = json!(order);
    }
    tx.event(finished);
    Ok(())
}

fn opencode2_run_stopped(tx: &store::Tx<'_>, run: Option<&str>) -> rusqlite::Result<bool> {
    let run = run
        .map(|id| tx.run_state::<RunRecord>(id))
        .transpose()?
        .flatten();
    Ok(run.is_some_and(|run| run.cancel_requested || run.state == "cancelled"))
}

/// The members of a session record a subscription page needs. Decoding only these lets
/// serde skip the rest of the record (a head's record holds its whole plan, hundreds of
/// kilobytes) without building it, and a page is read on every change to the session.
#[derive(serde::Deserialize)]
struct SessionGlance {
    lineage: String,
    #[serde(default)]
    history_version: u64,
    #[serde(default)]
    expired_at: Option<u64>,
    #[serde(default)]
    harness: String,
    /// The session identities and imported calls used to serve tool keys and find each
    /// call's recorded schema pin (`call_identity::CallKeys`).
    #[serde(default)]
    session: String,
    #[serde(default)]
    imported_calls: Vec<super::call_identity::ImportedCalls>,
    /// [`SessionRecord::changed_messages`].
    #[serde(default)]
    changed_messages: bool,
    content: Option<store::harness_content::ContentLocator>,
    #[serde(default)]
    baseline: ToolNameBasis,
}

#[derive(Default, serde::Deserialize)]
struct ToolNameBasis {
    #[serde(default)]
    tool_names: Vec<String>,
}

/// A tool start needs the lineage and the applied definitions, not the full session record.
#[derive(serde::Deserialize)]
struct OpenCodeToolSession {
    lineage: String,
    launch: OpenCodeToolLaunch,
    #[serde(default)]
    frozen: Shared<Map<String, Value>>,
}

#[derive(serde::Deserialize)]
struct OpenCodeToolLaunch {
    #[serde(default)]
    no_tools: bool,
}

impl OpenCodeToolSession {
    fn offers(&self, name: &str) -> bool {
        !self.launch.no_tools
            && self
                .frozen
                .get(super::session_change::HOST_TOOLS)
                .and_then(Value::as_array)
                .is_some_and(|tools| tools.iter().any(|tool| tool["name"] == name))
    }
}

/// One tool event's call name, input and call key ([`tool_sources`]). `None` for a call
/// whose message no longer holds it.
type ToolSource = Option<(String, Value, Option<String>, CallOrder)>;

/// The order of a call's block as storage gives it, for `tool_started`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CallOrder {
    Known(u32),
    /// Storage won the race with display. A live order is not a stored seal.
    Pending,
    /// The call's message is stored with no orders: it could not be given orders that
    /// agree with what was announced, so its reads carry no `part_orders` either.
    Unordered,
    /// Not from storage: the message isn't stored, or wasn't when the page was read.
    Unknown,
}

/// The calls of a page's tool events, by `(mid, tool_call_id)`.
type ToolSources = HashMap<(String, String), ToolSource>;
type IndexedTools = (
    ToolSources,
    BTreeMap<String, block_order::OrderRow>,
    block_order::PendingDisplays,
);

/// The `(mid, tool_call_id)` of each tool event in `events` that needs its call's name,
/// input and call key ([`tool_sources`]).
fn wanted_tools(events: &[(Cursor, Value)]) -> Vec<(&str, &str)> {
    events
        .iter()
        .map(|(_, event)| &event["event"])
        .filter(|event| {
            event["type"] == "tool_started"
                || (event["type"] == "tool_finished" && event.get("call_key").is_none())
        })
        .filter_map(|event| Some((event["mid"].as_str()?, event["tool_call_id"].as_str()?)))
        .collect()
}

/// What a subscription page read before the calls of its tool events are read: its
/// events, and the harness of the session they belong to.
struct EventPage {
    events: Vec<(Cursor, Value)>,
    harness: String,
    keys: super::call_identity::CallKeys,
    changed_messages: bool,
    names: super::model_names::ModelNames,
    /// As many events as a page holds, so there can be more already.
    full: bool,
}

/// The first half of reading the calls of the tool events in `events` ([`tool_sources`]),
/// inside the store's transaction: the sources of calls not stored yet, from their live
/// records, and the index rows of the stored messages holding the others, whose bodies
/// the caller reads from the harness after the transaction.
fn tool_index(
    tx: &store::Tx<'_>,
    lineage: &str,
    events: &[(Cursor, Value)],
    ordered: bool,
) -> rusqlite::Result<(IndexedTools, Vec<store::entries::Entry>)> {
    let wanted = wanted_tools(events);
    let mut live = HashMap::new();
    let mut stored = Vec::new();
    let mut holes = BTreeMap::new();
    for &(mid, call) in &wanted {
        if tx.message_assignment(mid)?.is_some() {
            if !stored.contains(&mid) {
                stored.push(mid);
                if ordered {
                    if let Some(row) = tx.block_order_row(mid)? {
                        holes.insert(mid.to_owned(), row);
                    }
                }
            }
        } else {
            let found = tx
                .live_tool(mid, call)?
                .map(|call| (call.name, call.args, call.call_key, CallOrder::Unknown));
            live.insert((mid.to_owned(), call.to_owned()), found);
        }
    }
    let entries = if stored.is_empty() {
        Vec::new()
    } else {
        tx.entry_indexes_by_mid(lineage, &stored)?
    };
    let pending = if ordered && !entries.is_empty() {
        tx.pending_displays()?
    } else {
        Default::default()
    };
    Ok(((live, holes, pending), entries))
}

/// Each tool event's name, input and call key, by `(mid, tool_call_id)`, for the tool
/// events in `events` a subscriber needs them for: `live` for calls not stored yet, from
/// their live records, and for stored calls from `stored`, the messages holding them,
/// read with their bodies in one call to the harness.
fn tool_sources(
    harness: &str,
    events: &[(Cursor, Value)],
    (mut live, holes, pending): IndexedTools,
    stored: Vec<store::entries::Entry>,
    ordered: bool,
) -> Result<ToolSources, Error> {
    if stored.is_empty() {
        return Ok(live);
    }
    let codec = store::entry_codec::for_harness(harness)?;
    let messages: HashMap<String, Value> = stored
        .into_iter()
        .map(|entry| serde_json::from_str(&entry.raw).map(|message| (entry.mid, message)))
        .collect::<Result<_, _>>()?;
    let mut orders = HashMap::new();
    let mut unordered = std::collections::HashSet::new();
    if ordered {
        for (mid, message) in &messages {
            if pending.contains_key(mid) {
                continue;
            }
            let parts = super::block_order::stored(codec.profile(), message)?;
            let Some(positions) = super::block_order::resolve(holes.get(mid), &parts).0 else {
                unordered.insert(mid.as_str());
                continue;
            };
            for ((_, part), order) in parts.into_iter().zip(positions) {
                if let Some(call) = part.call.filter(|_| part.kind == block_kinds::TOOL_CALL) {
                    orders.insert((mid.as_str(), call), order);
                }
            }
        }
    }
    for (mid, call) in wanted_tools(events) {
        if let Some(message) = messages.get(mid) {
            let source = codec.tool_call(message, call).map(|found| {
                let order = match orders.get(&(mid, call.to_owned())) {
                    Some(order) => CallOrder::Known(*order),
                    None if pending.contains_key(mid) => CallOrder::Pending,
                    None if unordered.contains(mid) => CallOrder::Unordered,
                    None => CallOrder::Unknown,
                };
                (found.name, found.input, found.call_key, order)
            });
            live.insert((mid.to_owned(), call.to_owned()), source);
        }
    }
    Ok(live)
}

/// Record one canonical control frame (`{kind: "control", event}`) from a host extension
/// that reports its own message and tool lifecycle, as Pi's does, or from OpenCode 2's
/// driver, which reports a reply's start and each of its calls' start while the reply is
/// written.
/// Each control goes out once per message and call, however often the extension replays
/// it after a reconnect. The extension's own run frames are dropped, since the runner
/// starts and ends runs.
///
/// This lifecycle is kept in `canonical_controls`. An entry there never holds the
/// session off a run boundary: the stored entries, not these hints, decide when a run is
/// over. A run's end clears it, except an OpenCode 2 message one of whose calls started
/// here: that entry stays until the message is stored.
///
/// Each control is written with `order`, its place among the live text frames, so a
/// subscription merges the two lanes in the order the extension sent them.
fn record_canonical(
    tx: &mut store::Tx<'_>,
    harness: &str,
    event: &Value,
    role: Option<&str>,
    order: u64,
) -> rusqlite::Result<()> {
    let control = |tx: &mut store::Tx<'_>, event: Value| {
        tx.event(json!({"event": event, "_order": order}));
    };
    let kind = event["type"].as_str().unwrap_or("");
    let Some(mid) = event["mid"].as_str() else {
        return Ok(());
    };
    if !matches!(
        kind,
        "message_started" | "message_finished" | "tool_started" | "tool_finished"
    ) || tx.source_retired(mid)?
    {
        return Ok(());
    }
    // A start sent while the message streams (OpenCode 2's) that reaches the runner after
    // the message was stored is late: storing it already started and finished it.
    if event["unless_stored"] == true && tx.message_assignment(mid)?.is_some() {
        return Ok(());
    }
    let (_, mut state) = tx.transport()?;
    if !state["canonical_controls"].is_object() {
        state["canonical_controls"] = json!({});
    }
    let recorded = &mut state["canonical_controls"][mid];
    if !recorded.is_object() {
        *recorded = json!({"tools": {}});
    }
    if untold_calls::holds(recorded, event) && tx.message_assignment(mid)?.is_none() {
        untold_calls::hold(recorded, event, order);
        tx.put_transport(&state)?;
        return Ok(());
    }
    match kind {
        "message_started" if recorded["started"] != true => {
            // The message's live text went out under this `live_id` before Pi stored it:
            // naming both lets a reader move those words to the stored message.
            let mut started = json!({"type":"message_started","mid":mid});
            if let Some(live_id) = canonical_live_id(event) {
                started["live_id"] = json!(live_id);
                tx.keep_live_id(mid, live_id)?;
            }
            // A reader acting on a message's start reads its row by `mid`.
            // - A user or custom message's row carries the sender of the send that stored
            //   it (runner contract `message_senders`). On Pi that sender is bound when the
            //   extension reports the delivery landed, which can come after Pi stored the
            //   message: hold the start until the runner has stored the message and knows
            //   its sender, or knows no send is waiting.
            // - Pi's extension reports any other message's start and finish (a reply, say)
            //   before the batch that stores it, so that a run never ends ahead of its
            //   reply. Sent at once, the finish would name no ordinal, and a reader reading
            //   history from the message would find no row yet: hold both until the write
            //   that stores the message.
            // - A message whose event names the run it must follow (`after_run`) waits until
            //   that run has started.
            let after_run = match event["after_run"].as_str() {
                Some(run) if run_start_in(tx, run)? != RunStart::Started => Some(run),
                _ => None,
            };
            let hold = if matches!(role, Some("user" | "custom")) {
                (after_run.is_some() || !sender_settled(tx, mid)?).then_some(false)
            } else {
                (after_run.is_some() || harness == "pi" && tx.message_assignment(mid)?.is_none())
                    .then_some(true)
            };
            match hold {
                Some(stored_only) => {
                    recorded["held"] = json!({"event": started, "order": order});
                    if stored_only {
                        recorded["held"]["stored_only"] = json!(true);
                    }
                    if let Some(run) = after_run {
                        recorded["held"]["after_run"] = json!(run);
                    }
                }
                None => control(tx, started),
            }
            recorded["started"] = json!(true);
        }
        "message_finished" if recorded["finished"] != true => {
            if recorded["held"].is_object() {
                recorded["held"]["finish_order"] = json!(order);
            } else {
                canonical_finished(tx, mid, order)?;
            }
            recorded["finished"] = json!(true);
        }
        "tool_started" | "tool_finished" => {
            let Some(call) = event["tool_call_id"].as_str() else {
                return Ok(());
            };
            // A call reported running has been handed to execution, so it has its key.
            // On Pi: the session, the assistant entry holding it and its call id
            // (`call_identity::CallKeys::pi`). On OpenCode 2: the message holding it and its
            // call id (`call_identity::opencode2_key`). Two more facts are added when the
            // event is served, because they come from the call's dispatch record:
            // `schema_pin`, the digest of the tool definition the call was dispatched
            // against, and, only on a call a moved session imported, `call_carrier`, naming
            // the runner whose key the call keeps. On Antigravity: the step holding it and
            // its call id, as its display row and attribution key it.
            let opencode2 = harness == crate::runner::host::OPENCODE2;
            let pi = harness == crate::runner::host::PI;
            let antigravity = harness == crate::runner::host::ANTIGRAVITY;
            let call_key = if call.is_empty() {
                None
            } else if pi {
                let session = tx
                    .session::<SessionRecord>()?
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                let keys = super::call_identity::CallKeys::of(&session);
                Some(
                    keys.pi_named(&super::call_identity::index_of(tx), mid, call)?
                        .key,
                )
            } else if antigravity {
                let keys = super::call_identity::CallKeys::new(
                    String::new(),
                    Vec::new(),
                    tx.content_locator()?.as_ref(),
                );
                Some(keys.step_call(tx, mid, call)?.key)
            } else if opencode2 {
                Some(format!("{mid}/{call}"))
            } else {
                None
            };
            let position = recorded["tools"].as_object().map_or(0, |tools| tools.len()) as u32;
            let mut dispatch_start = None;
            let mut finish = None;
            let tool = &mut recorded["tools"][call];
            if !tool.is_object() {
                *tool = json!({});
            }
            if tool["started"] != true {
                // The call's name and arguments go to the unfinished-call table, as for
                // OpenCode; a reader takes them from there until the message is stored.
                let owner = tx
                    .live_runs::<RunRecord>()?
                    .into_iter()
                    .rev()
                    .find(|run| run.state == "active");
                let mut kept = false;
                let mut plan_tool = false;
                if antigravity {
                    // Antigravity reports a call once the step holding it is stored, so
                    // a reader takes its name and arguments from that step. The host says
                    // whether the module's lane runs the call (a plan tool): its start then
                    // waits for the lane's dispatch, which records its time and pin.
                    plan_tool = event["plan_tool"] == true;
                    if let Some(owner) = &owner {
                        tool["run_id"] = json!(owner.run_id);
                    }
                }
                if let (Some(owner), Some(name)) = (owner, event["name"].as_str()) {
                    let input = event["arguments"]
                        .as_str()
                        .and_then(|text| serde_json::from_str(text).ok())
                        .unwrap_or_else(|| event["arguments"].clone());
                    let (lineage, name) = if opencode2 {
                        let session = tx
                            .session::<OpenCodeToolSession>()?
                            .ok_or(rusqlite::Error::InvalidQuery)?;
                        let definitions = session
                            .frozen
                            .get(super::session_change::HOST_TOOLS)
                            .unwrap_or(&Value::Null);
                        let names = super::model_names::ModelNames::from_tools(definitions);
                        let name = names.plan_name(name);
                        plan_tool = session.offers(name);
                        (session.lineage, name.to_owned())
                    } else {
                        let session = tx
                            .session::<SessionGlance>()?
                            .ok_or(rusqlite::Error::InvalidQuery)?;
                        let names = super::model_names::ModelNames::from_names(
                            &session.baseline.tool_names,
                        );
                        (session.lineage, names.plan_name(name).to_owned())
                    };
                    let ordinal = tx.entry_catalog(&lineage)?.end;
                    let mut source = cortexkit_role_llm_runner::tool_calls::RunToolCall::new(
                        call,
                        name,
                        input,
                        "indeterminate",
                        ordinal,
                    )
                    .with_position(position);
                    if opencode2 {
                        source.call_key = call_key.clone();
                    }
                    // A Pi tool control can reach the runner after it indexes the
                    // reply. That reply already holds the call; another journal
                    // read might never revisit it to clear a new live row.
                    if !pi || tx.message_assignment(mid)?.is_none() {
                        tx.put_live_call(&owner.run_id, mid, &source)?;
                        kept = true;
                    }
                    tool["run_id"] = json!(owner.run_id);
                }
                if opencode2 {
                    // A subscriber serving a call's start reads its name and arguments
                    // from the unfinished-call table until the message is stored, and
                    // ends its stream with a gap when it finds none there. An OpenCode 2
                    // call that couldn't be kept there (no run is active) starts once
                    // its message is stored instead, as every OpenCode 2 call once did.
                    if !kept {
                        return Ok(());
                    }
                    // A run's end forgets the lifecycles it leaves open, but this one
                    // stays until the message is stored (`record_stored_opencode2`), so
                    // storing it neither starts nor finishes the call a second time.
                    recorded["until_stored"] = json!(true);
                }
                let tool = &mut recorded["tools"][call];
                let mut started = json!({"type":"tool_started","mid":mid,"tool_call_id":call});
                if let Some(key) = &call_key {
                    started["call_key"] = json!(key);
                }
                // OpenCode's driver sends the native time, even if dispatch is later.
                if let Some(at) = event["started_at"]
                    .as_u64()
                    .filter(|_| !pi || call_key.is_none())
                {
                    started["started_at"] = json!(at);
                }
                if (pi || plan_tool) && call_key.is_some() {
                    dispatch_start = Some((started, tool["run_id"].as_str().map(str::to_owned)));
                } else {
                    control(tx, started);
                }
                tool["started"] = json!(true);
            }
            let tool = &mut recorded["tools"][call];
            if kind == "tool_finished" && tool["finished"] != true {
                let mut outcome = event["outcome"]
                    .as_str()
                    .filter(|outcome| {
                        matches!(
                            *outcome,
                            "ok" | "error" | "cancelled" | "interrupted" | "denied"
                        )
                    })
                    .unwrap_or("error");
                if opencode2
                    && outcome == "error"
                    && opencode2_run_stopped(tx, tool["run_id"].as_str())?
                {
                    outcome = "cancelled";
                }
                let mut finished = json!({"type":"tool_finished","mid":mid,"tool_call_id":call,
                    "outcome":outcome,"output_bytes":event["output_bytes"].as_u64().unwrap_or(0)});
                if let Some(key) = &call_key {
                    finished["call_key"] = json!(key);
                }
                if (pi || opencode2 || antigravity) && call_key.is_some() {
                    finish = Some(finished);
                } else {
                    control(tx, finished);
                }
                tool["finished"] = json!(true);
            }
            if let Some((started, run)) = dispatch_start {
                if opencode2 {
                    let run = run.as_deref().ok_or(rusqlite::Error::InvalidQuery)?;
                    call_times::opencode2_start(tx, &mut state, started, order, run)?;
                } else {
                    call_times::start(tx, &mut state, started, Some(order), run.as_deref())?;
                }
            }
            if let (Some(key), Some(mut finished)) = (call_key.as_deref(), finish) {
                let times = call_times::recorded(tx, key)?;
                if let Some(why) = &times.refused {
                    super::cut_steps::annotate_finish(&mut finished, why);
                } else if pi && finished["outcome"] == "error" && times.dispatched_at.is_none() {
                    let recorded = tx.cut_cause_of(mid, call)?;
                    let cause = match recorded.as_deref() {
                        Some(cause) => Some(cause),
                        None => super::cut_steps::early_batch_error(
                            tx,
                            store::entry_codec::for_harness(harness)?,
                            mid,
                            call,
                            state["canonical_controls"][mid]["tools"][call]["run_id"].as_str(),
                        )?,
                    };
                    if let Some(cause) = cause {
                        super::cut_steps::annotate_finish(&mut finished, cause);
                    }
                }
                call_times::release(tx, &mut state, key)?;
                let at = times.answered_at.or_else(|| {
                    if opencode2 {
                        event["finished_at"].as_u64()
                    } else {
                        None
                    }
                });
                if let Some(at) = at {
                    finished["finished_at"] = json!(at);
                }
                call_times::tell(tx, &mut state, json!({"event": finished, "_order": order}));
            }
        }
        _ => {}
    }
    tx.put_transport(&state)?;
    Ok(())
}

fn canonical_finished(tx: &mut store::Tx<'_>, mid: &str, order: u64) -> rusqlite::Result<()> {
    let assigned = tx.message_assignment(mid)?;
    tx.event(
        json!({"event":{"type":"message_finished","mid":mid},"runner_event":"message",
        "mid":mid,"ordinal":assigned.map(|a| a.ordinal),"_order":order}),
    );
    Ok(())
}

/// Whether a user message's display row has its final sender: the runner has stored
/// the message, and either a send is bound to it or no handed delivery is waiting for
/// its binding (so the message came from no send, such as a person typing in the host).
fn sender_settled(tx: &mut store::Tx<'_>, mid: &str) -> rusqlite::Result<bool> {
    Ok(tx.message_assignment(mid)?.is_some()
        && (tx.message_send_facts(mid)?.sender.is_some() || !tx.delivery_awaiting_binding()?))
}

/// Send each held message start that may go out now, with its finish if that arrived
/// meanwhile: a user message's once its sender is known ([`sender_settled`]), any other
/// message's once it is stored, and one that must follow its run's start (`after_run`) once
/// that is stored too; it is dropped if the run ended without starting. Runs after the
/// runner stores entries, after a delivery is bound to its message, and, on Antigravity,
/// right after a run's start. A user message's start stays held while a delivery handed to
/// the host is still waiting to be matched to the message it wrote.
pub(super) fn release_held_starts(tx: &mut store::Tx<'_>) -> rusqlite::Result<bool> {
    let (_, state) = tx.transport_shared()?;
    let held: Vec<String> = state["canonical_controls"]
        .as_object()
        .map(|controls| {
            controls
                .iter()
                .filter(|(_, recorded)| recorded["held"].is_object())
                .map(|(mid, _)| mid.clone())
                .collect()
        })
        .unwrap_or_default();
    let untold = untold_calls::stored(tx, &state)?;
    if held.is_empty() {
        return untold_calls::release(tx, untold);
    }
    let mut state = std::rc::Rc::unwrap_or_clone(state);
    let mut changed = false;
    for mid in held {
        let after_run = state["canonical_controls"][&mid]["held"]["after_run"]
            .as_str()
            .map(str::to_owned);
        if let Some(run) = after_run {
            match run_start_in(tx, &run)? {
                RunStart::Pending => continue,
                RunStart::Started => (),
                RunStart::Never => {
                    if let Some(recorded) = state["canonical_controls"][&mid].as_object_mut() {
                        recorded.remove("held");
                    }
                    changed = true;
                    continue;
                }
            }
        }
        let ready = if state["canonical_controls"][&mid]["held"]["stored_only"] == true {
            tx.message_assignment(&mid)?.is_some()
        } else {
            sender_settled(tx, &mid)?
        };
        if !ready {
            continue;
        }
        release_held(tx, &mut state, &mid)?;
        changed = true;
    }
    if changed {
        tx.put_transport(&state)?;
    }
    Ok(untold_calls::release(tx, untold)? || changed)
}

/// Send `mid`'s held start, with its finish and its calls' events if those arrived meanwhile,
/// and forget it.
fn release_held(tx: &mut store::Tx<'_>, state: &mut Value, mid: &str) -> rusqlite::Result<()> {
    let mut held = state["canonical_controls"][mid]["held"].take();
    let order = held["order"].as_u64().unwrap_or(0);
    tx.event(json!({"event": held["event"], "_order": order}));
    if let Some(finish) = held["finish_order"].as_u64() {
        canonical_finished(tx, mid, finish)?;
    }
    call_times::tell_waiting(tx, &mut held);
    if let Some(recorded) = state["canonical_controls"][mid].as_object_mut() {
        recorded.remove("held");
    }
    Ok(())
}

/// A canonical `message_started`'s `live_id`, when it names a well-formed one.
fn canonical_live_id(event: &Value) -> Option<&str> {
    event["live_id"]
        .as_str()
        .filter(|id| cortexkit_role_llm_runner::live::validate_live_id(id).is_ok())
}

/// What a stored entry of a Claude Code session (an `anthropic-messages` body, `{role,
/// content}`, which names no id, run or time) needs beside its body to have its
/// lifecycle recorded ([`record_anthropic`]).
pub(super) struct AnthropicEntry<'a> {
    /// The id the entry is stored under: its provider message id, or its content hash.
    pub mid: &'a str,
    /// The run that owns it.
    pub owner: Option<&'a str>,
    /// Its place among the session's live frames ([`DisplayState::next_order`]): taken
    /// when it was stored, so the words its answer streamed go out ahead of it.
    pub order: Option<u64>,
    /// The facts Claude Code's rows give for it: its calls' start and finish times, and
    /// a result row's permission decision.
    pub facts: Option<&'a crate::bridge::shim_v4::StepFacts>,
}

/// The calls of Claude Code answers stored and started, whose results aren't stored yet:
/// by `tool_use` id, each call's key, the answer holding it and its run.
const ANTHROPIC_CALLS: &str = "anthropic_calls";
/// Live message ids that showed words or blocks during the current run
/// ([`Runner::record_display_active`]).
const DISPLAY_ACTIVE: &str = "display_active";

/// Record the lifecycle of a Claude Code entry the runner just stored, keyed by the
/// entry's id, since its body names none. Claude Code runs an answer's calls before it
/// writes the answer, and the host can store the answer while the calls run
/// (`claude_code::host`). The tool lane, not the journal, records the dispatch and answer
/// times. If the assistant row arrives before a plan tool dispatches, its start waits:
///
/// - a user message holding call results first finishes the calls it answers
///   (`tool_finished`): what became of each call, from its record while one is kept,
///   else from the result Claude Code stored ([`super::tool_calls::anthropic_outcome`]);
/// - then the message starts (`message_started`);
/// - an answer's calls start, keyed `<message id>/<tool_use id>` (`tool_started`);
/// - and the message finishes (`message_finished`), with its number and role.
///
/// An entry stored for a run that already ended, its end published (a run a module
/// shutdown sealed, or one sealed at the next start after a crash, whose rows a later
/// module took in), is served on reads but publishes nothing: no event of a run follows
/// its end.
pub(super) fn record_anthropic(
    tx: &mut store::Tx<'_>,
    message: &Value,
    entry: &AnthropicEntry<'_>,
) -> rusqlite::Result<()> {
    let mid = entry.mid;
    if tx.source_retired(mid)? {
        return Ok(());
    }
    let run = entry
        .owner
        .map(|owner| tx.run_state::<RunRecord>(owner))
        .transpose()?
        .flatten();
    let ended = run.as_ref().is_some_and(RunRecord::terminal);
    let control = |tx: &mut store::Tx<'_>, event: Value| {
        let mut control = json!({"event": event});
        if let Some(order) = entry.order {
            control["_order"] = json!(order);
        }
        tx.event(control);
    };
    let facts = |call: &str| {
        entry
            .facts
            .and_then(|facts| facts.tool_calls.iter().find(|facts| facts.call_id == call))
    };
    let blocks = message["content"].as_array().cloned().unwrap_or_default();
    let (_, mut state) = tx.transport()?;
    let mut changed = false;
    if message["role"] == "user" {
        for block in blocks.iter().filter(|block| block["type"] == "tool_result") {
            let Some(id) = block["tool_use_id"].as_str() else {
                continue;
            };
            let Some(call) = state
                .get_mut(ANTHROPIC_CALLS)
                .and_then(Value::as_object_mut)
                .and_then(|calls| calls.remove(id))
            else {
                continue;
            };
            changed = true;
            if ended {
                continue;
            }
            let key = call["key"].as_str().unwrap_or_default();
            call_times::release(tx, &mut state, key)?;
            let record = tx.tool_call_record(key)?;
            let facts = facts(id);
            let (outcome, output_bytes) = anthropic_live_outcome(
                record.as_ref(),
                block,
                facts.and_then(|facts| facts.permission_decision.as_ref()),
                run.as_ref(),
            );
            let mut finished = json!({"type": "tool_finished", "mid": call["mid"],
                "tool_call_id": id, "outcome": outcome, "output_bytes": output_bytes,
                "call_key": key});
            if let Some(why) = record.as_ref().and_then(|record| record.refused()) {
                super::cut_steps::annotate_finish(&mut finished, why);
            }
            if let Some(at) = tx.call_times(key)?.answered_at {
                finished["finished_at"] = json!(at);
            }
            control(tx, finished);
        }
    }
    if !ended {
        control(tx, json!({"type": "message_started", "mid": mid}));
        if message["role"] == "assistant" {
            let plan = if entry.owner.is_some() && blocks.iter().any(|b| b["type"] == "tool_use") {
                tx.session::<SessionRecord>()?.map(|session| session.frozen)
            } else {
                None
            };
            let definitions = plan
                .as_ref()
                .and_then(|frozen| frozen.get(super::session_change::HOST_TOOLS))
                .unwrap_or(&Value::Null);
            let names = super::model_names::ModelNames::from_tools(definitions);
            for block in blocks.iter().filter(|block| block["type"] == "tool_use") {
                let Some(id) = block["id"].as_str() else {
                    continue;
                };
                let key = format!("{mid}/{id}");
                let started = json!({"type": "tool_started", "mid": mid,
                    "tool_call_id": id, "call_key": key});
                let lane_tool = block["name"].as_str().is_some_and(|name| {
                    let name = names.plan_name(super::output_refs::claude_code_tool_name(name));
                    definitions
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|tool| tool["name"] == name)
                });
                call_times::start(
                    tx,
                    &mut state,
                    started,
                    entry.order,
                    entry.owner.filter(|_| lane_tool),
                )?;
                if !state[ANTHROPIC_CALLS].is_object() {
                    state[ANTHROPIC_CALLS] = json!({});
                }
                state[ANTHROPIC_CALLS][id] = json!({"key": key, "mid": mid, "run": entry.owner});
                changed = true;
            }
        }
        let assigned = tx.message_assignment(mid)?;
        let mut finished = json!({"event": {"type": "message_finished", "mid": mid},
            "runner_event": "message", "mid": mid, "ordinal": assigned.map(|a| a.ordinal),
            "role": message["role"]});
        if let Some(order) = entry.order {
            finished["_order"] = json!(order);
        }
        tx.event(finished);
    }
    if changed {
        tx.put_transport(&state)?;
    }
    Ok(())
}

/// Where a run stands as to its start ([`Runner::run_start`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunStart {
    /// Its `run_started` is still to come.
    Pending,
    /// Its `run_started` is stored.
    Started,
    /// It ended without one, or the runner doesn't know it.
    Never,
}

fn run_start_in(tx: &store::Tx<'_>, run_id: &str) -> rusqlite::Result<RunStart> {
    Ok(match tx.run_state::<RunRecord>(run_id)? {
        Some(run) if run.state == "active" || run.started_at.is_some() => RunStart::Started,
        Some(run) if run.state == "pending" => RunStart::Pending,
        _ => RunStart::Never,
    })
}

/// Record that an Antigravity step the runner just stored started and finished. Its calls'
/// starts and ends are the host's own frames, which come after the step is stored. Only a
/// step of a run that is still going is announced: steps a chat brought along from another
/// harness, and rows taken in after a run's end, are served on reads alone. The prompt that
/// starts a run is stored before the run starts, so its announcement waits for `run_started`.
pub(super) fn record_stored_step(
    tx: &mut store::Tx<'_>,
    step: &Value,
    owner: Option<&str>,
    order: u64,
) -> rusqlite::Result<()> {
    let Some(run) = owner
        .map(|owner| tx.run_state::<RunRecord>(owner))
        .transpose()?
        .flatten()
    else {
        return Ok(());
    };
    if run.terminal() {
        return Ok(());
    }
    // A prompt's start waits until its row names its sender.
    let role = (step["kind"] == "prompt").then_some("user");
    for kind in ["message_started", "message_finished"] {
        record_canonical(
            tx,
            crate::runner::host::ANTIGRAVITY,
            &json!({"type": kind, "mid": step["id"], "after_run": run.run_id}),
            role,
            order,
        )?;
    }
    Ok(())
}

/// What became of a Claude Code call as a live `tool_finished` tells it, and the size
/// of the text Claude Code saved for it: the outcome `run.tool_calls` lists for it
/// ([`super::tool_calls::anthropic_outcome`]) in the live event's terms. A call its
/// record still holds open (Claude Code stopped waiting for it) is told by the result
/// Claude Code stored for it. A failure of a call that was stopped (its record holds a
/// withdrawal, or its run was cancelled) is `cancelled`.
fn anthropic_live_outcome(
    record: Option<&store::tool_call_records::ToolCallRecord>,
    stored: &Value,
    permission: Option<&crate::bridge::shim_v4::PermissionDecisionFacts>,
    run: Option<&RunRecord>,
) -> (&'static str, u64) {
    use cortexkit_role_llm_runner::live::tool_outcomes as live;
    use cortexkit_role_llm_runner::tool_calls::outcomes;
    use store::tool_call_records::CallState;
    let settled =
        record.filter(|record| matches!(record.state, CallState::Done | CallState::Tombstone));
    let outcome = super::tool_calls::anthropic_outcome(settled, Some(stored), permission);
    // `stored` is the tool_result block from Claude Code's session file. Its text is the
    // content llm-runner's output_bytes measures, even when Claude Code shortened an error.
    let bytes = anthropic_result_content_bytes(&stored["content"]);
    let stopped = record.is_some_and(|record| record.withdrawal.is_some())
        || run.is_some_and(|run| run.cancel_requested || run.state == "cancelled");
    let outcome = match outcome {
        outcomes::SUCCEEDED => live::OK,
        outcomes::NOT_EXECUTED => live::DENIED,
        _ if stopped => live::CANCELLED,
        outcomes::FAILED => live::ERROR,
        _ => live::INTERRUPTED,
    };
    (outcome, bytes)
}

/// Like `display::anthropic_messages`, keep a string verbatim or concatenate the text
/// blocks with no separators. Attachments and JSON framing aren't display content.
fn anthropic_result_content_bytes(content: &Value) -> u64 {
    match content {
        Value::String(text) => text.len() as u64,
        Value::Array(parts) => parts
            .iter()
            .filter(|part| part["type"] == "text")
            .filter_map(|part| part["text"].as_str())
            .map(|text| text.len() as u64)
            .sum(),
        _ => 0,
    }
}

impl Runner {
    /// Whether an ordered subscriber must stop before `mid`'s `message_finished`: its
    /// storage announcements haven't been published yet. A message whose run ended
    /// without storing it never will be, so it is withdrawn instead of waited for.
    fn finish_waits(&self, session: &str, mid: &str) -> Result<bool, Error> {
        let (stored, active, pending) = self.store.snapshot(session, |tx| {
            Ok((
                tx.message_assignment(mid)?.is_some(),
                tx.live_runs::<RunRecord>()?
                    .iter()
                    .any(|run| run.state == "active"),
                tx.pending_displays()?.contains_key(mid),
            ))
        })?;
        if pending && stored {
            return Ok(true);
        }
        let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        let Some(state) = states.get_mut(session) else {
            return Ok(false);
        };
        if stored || !state.ordered.waiting_for_storage(mid) {
            return Ok(false);
        }
        if active {
            return Ok(true);
        }
        state.withdraw_ordered(&[mid.to_owned()]);
        Ok(false)
    }

    /// A `tool_started` whose order neither the live display nor the page's read gave:
    /// read the committed order again. `None` waits for the seal of a message still
    /// being written; `Unknown` means the order can't be known any more.
    fn committed_call_order(
        &self,
        session: &str,
        mid: &str,
        call: &str,
    ) -> Result<Option<CallOrder>, Error> {
        let ((harness, row, stored, active, pending), rows) =
            self.store.entries_unlocked(session, |tx| {
                let harness = tx
                    .session::<SessionGlance>()?
                    .map(|session| (session.harness, session.lineage));
                let active = tx
                    .live_runs::<RunRecord>()?
                    .iter()
                    .any(|run| run.state == "active");
                let stored = tx.message_assignment(mid)?.is_some();
                let Some((harness, lineage)) = harness.filter(|_| stored) else {
                    return Ok(((String::new(), None, stored, active, false), Vec::new()));
                };
                if tx.pending_displays()?.contains_key(mid) {
                    return Ok(((harness, None, stored, active, true), Vec::new()));
                }
                let rows = tx.entry_indexes_by_mid(&lineage, &[mid])?;
                Ok((
                    (harness, tx.block_order_row(mid)?, stored, active, false),
                    rows,
                ))
            })?;
        if pending {
            return Ok(None);
        }
        if !stored {
            return Ok(if active {
                None
            } else {
                Some(CallOrder::Unknown)
            });
        }
        let Some(entry) = rows.first() else {
            return Ok(Some(CallOrder::Unknown));
        };
        let codec = store::entry_codec::for_harness(&harness)?;
        let parts =
            super::block_order::stored(codec.profile(), &serde_json::from_str(&entry.raw)?)?;
        let Some(orders) = super::block_order::resolve(row.as_ref(), &parts).0 else {
            return Ok(Some(CallOrder::Unordered));
        };
        Ok(Some(
            parts
                .iter()
                .zip(orders)
                .find_map(|((_, block), order)| {
                    (block.kind == block_kinds::TOOL_CALL && block.call.as_deref() == Some(call))
                        .then_some(CallOrder::Known(order))
                })
                .unwrap_or(CallOrder::Unknown),
        ))
    }

    /// Record each message id the run shows words or blocks under, durably and before
    /// they go out, so a restart sees a message announced before it was stored on
    /// every host's live path, also where no `message_started` precedes storage
    /// (Claude Code's gateway, Pi's provisional ids). A run's end clears the record.
    fn record_display_active(&self, session: &str, shown: &[&Value]) -> Result<(), &'static str> {
        let keys: std::collections::BTreeSet<String> = shown
            .iter()
            .filter_map(|frame| {
                let event = canonical_event(frame);
                event["mid"]
                    .as_str()
                    .or(event["live_id"].as_str())
                    .map(str::to_owned)
            })
            .collect();
        let fresh: Vec<String> = {
            let states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
            let recorded = states.get(session).map(|state| &state.ordered.recorded);
            keys.into_iter()
                .filter(|key| recorded.is_none_or(|recorded| !recorded.contains(key)))
                .collect()
        };
        let starts: Vec<_> = shown
            .iter()
            .copied()
            .filter(|frame| frame["kind"] == "block_started")
            .collect();
        if fresh.is_empty() && starts.is_empty() {
            return Ok(());
        }
        self.store
            .write(session, |tx| {
                let (_, mut state) = tx.transport()?;
                if !state[DISPLAY_ACTIVE].is_object() {
                    state[DISPLAY_ACTIVE] = json!({});
                }
                let mut changed = false;
                for key in &fresh {
                    if state[DISPLAY_ACTIVE][key] != true {
                        state[DISPLAY_ACTIVE][key] = json!(true);
                        changed = true;
                    }
                }
                if changed {
                    tx.put_transport(&state)?;
                }
                if !starts.is_empty() {
                    let mut pending = tx.pending_displays()?;
                    let active = tx
                        .live_runs::<RunRecord>()?
                        .into_iter()
                        .rev()
                        .find(|run| run.state == "active")
                        .map(|run| run.run_id);
                    let mut changed = false;
                    for start in &starts {
                        if let Some((id, order, kind, call)) = ordered::descriptor(start) {
                            let blocks = &mut pending
                                .entry(id.to_owned())
                                .or_insert_with(|| {
                                    block_order::PendingDisplay::for_run(active.clone())
                                })
                                .blocks;
                            if let std::collections::btree_map::Entry::Vacant(slot) =
                                blocks.entry(order)
                            {
                                slot.insert((kind, call));
                                changed = true;
                            }
                        }
                    }
                    if changed {
                        tx.put_pending_displays(pending)?;
                    }
                }
                Ok(())
            })
            .map_err(super::window::unreadable!())?;
        let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        states
            .entry(session.to_owned())
            .or_default()
            .ordered
            .recorded
            .extend(fresh);
        Ok(())
    }

    /// The block announcements of the stored step in flight, which a reset made now
    /// sends again after it. A failed read leaves them out rather than hold up intake.
    fn stored_step_blocks(&self, session: &str) -> Vec<Value> {
        let latest_response = self
            .live_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session)
            .and_then(|state| state.ordered.latest_response.clone());
        self.store
            .snapshot(session, |tx| {
                let Some((_, mid)) = flight(tx)? else {
                    return Ok(None);
                };
                if let Some(latest) = latest_response.as_deref().filter(|latest| *latest != mid) {
                    // This host starts its next response only after collecting the previous
                    // reply's tool results. The new draft supersedes the earlier reply for
                    // display resets, even if its results haven't reached the store yet.
                    if answer_stored_before_its_results(tx)?
                        && tx.message_assignment(latest)?.is_none()
                    {
                        return Ok(None);
                    }
                }
                Ok(Some(mid))
            })
            .and_then(|mid| {
                mid.map(|mid| self.stored_block_snapshot(session, &mid))
                    .transpose()
            })
            .map(Option::unwrap_or_default)
            .unwrap_or_else(|error| {
                tracing::warn!(target: "thalamus-harness.display", session, %error,
                    "could not read the stored step's blocks for a reset");
                Vec::new()
            })
    }

    fn stored_block_snapshot(&self, session: &str, mid: &str) -> Result<Vec<Value>, Error> {
        let ((harness, row), rows) = self.store.entries_unlocked(session, |tx| {
            let Some(session) = tx.session::<SessionGlance>()? else {
                return Ok(((String::new(), None), Vec::new()));
            };
            if tx.pending_displays()?.contains_key(mid) {
                return Ok(((session.harness, None), Vec::new()));
            }
            let rows = tx.entry_indexes_by_mid(&session.lineage, &[mid])?;
            let row = if rows.is_empty() {
                None
            } else {
                tx.block_order_row(mid)?
            };
            Ok(((session.harness, row), rows))
        })?;
        let Some(entry) = rows.first().filter(|row| row.role == "assistant") else {
            return Ok(Vec::new());
        };
        let codec = store::entry_codec::for_harness(&harness)?;
        let parts =
            super::block_order::stored(codec.profile(), &serde_json::from_str(&entry.raw)?)?;
        let Some(orders) = super::block_order::resolve(row.as_ref(), &parts).0 else {
            return Ok(Vec::new());
        };
        Ok(parts
            .into_iter()
            .zip(orders)
            .map(|((_, block), order)| block.frame(mid, false, order))
            .collect())
    }

    pub(super) fn next_display_order(&self, session: &str) -> u64 {
        self.live_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session.to_owned())
            .or_default()
            .next_order()
    }

    /// Whether run `run_id` has started, for a host that keeps a run's live words back until
    /// its `run_started` is stored. Once it answers [`RunStart::Started`], words ingested from
    /// then on reach every subscriber after that event: a subscriber that read its page of
    /// stored events before the start was written gets the words with its next page.
    pub fn run_start(&self, session: &str, run_id: &str) -> Result<RunStart, Error> {
        let start = self
            .store
            .snapshot(session, |tx| run_start_in(tx, run_id))?;
        if start == RunStart::Started {
            if let Some(cursor) = self.store.last_cursor(session)? {
                self.live_events
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .entry(session.to_owned())
                    .or_default()
                    .stamp_fence = Some(cursor);
            }
        }
        Ok(start)
    }

    pub(super) fn fence_display_on_stamp_change(
        &self,
        session: &str,
        wal_seq: u64,
        sub_index: u64,
    ) {
        let cursor = Cursor {
            epoch: self.store.epoch(),
            wal_seq,
            sub_index,
            session: Some(Cursor::session_of(session)),
        };
        self.live_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session.to_owned())
            .or_default()
            .stamp_fence = Some(cursor);
    }

    pub(super) fn reset_restart_display(&self, session: &str) {
        let ordered = {
            let states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
            states.get(session).is_some_and(|state| state.block_order)
        };
        let blocks = if ordered {
            self.stored_step_blocks(session)
        } else {
            Vec::new()
        };
        let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(state) = states.get_mut(session) {
            let withdrawn = !std::mem::take(&mut state.withdrawn).is_empty();
            let shows_live = !state.parts.is_empty() || !state.active.is_empty();
            state.canonical_with_reset_blocks(&json!({"type": "display_reset"}), blocks);
            if withdrawn && !shows_live {
                let order = state.next_order();
                let _ = state
                    .sender
                    .send(json!({"type":"display_reset","_order":order}));
            }
        }
    }

    pub(super) fn publish_wait_status(
        &self,
        session: &str,
        wait: Option<cortexkit_role_llm_runner::awaits::RunAwaits>,
    ) {
        // `session.head` carries the current run status. Wake existing subscribers
        // to re-read it without writing the in-memory wait to the durable event log.
        let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(state) = states.get_mut(session) {
            let order = state.next_order();
            let status = cortexkit_role_llm_runner::live::RunStatus::new(wait);
            let mut event = serde_json::to_value(
                cortexkit_role_llm_runner::live::LiveEvent::RunStatus(status),
            )
            .expect("a live run status is JSON");
            event["_order"] = json!(order);
            state.send_both(event);
        }
    }

    /// Replies that no store will ever get: `mids`, or all that are still announced. The host
    /// has thrown them away, or their turn is over. Forget their blocks, so nothing waits for
    /// their end and another reply can take the id.
    pub async fn forget_unstored_blocks(
        &self,
        session: &str,
        mids: Option<&[String]>,
    ) -> Result<(), Error> {
        let _guard = self.lock(session).await;
        self.abandon_ordered_display(session, |mid, evidence| {
            !evidence.is_stored() && mids.is_none_or(|mids| mids.iter().any(|own| own == mid))
        })
        .map(|_| ())
    }

    pub(super) fn forget_display(&self, session: &str) {
        self.live_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session);
        self.store.window_changed(session);
    }
    pub(super) fn finish_display(&self, session: &str, mid: &str, message: &Value) {
        let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(state) = states.get_mut(session) {
            if !message.is_null() && state.ordered.pending.contains(mid) {
                // A late delta still extends the words used to match same-kind
                // blocks at sealing. Legacy readers already have the stored body.
                state.active.remove(mid);
                return;
            }
            let parts = state.parts.len();
            state.unread.remove(mid);
            let was_live = state.active.remove(mid);
            state.parts.retain(|(message, _), _| message != mid);
            state.raw.retain(|(message, _), _| message != mid);
            let was_live = was_live || state.parts.len() != parts;
            // A stored message is handed over by its `message_finished` event: a reader
            // keeps the live words as final until the stored copy replaces them. A reset
            // here would make readers drop the words first, and the phone would show the
            // reply vanish for a moment. A removed source has no stored body to take
            // over, so readers that showed it must drop it. Late deltas for a finished or
            // removed message are dropped, since a delta needs its live part.
            if was_live && message.is_null() {
                state.send_both(json!({"type":"display_reset"}));
            }
        }
    }

    /// The tool answer and the host's native start arrive on different connections.
    /// If the start is missing, let the stored reply supply the lifecycle as usual.
    pub async fn ingest_opencode2_tool_finish(
        &self,
        session: &str,
        event: Value,
    ) -> Result<(), &'static str> {
        let mid = event["mid"].as_str().ok_or("invalid_tool_finish")?;
        let call = event["tool_call_id"]
            .as_str()
            .ok_or("invalid_tool_finish")?;
        let key = event["call_key"].as_str().ok_or("invalid_tool_finish")?;
        let mut changes = self.store.changes(session);
        let ready = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let decision = self
                    .store
                    .snapshot(session, |tx| {
                        if tx.message_assignment(mid)?.is_some() || tx.source_retired(mid)? {
                            return Ok(Some(false));
                        }
                        let (_, state) = tx.transport()?;
                        let tool = &state["canonical_controls"][mid]["tools"][call];
                        if tool["finished"] == true {
                            Ok(Some(false))
                        } else if tool["started"] == true {
                            // Hand-back's interim answer still follows the stored-message
                            // lifecycle, and its late result still arrives as a notice.
                            Ok(Some(!tx.was_handed_back(key)?))
                        } else {
                            Ok(None)
                        }
                    })
                    .map_err(super::window::unreadable!())?;
                if let Some(ready) = decision {
                    return Ok::<_, &'static str>(ready);
                }
                if changes.changed().await.is_err() {
                    return Ok(false);
                }
            }
        })
        .await
        .unwrap_or(Ok(false))?;
        if ready {
            self.ingest_events(
                session,
                crate::bridge::shim_v4::EventBatch {
                    batch: vec![json!({"kind":"control","role":"assistant","event":event})],
                    gap: false,
                },
            )
            .await?;
        }
        Ok(())
    }

    pub async fn ingest_events(
        &self,
        session: &str,
        mut batch: crate::bridge::shim_v4::EventBatch,
    ) -> Result<(), &'static str> {
        if !self.show_after_model_change(session, &mut batch).await {
            return Ok(());
        }
        let waited = std::time::Instant::now();
        let _guard = self.lock(session).await;
        let waited_ms = waited.elapsed().as_millis() as u64;
        // Live text only reaches readers through this intake, so a long wait here shows
        // as text that streams late or not at all.
        if waited_ms >= SLOW_EVENT_INTAKE_MS {
            tracing::info!(target: "thalamus-harness.display", session, waited_ms,
                events = batch.batch.len(), "live event intake waited for the session lock");
        }
        let record = self
            .store
            .snapshot(session, |tx| {
                tx.session_projection::<IntakeMembers>(IntakeMembers::PATHS)
            })
            .map_err(super::window::unreadable!())?
            .ok_or("unknown_session")?;
        if record.expired_at.is_some() {
            return Err("expired");
        }
        let block_order = self.block_order_on(&record.harness);
        #[cfg(feature = "test-support")]
        if block_order
            && std::env::var_os("THALAMUS_TEST_BLOCK_ORDER_GAP_SESSION").as_deref()
                == Some(std::ffi::OsStr::new(session))
        {
            // Model a host event-stream gap for one private session: native storage
            // and durable controls still arrive, but no host display frame makes it in.
            batch.gap |= batch
                .batch
                .iter()
                .any(|frame| frame["kind"] == "block_started");
            batch.batch.retain(|frame| frame["kind"] == "control");
        }
        #[cfg(feature = "test-support")]
        if block_order
            && std::env::var_os("THALAMUS_TEST_BLOCK_ORDER_MISLABEL_SESSION").as_deref()
                == Some(std::ffi::OsStr::new(session))
        {
            // Model a host that announces a reply's first block with the wrong kind, for
            // the first reply of one private session: the stored reply can't then be given
            // orders that agree with what was announced, and reads serve it with no
            // part_orders. Later replies of the session are announced as sent.
            static MISLABELLED: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);
            let mut first = MISLABELLED.lock().unwrap_or_else(|p| p.into_inner());
            for frame in &mut batch.batch {
                if frame["kind"] != "block_started" || frame["part"] != "0" {
                    continue;
                }
                let id = frame["mid"].as_str().or(frame["live_id"].as_str());
                let id = id.unwrap_or_default().to_owned();
                if *first.get_or_insert_with(|| id.clone()) == id {
                    frame["block"] = json!("reasoning");
                }
            }
        }
        if !block_order && !batch.batch.is_empty() {
            batch.batch.retain(|frame| {
                frame["kind"] != "block_started"
                    && !matches!(
                        frame["event"]["type"].as_str(),
                        Some("display_ended" | "display_drained")
                    )
            });
            if batch.batch.is_empty() && !batch.gap {
                return Ok(());
            }
        }
        if let Some(excluded) = record.excluded_message_ids.as_ref() {
            batch.batch.retain(|frame| {
                let event = canonical_event(frame);
                let left_out = event["mid"]
                    .as_str()
                    .is_some_and(|id| excluded.contains(id));
                // The words of a Pi reply went out under a `live_id` until this frame, which
                // would have moved them to the message.
                if let Some(live_id) = canonical_live_id(event).filter(|_| left_out) {
                    self.drop_display(session, live_id);
                }
                !left_out
            });
        }
        let tags_moved = match &record.native_id {
            Some(native_id) => self
                .tags_moved(&record.harness, &record.project_root, native_id)
                .map_err(super::window::unreadable!())?,
            None => false,
        };
        if !batch.batch.is_empty() || batch.gap {
            self.host_activity(session);
        }
        self.ingest_canonical(session, &record, tags_moved, block_order, batch)
    }

    /// Take a batch of canonical frames (`{kind, event}`) from an extension that reports
    /// its own lifecycle and live text, as Pi's does. Frames keep the batch's order:
    /// each run of controls is recorded in one write before the live text that follows
    /// it goes out, so a reader never sees text after the control that ended its
    /// message, nor a control ahead of text that came before it. Live text for a message
    /// already stored or retired is dropped, as on the OpenCode path.
    /// Send the user-message starts held for their sender once a delivery is bound to
    /// the message it wrote (runner contract `message_senders`).
    pub fn settle_held_starts(&self, session: &str) {
        // Most passes hold no start, so this reads first and opens a write only to
        // release one; subscribers are woken only when one went out.
        let held = self.store.snapshot(session, |tx| {
            Ok(tx.transport()?.1["canonical_controls"]
                .as_object()
                .is_some_and(|controls| {
                    controls
                        .values()
                        .any(|recorded| recorded["held"].is_object())
                }))
        });
        if matches!(held, Ok(false)) {
            return;
        }
        match self.store.write(session, release_held_starts) {
            Ok(true) => self.store.window_changed(session),
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(target: "thalamus-harness.events", session, %error,
                "held user-message starts couldn't be released; the next stored entry retries")
            }
        }
    }

    /// The parts of message `mid` that streamed and aren't stored: for each, the last frame's
    /// members with the whole text so far as `delta`, in the order of their positions.
    pub fn live_parts(&self, session: &str, mid: &str) -> Vec<Value> {
        let states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        let parts = states.get(session).map(|state| &state.parts);
        let mut parts: Vec<_> = parts
            .into_iter()
            .flatten()
            .filter(|((message, _), _)| message == mid)
            .collect();
        parts.sort_by_key(|((_, key), _)| &key.1);
        parts.into_iter().map(|(_, part)| part.clone()).collect()
    }

    /// Forget the live words of message `mid`, or of the `live_id` it streams under, which
    /// never gets a stored copy. Subscribers that have some hear of it with the run's end
    /// ([`withdrawn`]).
    pub(super) fn drop_display(&self, session: &str, mid: &str) {
        let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(state) = states.get_mut(session) {
            state.ordered.pending.remove(mid);
            state.finish(mid);
        }
    }

    /// Drop the live text readers were shown for `mids`, messages the runner has now
    /// stored: their stored text replaces it.
    pub fn finish_live<'a>(&self, session: &str, mids: impl Iterator<Item = &'a str>) {
        let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(state) = states.get_mut(session) {
            for mid in mids {
                state.finish(mid);
            }
        }
    }

    fn ingest_canonical(
        &self,
        session: &str,
        record: &IntakeMembers,
        tags_moved: bool,
        block_order: bool,
        batch: crate::bridge::shim_v4::EventBatch,
    ) -> Result<(), &'static str> {
        if batch.gap {
            if block_order {
                self.store
                    .write(session, |tx| {
                        let mut pending = tx.pending_displays()?;
                        let mut changed = false;
                        for evidence in pending
                            .values_mut()
                            .filter(|evidence| !evidence.ended && !evidence.blocks.is_empty())
                        {
                            changed |= !std::mem::replace(&mut evidence.lost, true);
                        }
                        if changed {
                            tx.put_pending_displays(pending)?;
                        }
                        Ok(())
                    })
                    .map_err(super::window::unreadable!())?;
            }
            let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
            let state = states.entry(session.to_owned()).or_default();
            state.send_both(json!({"type":"display_gap","dropped":1}));
        }
        let mut late_text: BTreeMap<String, usize> = BTreeMap::new();
        for run in batch
            .batch
            .chunk_by(|a, b| (a["kind"] == "control") == (b["kind"] == "control"))
        {
            if run[0]["kind"] == "control" {
                // Each control's order, and right after a `message_started` that names a
                // `live_id`, the order of the words it moves to the stored message.
                let orders: Vec<(u64, Option<u64>)> = {
                    let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
                    let state = states.entry(session.to_owned()).or_default();
                    run.iter()
                        .map(|frame| {
                            let order = state.next_order();
                            let moved = (frame["event"]["type"] == "message_started"
                                && canonical_live_id(&frame["event"]).is_some())
                            .then(|| state.next_order());
                            (order, moved)
                        })
                        .collect()
                };
                #[cfg(any(test, feature = "test-seams"))]
                store::pause::at(store::pause::Point::IngestBeforeWrite);
                // With block order on, the display lock is taken before the commit and
                // released right after it (`Store::write_then`), before anything can take
                // the store again.
                // Pi says that a reply is finished before the runner has read it from Pi's file.
                // Its words stay until then, so that a reader that attaches in between isn't
                // left without the reply; storing it drops them (`finish_display`).
                let unread = std::cell::RefCell::new(std::collections::BTreeSet::new());
                let (ended, drained) = self
                    .store
                    .write_then(
                        session,
                        |tx| {
                            let (_, mut transport) = tx.transport()?;
                            if transport["lineage"].is_null() {
                                transport["lineage"] = json!(record.lineage);
                                tx.put_transport(&transport)?;
                            }
                            for (frame, (order, _)) in run.iter().zip(&orders) {
                                record_canonical(
                                    tx,
                                    &record.harness,
                                    &frame["event"],
                                    frame["role"].as_str(),
                                    *order,
                                )?;
                                let event = &frame["event"];
                                if let (true, Some(mid)) =
                                    (event["type"] == "message_finished", event["mid"].as_str())
                                {
                                    if tx.message_assignment(mid)?.is_none() {
                                        unread.borrow_mut().insert(mid.to_owned());
                                    }
                                }
                            }
                            if !block_order {
                                return Ok(None);
                            }
                            let mut pending = tx.pending_displays()?;
                            let mut rekeyed = false;
                            let plans = run
                                .iter()
                                .map(|frame| {
                                    let event = &frame["event"];
                                    let Some(mid) = event["mid"].as_str() else {
                                        return false;
                                    };
                                    if event["type"] == "message_started" {
                                        if let Some(live) = canonical_live_id(event) {
                                            if let Some(provisional) = pending.remove(live) {
                                                // A replay of an old link may follow an already sealed
                                                // reply. Do not put that reply back into the pending set.
                                                if tx
                                                    .message_assignment(mid)
                                                    .is_ok_and(|stored| stored.is_none())
                                                    || pending.contains_key(mid)
                                                {
                                                    let evidence =
                                                        pending.entry(mid.to_owned()).or_default();
                                                    evidence.blocks.extend(provisional.blocks);
                                                    evidence.lost |= provisional.lost;
                                                    if evidence.run.is_none() {
                                                        evidence.run = provisional.run;
                                                    }
                                                }
                                                rekeyed = true;
                                            }
                                        }
                                    }
                                    matches!(
                                        event["type"].as_str(),
                                        Some("message_started" | "tool_started")
                                    ) && frame["role"]
                                        .as_str()
                                        .is_none_or(|role| role == "assistant")
                                        && tx
                                            .message_assignment(mid)
                                            .is_ok_and(|assignment| assignment.is_none())
                                })
                                .collect::<Vec<_>>();
                            if rekeyed {
                                tx.put_pending_displays(pending)?;
                            }
                            #[cfg(any(test, feature = "test-seams"))]
                            store::pause::at(store::pause::Point::IngestBeforeDisplayLock);
                            let states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
                            Ok(Some((states, plans)))
                        },
                        |display_commit| {
                            let (mut states, plans) = display_commit.unwrap_or_else(|| {
                                (
                                    self.live_events.lock().unwrap_or_else(|p| p.into_inner()),
                                    Vec::new(),
                                )
                            });
                            let state = states.entry(session.to_owned()).or_default();
                            state.set_block_order(session, block_order);
                            let mut plans = plans.into_iter();
                            let mut ended = Vec::new();
                            let mut drained = std::collections::BTreeSet::new();
                            for (frame, (_, moved)) in run.iter().zip(&orders) {
                                let unstored_assistant = plans.next().unwrap_or_default();
                                let event = &frame["event"];
                                if block_order && event["type"] == "display_drained" {
                                    drained.extend(
                                        event["mids"]
                                            .as_array()
                                            .into_iter()
                                            .flatten()
                                            .filter_map(Value::as_str),
                                    );
                                }
                                let Some(mid) = event["mid"].as_str() else {
                                    continue;
                                };
                                match event["type"].as_str() {
                                    Some("message_started") => {
                                        if frame["role"].as_str().is_none_or(|r| r == "assistant") {
                                            state.next_reply(mid);
                                        }
                                        if let (Some(live_id), Some(order)) =
                                            (canonical_live_id(event), moved)
                                        {
                                            state.rekey(live_id, mid, *order);
                                        }
                                    }
                                    Some("message_finished") => {
                                        if block_order {
                                            state.hold_ordered_finish(mid);
                                        }
                                        if unread.borrow().contains(mid) {
                                            state.finish_unread(mid);
                                        } else {
                                            state.finish_legacy(mid);
                                        }
                                    }
                                    _ => {}
                                }
                                if block_order
                                    && (event["type"] == "display_ended"
                                        || (event["type"] == "message_finished"
                                            && event["display_ended"] == true))
                                {
                                    ended.push(mid);
                                }
                                if unstored_assistant {
                                    state.note_message(mid);
                                }
                            }
                            drop(states);
                            (ended, drained)
                        },
                    )
                    .map_err(super::window::unreadable!())?;
                for mid in ended {
                    self.finish_ordered_display(session, &record.harness, &record.lineage, mid)?;
                }
                if !drained.is_empty() {
                    self.abandon_ordered_display(session, |mid, evidence| {
                        evidence.is_stored() && drained.contains(mid)
                    })
                    .map_err(super::window::unreadable!())?;
                }
                continue;
            }
            let (shown, stored_pending) = self
                .store
                .snapshot(session, |tx| {
                    let mut shown = Vec::new();
                    let mut stored_pending = std::collections::BTreeSet::new();
                    let pending = if block_order {
                        tx.pending_displays()?
                    } else {
                        Default::default()
                    };
                    // A run holds many pieces of few messages.
                    let mut placed = std::collections::BTreeMap::<&str, (bool, bool)>::new();
                    for frame in run.iter().filter(|frame| {
                        matches!(frame["kind"].as_str(), Some("display" | "block_started"))
                    }) {
                        let event = canonical_event(frame);
                        if let Some(mid) = event["mid"].as_str() {
                            let (in_history, retired) = match placed.get(mid) {
                                Some(known) => *known,
                                None => {
                                    let known = (
                                        tx.message_assignment(mid)?.is_some(),
                                        tx.source_retired(mid)?,
                                    );
                                    placed.insert(mid, known);
                                    known
                                }
                            };
                            if in_history {
                                if !block_order || !pending.contains_key(mid) {
                                    *late_text.entry(mid.to_owned()).or_default() += 1;
                                    continue;
                                }
                                stored_pending.insert(mid.to_owned());
                            }
                            if retired {
                                continue;
                            }
                        }
                        shown.push(frame);
                    }
                    Ok((shown, stored_pending))
                })
                .map_err(super::window::unreadable!())?;
            let cleaning = cleans_model_text(record, tags_moved);
            if block_order {
                self.record_display_active(session, &shown)?;
            }
            let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
            let state = states.entry(session.to_owned()).or_default();
            state.cleaning = cleaning;
            state.set_block_order(session, block_order);
            state.ordered.pending.extend(stored_pending);
            for frame in shown {
                // Preceding starts in this batch already belong to the display when
                // a reset is produced. Take the snapshot at the reset, not at intake.
                let state = states.get_mut(session).expect("session display state");
                if frame["kind"] == "block_started" {
                    state.ordered_start(frame);
                } else {
                    let event = &frame["event"];
                    if block_order && state.may_reset(event) {
                        drop(states);
                        let blocks = self.stored_step_blocks(session);
                        states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
                        if let Some(state) = states.get_mut(session) {
                            state.canonical_with_reset_blocks(event, blocks);
                        } else {
                            break;
                        }
                    } else {
                        state.canonical(event);
                    }
                }
            }
        }
        for (mid, events) in late_text.into_iter().filter(|(_, events)| *events > 1) {
            tracing::info!(target: "thalamus-harness.display", session, mid, events,
                "live text arrived after its message finished; readers get it from the transcript");
        }
        // The controls of the batch raised the signal when they were stored.
        self.store.words_changed(session);
        Ok(())
    }
}

fn canonical_event(frame: &Value) -> &Value {
    if frame["kind"] == "block_started" {
        frame
    } else {
        &frame["event"]
    }
}

/// The Claude Code calls of each run whose answer was stored and whose result isn't yet,
/// by run: each call's `tool_use` id ([`ANTHROPIC_CALLS`]).
pub(super) fn open_anthropic_calls(
    tx: &store::Tx<'_>,
) -> rusqlite::Result<BTreeMap<String, Vec<String>>> {
    let (_, state) = tx.transport()?;
    let mut open: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (id, call) in state[ANTHROPIC_CALLS].as_object().into_iter().flatten() {
        if let Some(run) = call["run"].as_str() {
            open.entry(run.to_owned()).or_default().push(id.clone());
        }
    }
    Ok(open)
}

/// Finish the Claude Code calls that run `run`, ending at its step limit (`max_steps`),
/// leaves waiting for their results, ahead of its end: [`finish_cut_calls`], with what the
/// host's gate recorded when it refused each (`refusals`, by call key).
pub(super) fn finish_calls_cut_at_step_limit(
    tx: &mut store::Tx<'_>,
    run: &str,
    refusals: &HashMap<String, super::host::StepLimitRefusal>,
) -> rusqlite::Result<()> {
    let (_, mut state) = tx.transport()?;
    if finish_cut_calls(tx, &mut state, run, refusals)? {
        tx.put_transport(&state)?;
    }
    Ok(())
}

/// Finish `denied` each Claude Code call of run `run` that `state` still holds waiting for
/// its result, as the run ends at its step limit: the calls of the run's last allowed
/// step, which the module's gate refuses unrun. A call whose refusal its gate recorded
/// (`refusals`, by call key) finishes at the time it was refused, with the size of the
/// refusal the model reads; one without finishes with neither. Claude Code writes a
/// refused call's result before it ends its turn, so a call is left waiting only when that
/// result never came: a warning names it. True when a call was finished.
fn finish_cut_calls(
    tx: &mut store::Tx<'_>,
    state: &mut Value,
    run: &str,
    refusals: &HashMap<String, super::host::StepLimitRefusal>,
) -> rusqlite::Result<bool> {
    let Some(calls) = state
        .get_mut(ANTHROPIC_CALLS)
        .and_then(Value::as_object_mut)
    else {
        return Ok(false);
    };
    let open: Vec<String> = calls
        .iter()
        .filter(|(_, call)| call["run"] == run)
        .map(|(id, _)| id.clone())
        .collect();
    let open_calls = open
        .iter()
        .filter_map(|id| calls.remove(id).map(|call| (id, call)))
        .collect::<Vec<_>>();
    for (id, call) in open_calls {
        let key = call["key"].as_str().unwrap_or_default();
        call_times::release(tx, state, key)?;
        let refusal = refusals.get(key);
        tracing::warn!(target: "runner", run, call = key, gate_recorded = refusal.is_some(),
            "a call refused at its run's step limit had no result stored when the run ended; it finishes denied with the run");
        let mut finished = json!({"type": "tool_finished", "mid": call["mid"],
            "tool_call_id": id, "outcome": cortexkit_role_llm_runner::live::tool_outcomes::DENIED,
            "output_bytes": refusal.map_or(0, |refusal| anthropic_result_content_bytes(&refusal.content)),
            "call_key": key});
        if let Some(refusal) = refusal {
            finished["finished_at"] = json!(refusal.at_ms);
        }
        message_control(tx, finished);
    }
    Ok(!open.is_empty())
}

/// Forget the lifecycle of message `mid`, a reply that a stop dropped and that is never
/// stored: a start still held for its entry isn't sent, and neither is a finish. A call that
/// readers saw start without a finish ends here, as the end of its run would have ended it.
pub(super) fn drop_live_message(tx: &mut store::Tx<'_>, mid: &str) -> rusqlite::Result<()> {
    let (_, mut state) = tx.transport()?;
    let mut changed = false;
    let recorded = state["canonical_controls"]
        .as_object_mut()
        .and_then(|controls| controls.remove(mid));
    if let Some(recorded) = recorded {
        changed = true;
        for (call, tool) in recorded["tools"].as_object().into_iter().flatten() {
            if tool["started"] != true || tool["finished"] == true {
                continue;
            }
            let mut event = json!({"type":"tool_finished","mid":mid,"tool_call_id":call,
                "outcome":"cancelled","output_bytes":0});
            if let Some(key) = tx.live_tool(mid, call)?.and_then(|call| call.call_key) {
                event["call_key"] = json!(key);
            }
            message_control(tx, event);
        }
    }
    for shown in [DISPLAY_ACTIVE, block_order::PENDING_DISPLAY] {
        changed |= state[shown]
            .as_object_mut()
            .and_then(|shown| shown.remove(mid))
            .is_some();
    }
    if changed {
        tx.put_transport(&state)?;
    }
    tx.clear_live_message(mid)
}

/// A terminal run cannot leave a live tool looking as though it is still running.
/// The host supplied no completed result or finish time for these calls.
pub(super) fn record_run_end(tx: &mut store::Tx<'_>, endings: &[Value]) -> rusqlite::Result<()> {
    if endings.is_empty() {
        return Ok(());
    }
    // A write that takes a history in can end hundreds of runs, none with anything live.
    let (_, state) = tx.transport_shared()?;
    let live = ["canonical_controls", ANTHROPIC_CALLS, DISPLAY_ACTIVE]
        .iter()
        .any(|member| state.get(member).is_some());
    if !live && !call_times::any_waits(&state) {
        return Ok(());
    }
    let mut state = std::rc::Rc::unwrap_or_clone(state);
    let mut changed = false;
    for ending in endings {
        let Some(run) = ending["run_id"].as_str() else {
            continue;
        };
        changed |= call_times::run_ended(tx, &mut state, run)?;
        let outcome = match ending["state"].as_str().unwrap_or("") {
            "cancelled" => Some("cancelled"),
            "interrupted" => Some("interrupted"),
            "error" => Some("error"),
            _ => None,
        };
        // A run ending at its step limit finishes each Claude Code call it leaves waiting
        // for its result `denied`: the gate refused it unrun. The runner normally finishes
        // those first, with what the gate recorded (`finish_calls_cut_at_step_limit`);
        // one left here gets neither a time nor a size.
        if ending["state"] == cortexkit_role_llm_runner::run::states::MAX_STEPS {
            changed |= finish_cut_calls(tx, &mut state, run, &HashMap::new())?;
        }
        // A Claude Code call of the run whose result was never stored (the process exited
        // while it ran, say) finishes with the run: no event of the run follows its end.
        if let Some(calls) = state
            .get_mut(ANTHROPIC_CALLS)
            .and_then(Value::as_object_mut)
        {
            let open: Vec<String> = calls
                .iter()
                .filter(|(_, call)| call["run"] == run)
                .map(|(id, _)| id.clone())
                .collect();
            for id in open {
                let call = calls.remove(&id).unwrap_or_default();
                changed = true;
                if let Some(outcome) = outcome {
                    message_control(
                        tx,
                        json!({"type": "tool_finished", "mid": call["mid"], "tool_call_id": id,
                            "outcome": outcome, "output_bytes": 0, "call_key": call["key"]}),
                    );
                }
            }
        }
        let Some(outcome) = outcome else {
            continue;
        };
        for (mid, call) in tx.live_tool_ids(run)? {
            let key = tx.live_tool(&mid, &call)?.and_then(|call| call.call_key);
            let previous = &mut state["canonical_controls"][&mid]["tools"][&call];
            if previous["started"] != true || previous["finished"] == true {
                continue;
            }
            let mut event = json!({"type":"tool_finished","mid":mid,"tool_call_id":call,"outcome":outcome,"output_bytes":0});
            if let Some(key) = key {
                event["call_key"] = json!(key);
            }
            message_control(tx, event);
            previous["finished"] = json!(true);
            changed = true;
        }
    }
    // A run's end closes every canonical lifecycle it left open; the next run's frames
    // start their own. A Pi message held for its entry goes out first, ahead of the run's
    // end, even if its entry never came (its finish then names no ordinal): a reply never
    // ends after its run. A held user-message start stays until its sender settles.
    let unstored: Vec<String> = state["canonical_controls"]
        .as_object()
        .map(|controls| {
            controls
                .iter()
                .filter(|(_, recorded)| recorded["held"]["stored_only"] == true)
                .map(|(mid, _)| mid.clone())
                .collect()
        })
        .unwrap_or_default();
    for mid in unstored {
        release_held(tx, &mut state, &mid)?;
        changed = true;
    }
    // An OpenCode 2 message one of whose calls started while it ran stays too: storing it
    // reads which of its calls already started and finished (`record_stored_opencode2`).
    if let Some(controls) = state
        .get_mut("canonical_controls")
        .and_then(Value::as_object_mut)
    {
        let before = controls.len();
        controls
            .retain(|_, recorded| recorded["held"].is_object() || recorded["until_stored"] == true);
        changed |= controls.len() != before;
        if controls.is_empty() {
            state
                .as_object_mut()
                .expect("object")
                .remove("canonical_controls");
            changed = true;
        }
    }
    // Nothing of the ended run streams any more.
    if let Some(object) = state.as_object_mut() {
        changed |= object.remove(DISPLAY_ACTIVE).is_some();
    }
    if changed {
        tx.put_transport(&state)?;
    }
    Ok(())
}

/// Point-read receipts and synthetic user landings share the same message lifecycle
/// as native window batches, without reading an entry body to build its controls.
pub(super) fn record_legacy_message(
    tx: &mut store::Tx<'_>,
    mut event: Value,
) -> rusqlite::Result<()> {
    let mid = event["mid"]
        .as_str()
        .ok_or(rusqlite::Error::InvalidQuery)?
        .to_owned();
    message_control(tx, json!({"type":"message_started","mid":mid}));
    event["runner_event"] = json!("message");
    event["event"] = json!({"type":"message_finished","mid":mid});
    tx.event(event);
    Ok(())
}

#[cfg(test)]
mod display_state_tests {
    use super::*;
    use crate::bridge::shim_v4::WindowIngest;
    use store::tool_call_records::{CallState, ToolCallRecord};

    fn settled_anthropic_call(outcome: Value) -> ToolCallRecord {
        ToolCallRecord {
            tool_route: None,
            call_key: "reply/call".into(),
            tool_call_id: "call".into(),
            provider: "relay".into(),
            tool: "say".into(),
            state: CallState::Done,
            outcome: Some(outcome),
            incarnation: String::new(),
            schema_pin: String::new(),
            args_digest: String::new(),
            args: None,
            execution_mode: None,
            scope: String::new(),
            deadline_at: 0,
            provider_key: "reply/call".into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        }
    }

    #[test]
    fn anthropic_tool_finished_counts_stored_text_for_a_completed_call() {
        let stored = json!({"type":"tool_result", "content":"a different result"});
        for result in [
            json!("sent"),
            json!({"content":[{"type":"text", "text":"sent"}]}),
        ] {
            let record = settled_anthropic_call(json!({"outcome":"completed", "result":result}));
            assert_eq!(
                anthropic_live_outcome(Some(&record), &stored, None, None),
                ("ok", 18)
            );
        }
    }

    #[test]
    fn anthropic_tool_finished_counts_stored_text_blocks_without_separators() {
        let stored = json!({"type":"tool_result", "content":[
            {"type":"text", "text":"sent"},
            {"type":"image", "source":{"type":"base64", "media_type":"image/png", "data":"aGk="}},
            {"type":"text", "text":"é🙂"}
        ]});
        let mut tombstone = settled_anthropic_call(Value::Null);
        tombstone.state = CallState::Tombstone;
        tombstone.outcome = None;
        for record in [None, Some(&tombstone)] {
            assert_eq!(
                anthropic_live_outcome(record, &stored, None, None),
                ("ok", 10)
            );
        }
    }

    #[test]
    fn anthropic_tool_finished_uses_the_error_flag_and_saved_text() {
        let stored = json!({"type":"tool_result", "is_error":true, "content":"échec"});
        assert_eq!(
            anthropic_live_outcome(None, &stored, None, None),
            ("error", 6)
        );
        for outcome in [
            json!({"outcome":"provider_unavailable", "provider":"relay"}),
            json!({"outcome":"completed", "result":{
                "content":[{"type":"text", "text":"the provider's whole error"}],
                "isError":true
            }}),
        ] {
            let record = settled_anthropic_call(outcome);
            assert_eq!(
                anthropic_live_outcome(Some(&record), &stored, None, None),
                ("error", 6)
            );
        }
    }

    #[test]
    fn anthropic_tool_finished_keeps_cancellation_and_withdrawal_above_an_error() {
        let stored = json!({"type":"tool_result", "is_error":true, "content":"stopped"});
        let outcome = json!({"outcome":"completed", "result":{
            "content":[{"type":"text", "text":"the provider's whole error"}],
            "isError":true
        }});
        let cancelled: RunRecord = serde_json::from_value(json!({
            "run_id":"run", "lineage":"lineage", "send_id":"send",
            "state":"cancelled", "cancel_requested":true
        }))
        .unwrap();
        let record = settled_anthropic_call(outcome.clone());
        assert_eq!(
            anthropic_live_outcome(Some(&record), &stored, None, Some(&cancelled)),
            ("cancelled", 7)
        );

        let mut withdrawn = settled_anthropic_call(outcome);
        withdrawn.withdrawal = Some(json!({"answer":"completed", "result":"sent"}));
        assert_eq!(
            anthropic_live_outcome(Some(&withdrawn), &stored, None, None),
            ("cancelled", 7)
        );
    }

    /// A Pi reply streams before Pi stores it, so its words go out under a `live_id`. A
    /// subscriber that asked for live ids gets them as they come, then moves them to the
    /// stored message when `message_started` names both; one that didn't gets the whole
    /// text under the stored id once it's known. Each sees its frames in the order sent.
    #[tokio::test]
    async fn a_live_id_reply_reaches_both_kinds_of_subscriber_in_the_order_sent() {
        let f = super::super::stand_in::fixture();
        let owner = super::super::stand_in::owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt":"hello","send_id":"live",
            "model":{"provider":"anthropic","model":"claude-opus-5"}}),
        )
        .await
        .unwrap();
        f.handover_finished(&owner.session_ref().unwrap()).await;
        let mut opted = f.runner.subscribe(&owner, &json!({})).await.unwrap();
        opted.live_ids = true;
        let mut plain = f.runner.subscribe(&owner, &json!({})).await.unwrap();
        let control = |event: Value| json!({"kind":"control","event":event});
        let display = |event: Value| json!({"kind":"display","event":event});
        let batch = vec![
            display(json!({"type":"text_delta","live_id":"live-1","part":"0","delta":"Hel"})),
            display(json!({"type":"text_delta","live_id":"live-1","part":"0","delta":"lo"})),
            control(json!({"type":"message_started","mid":"reply","live_id":"live-1"})),
            control(json!({"type":"message_finished","mid":"reply"})),
        ];
        f.runner
            .events(
                &owner.session_ref().unwrap(),
                crate::bridge::shim_v4::EventBatch { batch, gap: false },
            )
            .await
            .unwrap();
        let seen = |frames: Vec<Value>| -> Vec<Value> {
            frames
                .into_iter()
                .map(|frame| {
                    cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&frame["event"])
                        .unwrap_or_else(|error| panic!("{error:?}: {frame}"));
                    let event = &frame["event"];
                    json!([
                        event["type"],
                        event["mid"],
                        event["live_id"],
                        event["delta"]
                    ])
                })
                .collect()
        };
        assert_eq!(
            seen(f.runner.poll(&mut opted).unwrap()),
            vec![
                json!(["text_delta", null, "live-1", "Hel"]),
                json!(["text_delta", null, "live-1", "lo"]),
                json!(["message_started", "reply", "live-1", null]),
                json!(["message_finished", "reply", null, null]),
            ]
        );
        assert_eq!(
            seen(f.runner.poll(&mut plain).unwrap()),
            vec![
                json!(["message_started", "reply", null, null]),
                json!(["text_delta", "reply", null, "Hello"]),
                json!(["message_finished", "reply", null, null]),
            ]
        );
    }

    /// A canonical display frame extending message `m`'s text part `p` by `delta`.
    fn text(delta: &str) -> Value {
        json!({"type":"text_delta","mid":"m","part":"p","delta":delta})
    }

    /// OpenCode 2 stores a reply only once its calls return, so its driver sends a call's
    /// start while the call runs. That start carries the call's name, arguments, key and
    /// run time, and the call starts and finishes once however its reply's storing and its
    /// run's end fall: storing the reply doesn't start it again, and a run that ended
    /// first (stopped, or cut off by a restart) already finished it.
    #[tokio::test]
    async fn an_opencode2_call_started_while_it_ran_starts_and_finishes_once() {
        for run_ends_first in [false, true] {
            let f = super::super::stand_in::fixture();
            let owner = super::super::stand_in::owner();
            f.call(
                &owner,
                "session.send",
                json!({"prompt":"hello","send_id":"live",
                "model":{"provider":"anthropic","model":"claude-opus-5"}}),
            )
            .await
            .unwrap();
            let reference = owner.session_ref().unwrap();
            // The prompt lands and its run starts.
            f.handover_finished(&reference).await;
            f.observe(&reference).await;
            let mut follow = f
                .runner
                .subscribe(&owner, &json!({"from": "live"}))
                .await
                .unwrap();
            let control = |event: Value| json!({"kind":"control","role":"assistant","event":event});
            // What the driver sends as the reply starts and as OpenCode runs its call.
            let batch = vec![
                control(json!({"type":"message_started","mid":"m_reply","unless_stored":true})),
                control(
                    json!({"type":"tool_started","mid":"m_reply","tool_call_id":"call_1",
                    "name":"read","arguments":{"filePath":"/x"},"started_at":1234,
                    "unless_stored":true}),
                ),
            ];
            f.runner
                .events(
                    &reference,
                    crate::bridge::shim_v4::EventBatch { batch, gap: false },
                )
                .await
                .unwrap();
            let mut events: Vec<Value> = f
                .runner
                .poll(&mut follow)
                .unwrap()
                .into_iter()
                .map(|frame| frame["event"].clone())
                .collect();
            let started = events
                .iter()
                .find(|event| event["type"] == "tool_started")
                .unwrap_or_else(|| panic!("the call didn't start while it ran: {events:?}"));
            assert_eq!(started["name"], "read", "{started}");
            assert_eq!(started["arguments"], r#"{"filePath":"/x"}"#, "{started}");
            assert_eq!(started["call_key"], "m_reply/call_1", "{started}");
            assert_eq!(started["started_at"], 1234, "{started}");
            if run_ends_first {
                let run = f
                    .runner
                    .store
                    .snapshot(&reference, |tx| tx.live_runs::<RunRecord>())
                    .unwrap()
                    .into_iter()
                    .rev()
                    .find(|run| run.state == "active")
                    .expect("the send's run is active")
                    .run_id;
                f.runner
                    .store
                    .write(&reference, |tx| {
                        record_run_end(tx, &[json!({"run_id": run, "state": "cancelled"})])
                    })
                    .unwrap();
            }
            f.host.push(json!({"id":"m_reply","type":"assistant",
                "time":{"created":1230,"completed":1240},"finish":"stop","content":[
                    {"type":"tool","id":"call_1","name":"read",
                        "time":{"created":1231,"ran":1234,"completed":1239},
                        "state":{"status":"completed","input":{"filePath":"/x"},
                            "content":[{"type":"text","text":"o"},{"type":"text","text":"k"}]}},
                    {"type":"text","text":"done"}]}));
            f.observe(&reference).await;
            events.extend(
                f.runner
                    .poll(&mut follow)
                    .unwrap()
                    .into_iter()
                    .map(|frame| frame["event"].clone()),
            );
            let kinds: Vec<&str> = events.iter().filter_map(|e| e["type"].as_str()).collect();
            let count = |kind: &str| {
                events
                    .iter()
                    .filter(|e| {
                        e["type"] == kind
                            && e["mid"] == "m_reply"
                            && (e["tool_call_id"] == "call_1" || kind.starts_with("message"))
                    })
                    .count()
            };
            assert_eq!(count("message_finished"), 1, "not stored: {kinds:?}");
            assert_eq!(count("message_started"), 1, "{kinds:?}");
            assert_eq!(count("tool_started"), 1, "{kinds:?}");
            assert_eq!(count("tool_finished"), 1, "{kinds:?}");
            let finished = events
                .iter()
                .find(|event| event["type"] == "tool_finished")
                .unwrap();
            if run_ends_first {
                assert_eq!(finished["outcome"], "cancelled", "{finished}");
            } else {
                assert_eq!(finished["outcome"], "ok", "{finished}");
                assert_eq!(finished["finished_at"], 1239, "{finished}");
                assert_eq!(finished["output_bytes"], 2, "{finished}");
            }
            assert_eq!(finished["call_key"], "m_reply/call_1", "{finished}");
        }
    }

    /// A stored failure has its text in `state.error`, not the successful result's
    /// `state.content`. Its live size includes a cut note and the newline before it.
    #[tokio::test]
    async fn an_opencode2_stored_failure_counts_its_saved_error_text() {
        let note = "[The runner cut this result: 0 more lines (10001 bytes) were left out.]";
        for error in [
            json!("The slow call failed."),
            json!({"type":"tool.execution","message":format!("{}\n{note}", "x".repeat(51_200))}),
        ] {
            let expected = error["message"]
                .as_str()
                .or_else(|| error.as_str())
                .unwrap()
                .len();
            let f = super::super::stand_in::fixture();
            let owner = super::super::stand_in::owner();
            let reference = owner.session_ref().unwrap();
            f.call(
                &owner,
                "session.send",
                json!({"prompt":"hello","send_id":"stored-error",
                    "model":{"provider":"anthropic","model":"claude-opus-5"}}),
            )
            .await
            .unwrap();
            f.handover_finished(&reference).await;
            f.observe(&reference).await;
            let mut follow = f
                .runner
                .subscribe(&owner, &json!({"from":"live"}))
                .await
                .unwrap();
            f.host.push(json!({"id":"reply","type":"assistant",
            "time":{"created":1230,"completed":1240},"finish":"stop","content":[
                {"type":"tool","id":"call_1","name":"bash",
                    "time":{"created":1231,"ran":1234,"completed":1239},
                    "state":{"status":"error","input":{"command":"true"},"error":error}}
            ]}));
            f.observe(&reference).await;
            let events: Vec<Value> = f
                .runner
                .poll(&mut follow)
                .unwrap()
                .into_iter()
                .map(|frame| frame["event"].clone())
                .collect();
            let finished = events
                .iter()
                .find(|event| event["type"] == "tool_finished")
                .unwrap_or_else(|| panic!("the stored failure did not finish: {events:?}"));
            assert_eq!(finished["outcome"], "error", "{finished}");
            assert_eq!(finished["output_bytes"], expected, "{finished}");
        }
    }

    #[tokio::test]
    async fn an_opencode2_plan_call_without_dispatch_starts_before_its_finish() {
        for run_ends_first in [false, true] {
            let f = stand_in::fixture();
            let owner = stand_in::owner();
            let reference = owner.session_ref().unwrap();
            f.call(
                &owner,
                "session.send",
                json!({"prompt":"hello", "send_id":"live",
                    "model":{"provider":"anthropic","model":"claude-opus-5"}}),
            )
            .await
            .unwrap();
            f.handover_finished(&reference).await;
            f.observe(&reference).await;
            let mut follow = f
                .runner
                .subscribe(&owner, &json!({"from": "live"}))
                .await
                .unwrap();
            let store = &f.runner.store;
            let start = json!({"type":"tool_started", "mid":"reply", "tool_call_id":"call_1",
                "name":"echo", "arguments":{"text":"hi"}, "started_at":1234});
            let run = store
                .write(&reference, |tx| {
                    let mut session = tx.session::<SessionRecord>()?.unwrap();
                    session.launch.no_tools = false;
                    session.frozen.make_mut().insert(
                        super::super::session_change::HOST_TOOLS.into(),
                        json!([{"name":"echo", "description":"Echo input", "input_schema":{}}]),
                    );
                    tx.put_session(&session, 1)?;
                    let run = tx
                        .live_runs::<RunRecord>()?
                        .into_iter()
                        .find(|run| run.state == "active")
                        .expect("the send's run is active");
                    record_canonical(
                        tx,
                        crate::runner::host::OPENCODE2,
                        &json!({"type":"message_started", "mid":"reply"}),
                        Some("assistant"),
                        1,
                    )?;
                    record_canonical(
                        tx,
                        crate::runner::host::OPENCODE2,
                        &start,
                        Some("assistant"),
                        2,
                    )?;
                    assert_eq!(tx.live_tool_ids(&run.run_id)?.len(), 1);
                    Ok(run.run_id)
                })
                .unwrap();
            let poll_call = |follow: &mut Subscription| {
                f.runner
                    .poll(follow)
                    .unwrap()
                    .into_iter()
                    .map(|frame| frame["event"].clone())
                    .filter(|event| event["tool_call_id"] == "call_1")
                    .collect::<Vec<_>>()
            };
            let early = poll_call(&mut follow);
            assert!(
                early.is_empty(),
                "the plan call started before dispatch: {early:?}"
            );

            let mut events = Vec::new();
            if run_ends_first {
                store
                    .write(&reference, |tx| {
                        record_run_end(tx, &[json!({"run_id": run, "state":"cancelled"})])
                    })
                    .unwrap();
                events = poll_call(&mut follow);
                assert_eq!(
                    events.len(),
                    2,
                    "the run ended without releasing the call: {events:?}"
                );
            }
            f.host.push(json!({"id":"reply", "type":"assistant", "finish":"stop",
                "time":{"created":1200, "completed":1300}, "content":[
                    {"type":"tool", "id":"call_1", "name":"echo",
                     "time":{"created":1201, "ran":1234, "completed":1299},
                     "state":{"status":"error", "input":{"text":"hi"}, "content":[{"type":"text", "text":"refused"}]}},
                    {"type":"text", "text":"done"}]}));
            f.observe(&reference).await;
            events.extend(poll_call(&mut follow));

            assert_eq!(events.len(), 2, "{events:?}");
            assert_eq!(events[0]["type"], "tool_started", "{events:?}");
            assert_eq!(events[0]["arguments"], r#"{"text":"hi"}"#, "{events:?}");
            assert_eq!(events[0]["started_at"], 1234, "{events:?}");
            assert!(events[0].get("schema_pin").is_none(), "{events:?}");
            assert_eq!(events[1]["type"], "tool_finished", "{events:?}");
            assert_eq!(
                events[1]["outcome"],
                if run_ends_first { "cancelled" } else { "error" },
                "{events:?}"
            );
        }
    }

    /// A reader that attaches `"live"` while a reply's call runs first gets the reply's
    /// start and the call's start, with the call's name, arguments and key, then the
    /// live display opened by a reset (runner contract §7, attach replay). Without them
    /// it would show nothing running until the call finished. A live attach with no
    /// reply in flight, before the reply starts or after it is stored, replays nothing.
    #[tokio::test]
    async fn a_live_attach_mid_step_replays_the_steps_controls_first() {
        let f = super::super::stand_in::fixture();
        let owner = super::super::stand_in::owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt":"hello","send_id":"live",
            "model":{"provider":"anthropic","model":"claude-opus-5"}}),
        )
        .await
        .unwrap();
        let reference = owner.session_ref().unwrap();
        // The prompt lands and its run starts; no reply is being written yet.
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        let frames = |subscription: &mut Subscription| -> Vec<Value> {
            f.runner
                .poll(subscription)
                .unwrap()
                .into_iter()
                .map(|frame| json!([frame["kind"], frame["event"]]))
                .collect()
        };
        let controls = |frames: &[Value]| -> Vec<Value> {
            frames
                .iter()
                .filter(|frame| frame[0] == kinds::CONTROL)
                .map(|frame| frame[1].clone())
                .collect()
        };
        let mut before = f
            .runner
            .subscribe(&owner, &json!({"from": "live"}))
            .await
            .unwrap();
        let early = frames(&mut before);
        assert_eq!(controls(&early), Vec::<Value>::new(), "{early:?}");
        let control = |event: Value| json!({"kind":"control","role":"assistant","event":event});
        let batch = vec![
            control(json!({"type":"message_started","mid":"m_reply","unless_stored":true})),
            control(
                json!({"type":"tool_started","mid":"m_reply","tool_call_id":"call_1",
                "name":"read","arguments":{"filePath":"/x"},"started_at":1234,
                "unless_stored":true}),
            ),
        ];
        f.runner
            .events(
                &reference,
                crate::bridge::shim_v4::EventBatch { batch, gap: false },
            )
            .await
            .unwrap();
        // The reader that followed from before the reply gets each start once.
        let followed = frames(&mut before);
        let kinds_of = |events: &[Value]| -> Vec<String> {
            events
                .iter()
                .map(|event| event["type"].as_str().unwrap_or_default().to_owned())
                .collect()
        };
        assert_eq!(
            kinds_of(&controls(&followed)),
            ["message_started", "tool_started"],
            "{followed:?}"
        );

        let mut mid_step = f
            .runner
            .subscribe(&owner, &json!({"from": "live"}))
            .await
            .unwrap();
        let attached = frames(&mut mid_step);
        let first_display = attached
            .iter()
            .position(|frame| frame[0] == kinds::DISPLAY)
            .unwrap_or_else(|| panic!("no display snapshot after the replay: {attached:?}"));
        assert_eq!(
            attached[first_display][1],
            json!({"type":"display_reset"}),
            "{attached:?}"
        );
        let replayed = controls(&attached[..first_display]);
        assert_eq!(
            kinds_of(&replayed),
            ["message_started", "tool_started"],
            "the step's controls come first: {attached:?}"
        );
        assert_eq!(replayed[0]["mid"], "m_reply", "{replayed:?}");
        assert_eq!(replayed[1]["tool_call_id"], "call_1", "{replayed:?}");
        assert_eq!(replayed[1]["name"], "read", "{replayed:?}");
        assert_eq!(
            replayed[1]["arguments"], r#"{"filePath":"/x"}"#,
            "{replayed:?}"
        );
        assert_eq!(replayed[1]["call_key"], "m_reply/call_1", "{replayed:?}");
        assert_eq!(
            controls(&attached[first_display..]),
            Vec::<Value>::new(),
            "{attached:?}"
        );

        // The reply is stored once its call returns: the call finishes, and nothing
        // starts it again.
        f.host.push(json!({"id":"m_reply","type":"assistant",
            "time":{"created":1230,"completed":1240},"finish":"stop","content":[
                {"type":"tool","id":"call_1","name":"read",
                    "time":{"created":1231,"ran":1234,"completed":1239},
                    "state":{"status":"completed","input":{"filePath":"/x"},
                        "content":[{"type":"text","text":"ok"}]}},
                {"type":"text","text":"done"}]}));
        f.observe(&reference).await;
        let mut seen = controls(&attached);
        seen.extend(controls(&frames(&mut mid_step)));
        let count = |kind: &str| {
            seen.iter()
                .filter(|event| event["type"] == kind && event["mid"] == "m_reply")
                .count()
        };
        assert_eq!(count("message_started"), 1, "{seen:?}");
        assert_eq!(count("tool_started"), 1, "{seen:?}");
        assert_eq!(count("tool_finished"), 1, "{seen:?}");
        assert_eq!(count("message_finished"), 1, "{seen:?}");

        // With the reply stored, no reply is in flight: a live attach replays nothing.
        let mut after = f
            .runner
            .subscribe(&owner, &json!({"from": "live"}))
            .await
            .unwrap();
        let late = frames(&mut after);
        assert_eq!(controls(&late), Vec::<Value>::new(), "{late:?}");
    }

    /// On a session that renders tags, the live lane shows the model's text cleaned of
    /// tag markers, as the transcript shows it: a marker the model is still writing is
    /// held back, and a finished one never reaches readers.
    #[test]
    fn a_tag_marker_the_model_writes_never_streams() {
        let mut state = DisplayState {
            cleaning: Cleaning::EverySign,
            ..DisplayState::default()
        };
        let mut frames = state.sender.subscribe();
        state.canonical(&text("§6"));
        state.canonical(&text("0§ Tides"));
        state.canonical(&text(" make"));
        let mut shown = String::new();
        while let Ok(frame) = frames.try_recv() {
            assert_eq!(frame["type"], "text_delta", "{frame}");
            shown.push_str(frame["delta"].as_str().unwrap());
        }
        assert_eq!(shown, "Tides make");
        assert_eq!(state.replay(false)[1]["delta"], "Tides make");
        // A session that doesn't render tags shows the model's text as written.
        let mut raw = DisplayState::default();
        let mut frames = raw.sender.subscribe();
        raw.canonical(&text("§60§ Tides"));
        assert_eq!(frames.try_recv().unwrap()["delta"], "§60§ Tides");
    }

    /// A tool call's arguments stream as written. Only the call's first chunk names the
    /// tool, so a reader knows where the call's arguments begin; after a reset, and in the
    /// text a new subscriber starts from, the first chunk names it again. A call whose first
    /// chunk came without a name doesn't stream.
    #[test]
    fn a_tool_calls_arguments_stream_and_only_their_first_chunk_names_the_tool() {
        let input = |delta: &str, name: Option<&str>| {
            let mut event = json!({"type": "tool_input_delta", "mid": "m", "part": "1",
                "tool_call_id": "call_1", "delta": delta});
            if let Some(name) = name {
                event["tool_name"] = json!(name);
            }
            event
        };
        let mut state = DisplayState {
            cleaning: Cleaning::EverySign,
            ..DisplayState::default()
        };
        let mut frames = state.sender.subscribe();
        state.canonical(&input("{\"text\":\"§6", Some("say")));
        state.canonical(&input("0§ hi\"}", Some("say")));
        let first = frames.try_recv().unwrap();
        assert_eq!(first["type"], "tool_input_delta");
        assert_eq!(first["tool_name"], "say");
        assert_eq!(first["tool_call_id"], "call_1");
        assert_eq!((&first["mid"], &first["part"]), (&json!("m"), &json!("1")));
        let second = frames.try_recv().unwrap();
        assert!(second.get("tool_name").is_none(), "{second}");
        // Arguments are shown as written, tag-like text included.
        assert_eq!(
            format!(
                "{}{}",
                first["delta"].as_str().unwrap(),
                second["delta"].as_str().unwrap()
            ),
            "{\"text\":\"§60§ hi\"}"
        );
        // A new subscriber starts from the whole text, named.
        let replay = state.replay(false);
        assert_eq!(replay[0]["type"], "display_reset");
        assert_eq!(replay[1]["tool_name"], "say");
        assert_eq!(replay[1]["delta"], "{\"text\":\"§60§ hi\"}");
        // After a reset the call streams again from a named first chunk.
        state.canonical(&json!({"type": "display_reset"}));
        assert_eq!(frames.try_recv().unwrap()["type"], "display_reset");
        state.canonical(&input("{\"text\":", Some("say")));
        assert_eq!(frames.try_recv().unwrap()["tool_name"], "say");
        // A call first seen without its name doesn't stream at all, not even once a later
        // chunk names it: those chunks are no longer its start.
        let mut unnamed = DisplayState::default();
        let mut none = unnamed.sender.subscribe();
        unnamed.canonical(&input("{", None));
        unnamed.canonical(&input("\"a\":1}", Some("say")));
        assert!(none.try_recv().is_err());
        assert!(unnamed.replay(false).len() <= 1);
    }

    /// A stored assistant message hands over by its `message_finished` event, never by a
    /// reset, so a reader keeps its words until the stored copy replaces them. Only a
    /// removed source, which leaves no stored body, resets a display that showed it.
    #[tokio::test]
    async fn a_stored_message_never_resets_the_display_and_a_removed_one_does() {
        let f = crate::runner::stand_in::fixture();
        let session = "s";
        let mut frames = {
            let mut states = f.runner.live_events.lock().unwrap();
            let state = states.entry(session.into()).or_default();
            let frames = state.sender.subscribe();
            state.canonical(&text("live"));
            frames
        };
        assert_eq!(frames.try_recv().unwrap()["type"], "text_delta");
        let finished = json!({"id":"m","type":"assistant"});
        f.runner.finish_display(session, "m", &finished);
        assert!(
            frames.try_recv().is_err(),
            "a stored message reset the display"
        );
        {
            let mut states = f.runner.live_events.lock().unwrap();
            states.get_mut(session).unwrap().canonical(&text("removed"));
        }
        assert_eq!(frames.try_recv().unwrap()["type"], "text_delta");
        f.runner.finish_display(session, "m", &Value::Null);
        assert_eq!(frames.try_recv().unwrap()["type"], "display_reset");
        // The words of a reply that its host finished stay for new readers until the reply is
        // stored, or until the next one starts.
        {
            let mut states = f.runner.live_events.lock().unwrap();
            let state = states.get_mut(session).unwrap();
            let live = |state: &DisplayState| state.replay(false).len() > 1;
            state.canonical(&text("finished"));
            state.finish_unread("m");
            assert!(live(state), "the words went before the reply was stored");
            state.next_reply("next");
            assert!(!live(state), "the words outlived the next reply's start");
            state.canonical(&text("again"));
            state.finish_unread("m");
        }
        f.runner.finish_display(session, "m", &finished);
        assert!(f.runner.live_events.lock().unwrap()[session]
            .unread
            .is_empty());
        while frames.try_recv().is_ok() {}
        f.runner.finish_display(session, "never-live", &Value::Null);
        assert!(
            frames.try_recv().is_err(),
            "a removed message holding nothing live reset the display"
        );
    }
}
