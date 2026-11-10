//! Durable session controls and the best-effort display lane share a subscription.
use super::events::RECOVERY_WAIT;
use super::*;
use cortexkit_role_llm_runner::display::Limits;
use cortexkit_role_llm_runner::subscribe::{kinds, SubscribeFrom};
use std::collections::HashMap;

const SUBSCRIBE_BATCH: usize = 256;

/// The refusal of a well-formed resume cursor the runner no longer holds. A subscriber
/// drops it, attaches `live` and reads the session's head.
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
fn step_in_flight(tx: &store::Tx<'_>) -> rusqlite::Result<Option<(u64, u64)>> {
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
    let results_later = tx
        .session::<SessionGlance>()?
        .and_then(|session| store::entry_codec::for_harness(&session.harness).ok())
        .is_some_and(|codec| codec.answer_stored_before_its_results());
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
        newest = newest.max(tx.controls_start(mid, true, &calls)?);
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
        newest = newest.max(tx.controls_start(mid, announced, &calls)?);
    }
    Ok(newest)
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
    changes: tokio::sync::watch::Receiver<u64>,
    display: tokio::sync::broadcast::Receiver<Value>,
    attach: Vec<Value>,
    replay_through: Option<Cursor>,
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
    /// Where the attach snapshot falls among ordered frames: it shows the live text as
    /// of subscribing, so ordered events before this point come before it.
    attach_order: u64,
}

impl Runner {
    /// Attach at the start, the live head, or a previously issued durable cursor.
    pub async fn subscribe(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Subscription, Refusal> {
        self.admit_session(binding, ops::SESSION_SUBSCRIBE)?;
        if let Some(name) = params.as_object().and_then(|p| {
            p.keys()
                .find(|k| !matches!(k.as_str(), "from" | "limits" | "live_ids"))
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
        let _guard = self.lock(&session_ref).await;
        // A session never written has no lineage and no events yet. As its reads answer
        // an empty page (llm-runner §4.2), its subscription is accepted and waits: it
        // follows the first lineage once a send creates it. A cursor, which such a
        // session can't have handed out, is one this runner doesn't hold.
        let (lineage, history_version) = match self.session(&session_ref)? {
            Some(session) => (session.lineage, session.history_version),
            None if resume.is_some() => return Err(cursor_expired()),
            None => (String::new(), 0),
        };
        let first = self.store.lineage_cursor(&session_ref, &lineage)?;
        let before_first = first.as_ref().map(just_before);
        // Register before reading the position so an intervening commit still wakes us.
        let changes = self.store.changes(&session_ref);
        // Read before the head, so the head is at or past every control of the step.
        let step = if matches!(from, SubscribeFrom::Live) {
            self.store.snapshot(&session_ref, step_in_flight)?
        } else {
            None
        };
        let last = self.store.last_cursor(&session_ref)?;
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
        let display = state.sender.subscribe();
        let mut attach = state.replay(live_ids);
        // The step in flight as it stands follows its replayed controls, opened by a
        // reset even when it has no live words yet (a reply whose calls are running, say).
        if step.is_some() && attach.is_empty() {
            attach.push(json!({"type":"display_reset"}));
        }
        let attach_order = state.order;
        Ok(Subscription {
            session_ref,
            after,
            binding: binding.clone(),
            changes,
            display,
            attach,
            replay_through: last,
            seq: 0,
            limits,
            lineage,
            history_version,
            invalidated: false,
            live_ids,
            attach_order,
        })
    }

    /// Follow commits without polling an idle session on a timer.
    pub async fn next_events(&self, subscription: &mut Subscription) -> Result<Vec<Value>, Error> {
        loop {
            subscription.changes.borrow_and_update();
            let before = subscription.after.clone();
            let events = self.poll_later(subscription).await?;
            if !events.is_empty() {
                return Ok(events);
            }
            if before != subscription.after {
                continue;
            }
            if subscription.changes.changed().await.is_err() {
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
                    tool_index(tx, &subscription.lineage, &page.events)
                })?;
            tool_sources(&page.harness, &page.events, live, stored)?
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
                .entries_later(&subscription.session_ref, false, |tx| {
                    tool_index(tx, &subscription.lineage, &page.events)
                })
                .await?;
            tool_sources(&page.harness, &page.events, live, stored)?
        };
        self.poll_page(subscription, page, tools)
    }

    /// The next page's events, or the frames that answer the poll at once: the gap that
    /// ends a subscription whose session moved to another history line or expired.
    fn poll_events(
        &self,
        subscription: &mut Subscription,
    ) -> Result<Result<EventPage, Vec<Value>>, Error> {
        if subscription.invalidated {
            return Err("subscription source changed; reattach".into());
        }
        let session = self.store.snapshot(&subscription.session_ref, |tx| {
            tx.session::<SessionGlance>()
        })?;
        let session_harness = session.as_ref().map(|session| session.harness.clone());
        let keys = session.as_ref().map_or_else(Default::default, |session| {
            super::call_identity::CallKeys::new(
                session.session.clone(),
                session.imported_calls.clone(),
            )
        });
        // A subscription opened before the session was written follows its first
        // lineage; any later change of lineage invalidates it as usual.
        if let Some(session) = session.as_ref() {
            if subscription.lineage.is_empty() && session.expired_at.is_none() {
                subscription.lineage = session.lineage.clone();
                subscription.history_version = session.history_version;
            }
        }
        if session.is_some_and(|session| {
            session.lineage != subscription.lineage
                || session.history_version != subscription.history_version
                || session.expired_at.is_some()
        }) {
            subscription.invalidated = true;
            subscription.seq += 1;
            return Ok(Err(vec![
                json!({"kind":"display","seq":subscription.seq,"event":{"type":"display_gap","dropped":1}}),
            ]));
        }
        let events = self.store.events_after(
            &subscription.session_ref,
            subscription.after.clone(),
            SUBSCRIBE_BATCH,
        )?;
        Ok(Ok(EventPage {
            events,
            harness: session_harness.unwrap_or_default(),
            keys,
        }))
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
            events,
            harness,
            keys,
        } = page;
        let mut result = Vec::new();
        let replaying = subscription.replay_through.as_ref().is_some_and(|through| {
            subscription
                .after
                .as_ref()
                .is_none_or(|after| after < through)
        });
        for (cursor, mut event) in events {
            if replaying
                && subscription
                    .replay_through
                    .as_ref()
                    .is_some_and(|through| &cursor > through)
            {
                break;
            }
            subscription.after = Some(cursor.clone());
            if !event["event"].is_object() {
                let legacy = event
                    .as_object_mut()
                    .and_then(|object| object.remove("event"))
                    .unwrap_or(Value::Null);
                let typed = match legacy.as_str().unwrap_or("") {
                    "run_started" => {
                        let mut started = json!({"type":"run_started","run_id":event["run_id"]});
                        if let Some(stamp) = event.get("rich_ui").filter(|stamp| !stamp.is_null()) {
                            started["rich_ui"] = stamp.clone();
                        }
                        started
                    }
                    "run_ended" => {
                        json!({"type":"run_finished","run_id":event["run_id"],"reason":event.get("reason").filter(|r| !r.is_null()).unwrap_or(&event["state"])})
                    }
                    "message" => json!({"type":"message_finished","mid":event["mid"]}),
                    _ => Value::Null,
                };
                event["runner_event"] = legacy;
                if !typed.is_null() {
                    event["event"] = typed;
                }
            }
            event["kind"] = json!(kinds::CONTROL);
            event["cursor"] = Value::Object(cursor.to_head());
            let mut tool_source = None;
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
                    if let Some((_, _, Some(key))) = &tool_source {
                        event["event"]["call_key"] = json!(key);
                    }
                }
                let pi = harness == crate::pi_head::HARNESS;
                let claude_code = harness == crate::claude_code::HARNESS;
                let mid = event["event"]["mid"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let call = event["event"]["tool_call_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let own = event["event"]["call_key"].as_str().map(str::to_owned);
                // The key the call is served under, replays included: a call a moved
                // session imported keeps its old runner's key and names that runner.
                let served = self.store.snapshot(&subscription.session_ref, |tx| {
                    let index = super::call_identity::index_of(tx);
                    let keyed = if pi && !call.is_empty() {
                        Some(keys.pi_named(&index, &mid, &call)?)
                    } else {
                        own.map(|own| keys.derived(&index, &mid, own)).transpose()?
                    };
                    let Some(keyed) = keyed else {
                        return Ok(None);
                    };
                    let pin = match super::call_identity::dispatch_of(tx, &keyed, &call, pi)? {
                        // A Claude Code call's pin is the one its MCP gate dispatched it
                        // under, kept on the gate's record of the call while that is kept,
                        // as its display row serves it.
                        None if claude_code => tx
                            .tool_call_record(&keyed.key)?
                            .filter(|record| !record.schema_pin.is_empty())
                            .map(|record| (record.provider, record.schema_pin)),
                        found => found,
                    };
                    Ok(Some((keyed, pin)))
                })?;
                if let Some((keyed, pin)) = served {
                    event["event"]["call_key"] = json!(keyed.key);
                    match keyed.carrier {
                        Some(carrier) => event["event"]["call_carrier"] = json!(carrier),
                        None => {
                            if let Some(event) = event["event"].as_object_mut() {
                                event.remove("call_carrier");
                            }
                        }
                    }
                    if let Some((_, pin)) = pin {
                        event["event"]["schema_pin"] = json!(pin);
                    }
                }
            }
            if event["event"]["type"] == "tool_started" {
                let Some((name, arguments, _)) = tool_source else {
                    subscription.invalidated = true;
                    result
                        .push(json!({"kind":"display","event":{"type":"display_gap","dropped":1}}));
                    break;
                };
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
        let controls: Vec<(Option<u64>, Value)> = result
            .into_iter()
            .map(|mut event| {
                // A `message_started` names the `live_id` its words streamed under only to
                // a subscriber that asked for live ids (runner contract `live_ids`).
                if !subscription.live_ids {
                    if let Some(event) = event.get_mut("event").and_then(Value::as_object_mut) {
                        event.remove("live_id");
                    }
                }
                (take_order(&mut event), event)
            })
            .collect();
        let mut displays: Vec<(u64, Value)> = Vec::new();
        if replay_done && !subscription.invalidated {
            subscription.replay_through = None;
            let active = self
                .live_events
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&subscription.session_ref)
                .map(|state| state.active.clone())
                .unwrap_or_default();
            displays.extend(
                std::mem::take(&mut subscription.attach)
                    .into_iter()
                    .filter(|event| event["mid"].as_str().is_none_or(|mid| active.contains(mid)))
                    .map(|event| {
                        (
                            subscription.attach_order,
                            json!({"kind":"display","event":event}),
                        )
                    }),
            );
            loop {
                match subscription.display.try_recv() {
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
                        // An ordered frame can't arrive after the control that ended its
                        // message, so only unordered text needs the live-message check.
                        if order.is_none()
                            && !event["mid"].as_str().is_none_or(|mid| active.contains(mid))
                        {
                            continue;
                        }
                        displays.push((order.unwrap_or(u64::MAX), json!({"kind":"display","event":event})));
                    }
                    Err(tokio::sync::broadcast::error::TryRecvError::Lagged(dropped)) => displays.push((u64::MAX, json!({"kind":"display","event":{"type":"display_gap","dropped":dropped}}))),
                    Err(_) => break,
                }
            }
        }
        displays.sort_by_key(|(order, _)| *order);
        let mut displays = displays.into_iter().peekable();
        let mut result: Vec<Value> = Vec::new();
        for (order, control) in controls {
            if let Some(order) = order {
                while let Some((_, display)) = displays.next_if(|(made, _)| *made < order) {
                    result.push(display);
                }
            }
            result.push(control);
        }
        result.extend(displays.map(|(_, event)| event));
        // Every frame of this page was read before this check: a frame made after a plan
        // change that dropped the caller is read after the change too, so the check sees
        // the change and nothing of the page goes out.
        if let Err(refusal) = self.admit_session(&subscription.binding, ops::SESSION_SUBSCRIBE) {
            subscription.invalidated = true;
            tracing::info!(target: "runner", session = %subscription.session_ref,
                code = %refusal.code, "a session.subscribe stream ended: its caller may no longer read the session");
            return Err(Box::new(ReadRevoked(refusal)));
        }
        for event in &mut result {
            subscription.seq += 1;
            event["seq"] = json!(subscription.seq);
        }
        Ok(result)
    }
}

/// The caller of an open subscription may no longer read its session (a plan change
/// dropped it from the readers, say): the subscription ends, and a new one is refused
/// with the same refusal.
#[derive(Debug)]
pub(crate) struct ReadRevoked(pub Refusal);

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

/// Only unfinished display parts live here; finished bodies belong to history.
pub(super) struct DisplayState {
    sender: tokio::sync::broadcast::Sender<Value>,
    /// Each live text or reasoning part's frame, its `delta` holding the whole text
    /// readers have been shown so far.
    parts: BTreeMap<(String, String), Value>,
    /// Each live part's text as the host reported it, before cleaning.
    raw: BTreeMap<(String, String), String>,
    /// Whether the model's text is cleaned of tag markers before readers see it, as
    /// the transcript cleans it: the session renders tags and does not answer its
    /// structured output as final text.
    pub(super) clean_text: bool,
    /// Live events dropped since the intake last read these counts: ones from an older
    /// source position, and text deltas for a part this state never saw.
    pub(super) dropped_old: usize,
    pub(super) dropped_unknown_part: usize,
    active: std::collections::BTreeSet<String>,
    /// Ids of messages whose `message.updated` gave a role other than `assistant` (a
    /// user's own message, say): their parts never stream, and `finish_display` removes
    /// the id once the message is finished into history.
    not_assistant: std::collections::BTreeSet<String>,
    source: Option<(String, u64)>,
    /// The last production order given to an ordered live frame or control. It starts
    /// from the clock in microseconds, so orders keep rising across a restart.
    pub(super) order: u64,
}
impl Default for DisplayState {
    fn default() -> Self {
        Self {
            order: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.as_micros() as u64),
            sender: tokio::sync::broadcast::channel(256).0,
            parts: BTreeMap::new(),
            raw: BTreeMap::new(),
            clean_text: false,
            dropped_old: 0,
            dropped_unknown_part: 0,
            active: Default::default(),
            not_assistant: Default::default(),
            source: None,
        }
    }
}
impl DisplayState {
    /// How many subscriptions are listening for this session's live frames.
    #[cfg(test)]
    pub(super) fn subscribers(&self) -> usize {
        self.sender.receiver_count()
    }

    /// The live parts a new subscriber starts from. Parts of a message not stored yet,
    /// keyed by `live_id`, go only to a subscriber that asked for them.
    fn replay(&self, live_ids: bool) -> Vec<Value> {
        if self.active.is_empty() {
            return Vec::new();
        }
        let mut replay = vec![json!({"type":"display_reset"})];
        replay.extend(
            self.parts
                .values()
                .filter(|part| part["delta"].as_str().is_some_and(|s| !s.is_empty()))
                .filter(|part| live_ids || part.get("live_id").is_none())
                .cloned(),
        );
        replay
    }
    pub(super) fn next_order(&mut self) -> u64 {
        self.order += 1;
        self.order
    }
    fn observe(&mut self, event: &Value) {
        if let (Some(id), Some(seq)) = (
            event["_source"]["id"].as_str(),
            event["_source"]["seq"].as_u64(),
        ) {
            if let Some((prior, last)) = &self.source {
                if prior == id && (seq < *last || (seq == *last && event["_snapshot"] != true)) {
                    self.dropped_old += 1;
                    return;
                }
                // A new event source (a restarted plugin or stream) makes any live parts
                // the old one left stale. If neither parts nor active messages are live,
                // a source change has nothing to clear, so no reset goes out.
                if prior != id {
                    let live = !self.parts.is_empty() || !self.active.is_empty();
                    self.parts.clear();
                    self.raw.clear();
                    self.active.clear();
                    if live {
                        let _ = self.sender.send(json!({"type":"display_reset"}));
                    }
                }
            }
            self.source = Some((id.to_owned(), seq));
        }
        let props = &event["properties"];
        match event["type"].as_str().unwrap_or("") {
            "message.updated" => {
                let Some(mid) = props["info"]["id"].as_str() else {
                    return;
                };
                if props["info"]["role"] != "assistant" {
                    // The live display streams only what the model writes. A user's own
                    // message reaches readers through the transcript, and display frames
                    // carry no role, so its text must never stream as if the model wrote it.
                    self.not_assistant.insert(mid.to_owned());
                } else if props["info"]["time"]["completed"].is_null() {
                    self.active.insert(mid.to_owned());
                }
            }
            "message.part.updated" => {
                let part = &props["part"];
                let (Some(mid), Some(id), Some(kind), Some(text)) = (
                    part["messageID"].as_str(),
                    part["id"].as_str(),
                    part["type"].as_str(),
                    part["text"].as_str(),
                ) else {
                    return;
                };
                if !matches!(kind, "text" | "reasoning") || self.not_assistant.contains(mid) {
                    return;
                }
                self.active.insert(mid.to_owned());
                self.show(mid, id, kind, text.to_owned());
            }
            "message.part.delta" => {
                let (Some(mid), Some(part), Some(delta)) = (
                    props["messageID"].as_str(),
                    props["partID"].as_str(),
                    props["delta"].as_str(),
                ) else {
                    return;
                };
                if props["field"] != "text" || self.not_assistant.contains(mid) {
                    return;
                }
                let key = (mid.to_owned(), part.to_owned());
                let kind = self.parts.get(&key).and_then(|whole| {
                    whole["type"]
                        .as_str()?
                        .strip_suffix("_delta")
                        .map(str::to_owned)
                });
                match (kind, self.raw.get(&key)) {
                    (Some(kind), Some(raw)) => {
                        let raw = format!("{raw}{delta}");
                        self.show(mid, part, &kind, raw);
                    }
                    _ => {
                        self.dropped_unknown_part += 1;
                        let _ = self.sender.send(json!({"type":"display_gap","dropped":1}));
                    }
                }
            }
            _ => {}
        }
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
                let raw = format!(
                    "{}{delta}",
                    self.raw
                        .get(&(key.to_owned(), part.to_owned()))
                        .map_or("", String::as_str)
                );
                let key = key.to_owned();
                self.active.insert(key.clone());
                self.show_as(&key, event["mid"].is_null(), part, kind, raw, Some(order));
            }
            _ => {}
        }
    }

    /// Move a message's live parts from its `live_id` to the `mid` it was stored under.
    /// A subscriber that asked for live ids already has those words and rekeys them on
    /// the `message_started` naming both; one that didn't gets them now, under `mid`.
    pub(super) fn rekey(&mut self, live_id: &str, mid: &str, order: u64) {
        let moved: Vec<(String, String)> = self
            .parts
            .keys()
            .filter(|(key, _)| key == live_id)
            .cloned()
            .collect();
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
        self.active.remove(mid);
        self.parts.retain(|(message, _), _| message != mid);
        self.raw.retain(|(message, _), _| message != mid);
    }

    /// Show a live part's text as the host now reports it: readers get only what
    /// extends the text they were shown, or a reset and the whole text when it no
    /// longer extends it.
    fn show(&mut self, mid: &str, id: &str, kind: &str, raw: String) {
        self.show_as(mid, false, id, kind, raw, None);
    }

    /// `show` for a part keyed by `mid` or, when `live`, by a `live_id`; an ordered
    /// frame carries its production order to the subscription's merge.
    fn show_as(
        &mut self,
        mid: &str,
        live: bool,
        id: &str,
        kind: &str,
        raw: String,
        order: Option<u64>,
    ) {
        let key = (mid.to_owned(), id.to_owned());
        let shown = showable(&raw, kind, self.clean_text);
        let before = self
            .parts
            .get(&key)
            .and_then(|whole| whole["delta"].as_str())
            .unwrap_or("");
        let suffix = shown.strip_prefix(before).map(str::to_owned);
        if suffix.is_none() {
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
        self.parts.insert(key.clone(), whole.clone());
        self.raw.insert(key, raw);
        if !delta.is_empty() {
            let mut chunk = whole;
            chunk["delta"] = json!(delta);
            if let Some(order) = order {
                chunk["_order"] = json!(order);
            }
            let _ = self.sender.send(chunk);
        }
    }
}

/// Whether a session's live model text is cleaned of tag markers: the same rule that
/// sets a stored reply's cleaning bit (the session renders tags and does not answer its
/// structured output as final text).
fn cleans_model_text(record: &SessionRecord) -> bool {
    record.cleans_replies()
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
fn showable(raw: &str, kind: &str, clean: bool) -> String {
    if !clean || kind != "text" {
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
    cortexkit_compaction_view::clean::clean_reply(settled).text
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
pub(super) fn record_stored_opencode2(
    tx: &mut store::Tx<'_>,
    message: &Value,
    owner: Option<&str>,
    order: Option<u64>,
) -> rusqlite::Result<()> {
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
    // A reply whose text streamed live already started then (`opencode2::driver`).
    let (_, mut state) = tx.transport()?;
    let live = state["canonical_controls"]
        .as_object_mut()
        .and_then(|controls| controls.remove(mid));
    if live.is_some() {
        tx.put_transport(&state)?;
    }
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
            .or(owner)
            .map(|run| tx.run_state::<RunRecord>(run))
            .transpose()?
            .flatten();
        let stopped = run.is_some_and(|run| run.cancel_requested || run.state == "cancelled");
        let outcome = match item["state"]["status"].as_str() {
            Some("completed") => "ok",
            _ if stopped => "cancelled",
            Some("error") => "error",
            _ => "interrupted",
        };
        // The result's length uncut, as its display row's `tool_result` holds it.
        let output_bytes: u64 = item["state"]["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .map(|text| text.len() as u64)
            .sum();
        let mut finished = json!({"type":"tool_finished","mid":mid,"tool_call_id":call,
            "outcome":outcome,"output_bytes":output_bytes});
        if let Some(at) = completed {
            finished["finished_at"] = json!(at);
        }
        if let Some(key) = &key {
            finished["call_key"] = json!(key);
        }
        message_control(tx, finished);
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
    /// The host session id and the imported calls, which a tool event's key is served
    /// by (`call_identity::CallKeys`).
    #[serde(default)]
    session: String,
    #[serde(default)]
    imported_calls: Vec<super::call_identity::ImportedCalls>,
}

/// One tool event's call name, input and call key ([`tool_sources`]). `None` for a call
/// whose message no longer holds it.
type ToolSource = Option<(String, Value, Option<String>)>;

/// The calls of a page's tool events, by `(mid, tool_call_id)`.
type ToolSources = HashMap<(String, String), ToolSource>;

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
}

/// The first half of reading the calls of the tool events in `events` ([`tool_sources`]),
/// inside the store's transaction: the sources of calls not stored yet, from their live
/// records, and the index rows of the stored messages holding the others, whose bodies
/// the caller reads from the harness after the transaction.
fn tool_index(
    tx: &store::Tx<'_>,
    lineage: &str,
    events: &[(Cursor, Value)],
) -> rusqlite::Result<(ToolSources, Vec<store::entries::Entry>)> {
    let wanted = wanted_tools(events);
    let mut live = HashMap::new();
    let mut stored = Vec::new();
    for &(mid, call) in &wanted {
        if tx.message_assignment(mid)?.is_some() {
            if !stored.contains(&mid) {
                stored.push(mid);
            }
        } else {
            let found = tx
                .live_tool(mid, call)?
                .map(|call| (call.name, call.args, call.call_key));
            live.insert((mid.to_owned(), call.to_owned()), found);
        }
    }
    let entries = if stored.is_empty() {
        Vec::new()
    } else {
        tx.entry_indexes_by_mid(lineage, &stored)?
    };
    Ok((live, entries))
}

/// Each tool event's name, input and call key, by `(mid, tool_call_id)`, for the tool
/// events in `events` a subscriber needs them for: `live` for calls not stored yet, from
/// their live records, and for stored calls from `stored`, the messages holding them,
/// read with their bodies in one call to the harness.
fn tool_sources(
    harness: &str,
    events: &[(Cursor, Value)],
    mut live: ToolSources,
    stored: Vec<store::entries::Entry>,
) -> Result<ToolSources, Error> {
    if stored.is_empty() {
        return Ok(live);
    }
    let codec = store::entry_codec::for_harness(harness)?;
    let messages: HashMap<String, Value> = stored
        .into_iter()
        .map(|entry| serde_json::from_str(&entry.raw).map(|message| (entry.mid, message)))
        .collect::<Result<_, _>>()?;
    for (mid, call) in wanted_tools(events) {
        if let Some(message) = messages.get(mid) {
            let source = codec
                .tool_call(message, call)
                .map(|found| (found.name, found.input, found.call_key));
            live.insert((mid.to_owned(), call.to_owned()), source);
        }
    }
    Ok(live)
}

/// Record one canonical control frame (`{kind: "control", event}`) from a host extension
/// that reports its own message and tool lifecycle, as Pi's does, or from OpenCode 2's
/// driver, which reports a reply's start and each of its calls' start while the reply is
/// written: the same controls `record_message` derives from OpenCode's native messages.
/// Each control goes out once per message and call, however often the extension replays
/// it after a reconnect. The extension's own run frames are dropped, since the runner
/// starts and ends runs.
///
/// This lifecycle is kept in `canonical_controls`, apart from `live_controls`, because
/// an entry there never holds the session off a run boundary: the stored entries, not
/// these hints, decide when a run is over. A run's end clears it, except an OpenCode 2
/// message one of whose calls started here: that entry stays until the message is
/// stored.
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
    match kind {
        "message_started" if recorded["started"] != true => {
            // The message's live text went out under this `live_id` before Pi stored it:
            // naming both lets a reader move those words to the stored message.
            let mut started = json!({"type":"message_started","mid":mid});
            if let Some(live_id) = canonical_live_id(event) {
                started["live_id"] = json!(live_id);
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
            let hold = if matches!(role, Some("user" | "custom")) {
                (!sender_settled(tx, mid)?).then_some(false)
            } else {
                (harness == "pi" && tx.message_assignment(mid)?.is_none()).then_some(true)
            };
            match hold {
                Some(stored_only) => {
                    recorded["held"] = json!({"event": started, "order": order});
                    if stored_only {
                        recorded["held"]["stored_only"] = json!(true);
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
            // the runner whose key the call keeps.
            let opencode2 = harness == crate::opencode2::HARNESS;
            let call_key = if call.is_empty() {
                None
            } else if harness == crate::pi_head::HARNESS {
                let session = tx
                    .session::<SessionRecord>()?
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                let keys = super::call_identity::CallKeys::of(&session);
                Some(
                    keys.pi_named(&super::call_identity::index_of(tx), mid, call)?
                        .key,
                )
            } else if opencode2 {
                Some(format!("{mid}/{call}"))
            } else {
                None
            };
            let position = recorded["tools"].as_object().map_or(0, |tools| tools.len()) as u32;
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
                if let (Some(owner), Some(name)) = (owner, event["name"].as_str()) {
                    let input = event["arguments"]
                        .as_str()
                        .and_then(|text| serde_json::from_str(text).ok())
                        .unwrap_or_else(|| event["arguments"].clone());
                    // Only the lineage is decoded: a session's record holds its whole plan,
                    // hundreds of kilobytes for a session with many tools.
                    let session = tx
                        .session::<SessionGlance>()?
                        .ok_or(rusqlite::Error::InvalidQuery)?;
                    let ordinal = tx.entry_catalog(&session.lineage)?.end;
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
                    tx.put_live_call(&owner.run_id, mid, &source)?;
                    tool["run_id"] = json!(owner.run_id);
                    kept = true;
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
                // OpenCode 2's driver sends the time OpenCode recorded the call as run.
                if let Some(at) = event["started_at"].as_u64() {
                    started["started_at"] = json!(at);
                }
                control(tx, started);
                tool["started"] = json!(true);
            }
            let tool = &mut recorded["tools"][call];
            if kind == "tool_finished" && tool["finished"] != true {
                let outcome = event["outcome"]
                    .as_str()
                    .filter(|outcome| {
                        matches!(
                            *outcome,
                            "ok" | "error" | "cancelled" | "interrupted" | "denied"
                        )
                    })
                    .unwrap_or("error");
                let mut finished = json!({"type":"tool_finished","mid":mid,"tool_call_id":call,
                    "outcome":outcome,"output_bytes":event["output_bytes"].as_u64().unwrap_or(0)});
                if let Some(key) = &call_key {
                    finished["call_key"] = json!(key);
                }
                control(tx, finished);
                tool["finished"] = json!(true);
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
/// message's once it is stored. Runs after the runner stores entries and after a delivery
/// is bound to its message. A user message's start stays held while a delivery handed to
/// the host is still waiting to be matched to the message it wrote.
pub(super) fn release_held_starts(tx: &mut store::Tx<'_>) -> rusqlite::Result<bool> {
    let (_, mut state) = tx.transport()?;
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
    let mut changed = false;
    for mid in held {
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
    Ok(changed)
}

/// Send `mid`'s held start, and its finish if that arrived meanwhile, and forget it.
fn release_held(tx: &mut store::Tx<'_>, state: &mut Value, mid: &str) -> rusqlite::Result<()> {
    let held = state["canonical_controls"][mid]["held"].take();
    let order = held["order"].as_u64().unwrap_or(0);
    tx.event(json!({"event": held["event"], "_order": order}));
    if let Some(finish) = held["finish_order"].as_u64() {
        canonical_finished(tx, mid, finish)?;
    }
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
/// lifecycle recorded ([`record_message`]).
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

/// Record the lifecycle of a Claude Code entry the runner just stored, keyed by the
/// entry's id, since its body names none. Claude Code runs an answer's calls before it
/// writes the answer, and the host stores the answer as soon as it is written whole, while
/// the calls run (`claude_code::host`): so the answer and its calls start together, and
/// each call finishes once the message holding its result is stored, which comes after.
/// Everything about an entry is known when it is stored, so it goes out at once, after the
/// words its answer streamed live:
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
fn record_anthropic(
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
            if let Some(at) = facts.and_then(|facts| facts.finished_at_ms) {
                finished["finished_at"] = json!(at);
            }
            control(tx, finished);
        }
    }
    if !ended {
        control(tx, json!({"type": "message_started", "mid": mid}));
        if message["role"] == "assistant" {
            for block in blocks.iter().filter(|block| block["type"] == "tool_use") {
                let Some(id) = block["id"].as_str() else {
                    continue;
                };
                let key = format!("{mid}/{id}");
                let mut started = json!({"type": "tool_started", "mid": mid,
                    "tool_call_id": id, "call_key": key});
                if let Some(at) = facts(id).and_then(|facts| facts.started_at_ms) {
                    started["started_at"] = json!(at);
                }
                control(tx, started);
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

/// What became of a Claude Code call as a live `tool_finished` tells it, and the size
/// of the result that says so: the outcome `run.tool_calls` lists for it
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
    let (outcome, bytes) = super::tool_calls::anthropic_outcome(settled, Some(stored), permission);
    let stopped = record.is_some_and(|record| record.withdrawal.is_some())
        || run.is_some_and(|run| run.cancel_requested || run.state == "cancelled");
    let outcome = match outcome {
        outcomes::SUCCEEDED => live::OK,
        outcomes::NOT_EXECUTED => live::DENIED,
        _ if stopped => live::CANCELLED,
        outcomes::FAILED => live::ERROR,
        _ => live::INTERRUPTED,
    };
    (outcome, bytes.unwrap_or(0))
}

/// Reconstruct lifecycle controls from the same native message used by window ingest.
/// The small pending map deduplicates hook retries until the finished entry replaces it.
/// A Claude Code entry, whose body names no id, is recorded by the id it is stored under
/// (`entry`, [`record_anthropic`]).
pub(super) fn record_message(
    tx: &mut store::Tx<'_>,
    message: &Value,
    finished: bool,
    entry: Option<&AnthropicEntry<'_>>,
) -> rusqlite::Result<()> {
    if let Some(entry) = entry {
        return record_anthropic(tx, message, entry);
    }
    let Some(mid) = message["info"]["id"].as_str() else {
        return Ok(());
    };
    if tx.source_retired(mid)? {
        return Ok(());
    }
    if finished && tx.message_assignment(mid)?.is_none() {
        tx.defer_native_input(mid, message, true)?;
    } else {
        tx.note_pending_native(mid, message)?;
    }
    let (_, mut state) = tx.transport()?;
    if !state["live_controls"].is_object() {
        state["live_controls"] = json!({});
    }
    let mut recorded = state["live_controls"][mid].take();
    if !recorded.is_object() {
        recorded = json!({"tools":{}});
    }
    // The role decides whether this entry can hold the session off a run boundary.
    if let Some(role) = message["info"]["role"].as_str() {
        recorded["role"] = json!(role);
    }
    // A user message starts only once it is stored: a reader acting on its start reads
    // its display row by `mid`, with the sender of the send that wrote it (runner
    // contract `message_senders`). The runner names a send's message before writing it,
    // so the stored row already has that sender. Until then the message stays in
    // `live_controls`, and the write that stores it sends its start and finish.
    if recorded["role"] == "user" && tx.message_assignment(mid)?.is_none() {
        state["live_controls"][mid] = recorded;
        tx.put_transport(&state)?;
        return Ok(());
    }
    if recorded["started"] != true {
        message_control(tx, json!({"type":"message_started","mid":mid}));
        recorded["started"] = json!(true);
    }
    for part in message["parts"].as_array().into_iter().flatten() {
        if part["type"] != "tool" {
            continue;
        }
        let Some(call) = part["callID"].as_str() else {
            continue;
        };
        let tool = &part["state"];
        let status = tool["status"].as_str().unwrap_or("");
        if status == "pending" || status.is_empty() {
            continue;
        }
        let position = recorded["tools"]
            .as_object()
            .into_iter()
            .flat_map(|tools| tools.values())
            .filter_map(|tool| tool["position"].as_u64())
            .max()
            .map_or(0, |position| position + 1);
        let previous = &mut recorded["tools"][call];
        if !previous.is_object() {
            *previous = json!({});
        }
        if previous["started"] != true {
            if !finished {
                let owner = message["info"]["parentID"]
                    .as_str()
                    .map(|parent| tx.mid_owner(parent))
                    .transpose()?
                    .flatten()
                    .map(|(run, _)| run)
                    .or_else(|| state["last_user_run"].as_str().map(str::to_owned))
                    .or(tx
                        .live_runs::<RunRecord>()?
                        .last()
                        .map(|run| run.run_id.clone()));
                let Some(owner) = owner else { continue };
                previous["run_id"] = json!(owner);
                let position = previous["position"].as_u64().unwrap_or(position) as u32;
                previous["position"] = json!(position);
                let (Some(name), Some(input)) = (part["tool"].as_str(), tool.get("input")) else {
                    continue;
                };
                let session = tx
                    .session::<SessionRecord>()?
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                let ordinal = tx.entry_catalog(&session.lineage)?.end;
                let source = cortexkit_role_llm_runner::tool_calls::RunToolCall::new(
                    call,
                    name,
                    input.clone(),
                    "indeterminate",
                    ordinal,
                )
                .with_position(position);
                let mut source = source;
                source.call_key = super::call_identity::key(part).map(str::to_owned);
                tx.put_live_call(&owner, mid, &source)?;
            }
            // Arguments live in the unfinished-call table or the finished window,
            // never in the durable metadata log that survives a cut.
            let mut event = json!({"type":"tool_started","mid":mid,"tool_call_id":call});
            if let Some(key) = super::call_identity::key(part) {
                event["call_key"] = json!(key);
            }
            if let Some(time) = tool["time"]["start"].as_u64() {
                event["started_at"] = json!(time);
            }
            message_control(tx, event);
            previous["started"] = json!(true);
        }
        if matches!(status, "completed" | "error") && previous["finished"] != true {
            let output = if status == "completed" {
                &tool["output"]
            } else {
                &tool["error"]
            };
            let owner = previous["run_id"]
                .as_str()
                .map(str::to_owned)
                .or(message["info"]["parentID"]
                    .as_str()
                    .map(|parent| tx.mid_owner(parent))
                    .transpose()?
                    .flatten()
                    .map(|(run, _)| run))
                .or_else(|| state["last_user_run"].as_str().map(str::to_owned));
            let run = owner
                .as_deref()
                .map(|owner| tx.run_state::<RunRecord>(owner))
                .transpose()?
                .flatten();
            let outcome = if previous["denied"] == true {
                "denied"
            } else {
                tool_outcome(tool, run.as_ref())
            };
            let mut event = json!({"type":"tool_finished","mid":mid,"tool_call_id":call,"outcome":outcome,
                "output_bytes":tool["output_bytes"].as_u64().unwrap_or_else(|| output.as_str().map_or(0, |s| s.len() as u64))});
            if let Some(key) = super::call_identity::key(part) {
                event["call_key"] = json!(key);
            }
            if let Some(time) = tool["time"]["end"].as_u64() {
                event["finished_at"] = json!(time);
            }
            message_control(tx, event);
            previous["finished"] = json!(true);
        }
    }
    if finished {
        let assigned = tx.message_assignment(mid)?;
        tx.event(json!({"event":{"type":"message_finished","mid":mid},"runner_event":"message","mid":mid,"ordinal":assigned.map(|a| a.ordinal),"role":message["info"]["role"]}));
        state["live_controls"]
            .as_object_mut()
            .expect("object")
            .remove(mid);
    } else {
        state["live_controls"][mid] = recorded;
    }
    tx.put_transport(&state)?;
    Ok(())
}

fn tool_outcome(state: &Value, run: Option<&RunRecord>) -> &'static str {
    if state["status"] == "completed" {
        return "ok";
    }
    let error = state["error"].as_str().unwrap_or("");
    if error.contains("THALAMUS_TOOL_REFUSED") || error.contains("THALAMUS_TOOL_NOT_EXECUTED") {
        "denied"
    } else if error.contains("Tool execution aborted") || error.contains("AbortError") {
        if run.is_some_and(|run| run.cancel_requested || run.state == "cancelled") {
            "cancelled"
        } else if run.is_some_and(|run| run.state == "interrupted") {
            "interrupted"
        } else {
            "error"
        }
    } else {
        "error"
    }
}

impl Runner {
    /// Overflow snapshots use the existing bounded live-message chunk transport.
    /// Their producer position prevents a delayed delta from being appended twice.
    pub(super) fn restore_live_display(&self, session: &str, message: &Value) {
        if !message["_live_source"].is_object() {
            return;
        }
        let Some(mid) = message["info"]["id"].as_str() else {
            return;
        };
        if !matches!(
            self.store
                .snapshot(session, |tx| tx.message_assignment(mid)),
            Ok(None)
        ) {
            return;
        }
        let clean_text = self
            .session(session)
            .ok()
            .flatten()
            .is_some_and(|record| cleans_model_text(&record));
        let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        let state = states.entry(session.to_owned()).or_default();
        state.clean_text = clean_text;
        state.observe(&json!({"type":"message.updated","properties":{"info":message["info"]},"_source":message["_live_source"],"_snapshot":true}));
        for part in message["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|part| part["type"] == "text" || part["type"] == "reasoning")
        {
            state.observe(&json!({"type":"message.part.updated","properties":{"part":part},"_source":message["_live_source"],"_snapshot":true}));
        }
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
            state.not_assistant.remove(mid);
            let parts = state.parts.len();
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
                let _ = state.sender.send(json!({"type":"display_reset"}));
            }
        }
    }

    pub(crate) async fn ingest_events(
        &self,
        session: &str,
        batch: crate::bridge::shim_v4::EventBatch,
    ) -> Result<(), &'static str> {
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
            .session(session)
            .map_err(super::window::unreadable!())?
            .ok_or("unknown_session")?;
        if record.expired_at.is_some() {
            return Err("expired");
        }
        if !batch.batch.is_empty() || batch.gap {
            self.host_activity(session);
        }
        if batch.batch.iter().any(|event| event["kind"].is_string()) {
            return self.ingest_canonical(session, &record, batch);
        }
        let mut late_text: BTreeMap<String, usize> = BTreeMap::new();
        let valid = self
            .store
            .write(session, |tx| {
                let (_, mut transport) = tx.transport()?;
                if transport["lineage"].is_null() {
                    // Host events can arrive before the first window open. Bind
                    // their control identities now so opening that same lineage
                    // does not mistake them for state from an older lineage.
                    transport["lineage"] = json!(record.lineage);
                    tx.put_transport(&transport)?;
                }
                let mut valid = Vec::new();
                for (index, event) in batch.batch.iter().enumerate() {
                    let props = &event["properties"];
                    let mid = props["info"]["id"]
                        .as_str()
                        .or(props["part"]["messageID"].as_str())
                        .or(props["messageID"].as_str());
                    let Some(mid) = mid else { continue };
                    let retired = tx.source_retired(mid)?;
                    let in_history = tx.message_assignment(mid)?.is_some();
                    if retired || in_history {
                        // Only a message already in history has its text in the
                        // transcript; a retired source's events are just dropped.
                        let text = event["type"] == "message.part.delta"
                            || (event["type"] == "message.part.updated"
                                && matches!(
                                    props["part"]["type"].as_str(),
                                    Some("text" | "reasoning")
                                ));
                        let text = in_history && text;
                        if text {
                            *late_text.entry(mid.to_owned()).or_default() += 1;
                        }
                        continue;
                    }
                    valid.push(index);
                    match event["type"].as_str().unwrap_or("") {
                        "message.updated" => {
                            let info = &props["info"];
                            let Some(mid) = info["id"].as_str() else {
                                continue;
                            };
                            if tx.message_assignment(mid)?.is_none() {
                                record_message(tx, &json!({"info":info,"parts":[]}), false, None)?;
                            }
                        }
                        "message.part.updated" => {
                            let part = &props["part"];
                            let Some(mid) = part["messageID"].as_str() else {
                                continue;
                            };
                            if part["type"] == "tool" && tx.message_assignment(mid)?.is_none() {
                                record_message(
                                    tx,
                                    &json!({"info":{"id":mid},"parts":[part]}),
                                    false,
                                    None,
                                )?;
                            }
                        }
                        "tool.denied" => {
                            let (Some(mid), Some(call)) =
                                (props["messageID"].as_str(), props["callID"].as_str())
                            else {
                                continue;
                            };
                            if tx.message_assignment(mid)?.is_none() {
                                let (_, mut state) = tx.transport()?;
                                state["live_controls"][mid]["tools"][call]["denied"] = json!(true);
                                tx.put_transport(&state)?;
                            }
                        }
                        _ => {}
                    }
                }
                Ok(valid)
            })
            .map_err(super::window::unreadable!())?;
        // Text events for a message already finished into history are dropped, so its
        // text reaches readers only from the transcript (events of a retired source are
        // dropped too, but aren't counted: it has no transcript text). A finished
        // message's final text update usually arrives just after it finishes, so one
        // late text event is normal; more than one is text that never streamed live.
        for (mid, events) in late_text.into_iter().filter(|(_, events)| *events > 1) {
            tracing::info!(target: "thalamus-harness.display", session, mid, events, waited_ms,
                "live text arrived after its message finished; readers get it from the transcript");
        }
        let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
        let state = states.entry(session.to_owned()).or_default();
        state.clean_text = cleans_model_text(&record);
        if batch.gap {
            let _ = state.sender.send(json!({"type":"display_gap","dropped":1}));
        }
        for index in valid {
            state.observe(&batch.batch[index]);
        }
        let (old, unknown_part) = (
            std::mem::take(&mut state.dropped_old),
            std::mem::take(&mut state.dropped_unknown_part),
        );
        drop(states);
        // A gap or a dropped event can mean live text never reached readers; normally
        // none happen.
        if batch.gap || old > 0 || unknown_part > 0 {
            tracing::info!(target: "thalamus-harness.display", session, plugin_gap = batch.gap,
                older_position = old, unknown_part, events = batch.batch.len(),
                "live display events were lost or dropped");
        }
        self.store.window_changed(session);
        Ok(())
    }

    /// Take a batch of canonical frames (`{kind, event}`) from an extension that reports
    /// its own lifecycle and live text, as Pi's does. Frames keep the batch's order:
    /// each run of controls is recorded in one write before the live text that follows
    /// it goes out, so a reader never sees text after the control that ended its
    /// message, nor a control ahead of text that came before it. Live text for a message
    /// already stored or retired is dropped, as on the OpenCode path.
    /// Send the user-message starts held for their sender once a delivery is bound to
    /// the message it wrote (runner contract `message_senders`).
    pub(crate) fn settle_held_starts(&self, session: &str) {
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

    /// Drop the live text readers were shown for `mids`, messages the runner has now
    /// stored: their stored text replaces it.
    pub(crate) fn finish_live<'a>(&self, session: &str, mids: impl Iterator<Item = &'a str>) {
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
        record: &SessionRecord,
        batch: crate::bridge::shim_v4::EventBatch,
    ) -> Result<(), &'static str> {
        if batch.gap {
            let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
            let state = states.entry(session.to_owned()).or_default();
            let _ = state.sender.send(json!({"type":"display_gap","dropped":1}));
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
                self.store
                    .write(session, |tx| {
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
                        }
                        Ok(())
                    })
                    .map_err(super::window::unreadable!())?;
                let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
                let state = states.entry(session.to_owned()).or_default();
                for (frame, (_, moved)) in run.iter().zip(&orders) {
                    let event = &frame["event"];
                    let Some(mid) = event["mid"].as_str() else {
                        continue;
                    };
                    match event["type"].as_str() {
                        Some("message_started") => {
                            if let (Some(live_id), Some(order)) = (canonical_live_id(event), moved)
                            {
                                state.rekey(live_id, mid, *order);
                            }
                        }
                        Some("message_finished") => state.finish(mid),
                        _ => {}
                    }
                }
                continue;
            }
            let shown: Vec<&Value> = self
                .store
                .snapshot(session, |tx| {
                    let mut shown = Vec::new();
                    for frame in run.iter().filter(|frame| frame["kind"] == "display") {
                        if let Some(mid) = frame["event"]["mid"].as_str() {
                            let in_history = tx.message_assignment(mid)?.is_some();
                            if in_history {
                                *late_text.entry(mid.to_owned()).or_default() += 1;
                            }
                            if in_history || tx.source_retired(mid)? {
                                continue;
                            }
                        }
                        shown.push(&frame["event"]);
                    }
                    Ok(shown)
                })
                .map_err(super::window::unreadable!())?;
            let mut states = self.live_events.lock().unwrap_or_else(|p| p.into_inner());
            let state = states.entry(session.to_owned()).or_default();
            state.clean_text = cleans_model_text(record);
            for event in shown {
                state.canonical(event);
            }
        }
        for (mid, events) in late_text.into_iter().filter(|(_, events)| *events > 1) {
            tracing::info!(target: "thalamus-harness.display", session, mid, events,
                "live text arrived after its message finished; readers get it from the transcript");
        }
        self.store.window_changed(session);
        Ok(())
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
    if finish_cut_calls(tx, &mut state, run, refusals) {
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
) -> bool {
    let Some(calls) = state
        .get_mut(ANTHROPIC_CALLS)
        .and_then(Value::as_object_mut)
    else {
        return false;
    };
    let open: Vec<String> = calls
        .iter()
        .filter(|(_, call)| call["run"] == run)
        .map(|(id, _)| id.clone())
        .collect();
    for id in &open {
        let call = calls.remove(id).unwrap_or_default();
        let key = call["key"].as_str().unwrap_or_default();
        let refusal = refusals.get(key);
        tracing::warn!(target: "runner", run, call = key, gate_recorded = refusal.is_some(),
            "a call refused at its run's step limit had no result stored when the run ended; it finishes denied with the run");
        let mut finished = json!({"type": "tool_finished", "mid": call["mid"],
            "tool_call_id": id, "outcome": cortexkit_role_llm_runner::live::tool_outcomes::DENIED,
            "output_bytes": refusal.map_or(0, |refusal| serde_json::to_vec(&refusal.content)
                .expect("a refusal is JSON").len() as u64),
            "call_key": key});
        if let Some(refusal) = refusal {
            finished["finished_at"] = json!(refusal.at_ms);
        }
        message_control(tx, finished);
    }
    !open.is_empty()
}

/// A terminal run cannot leave a live tool looking as though it is still running.
/// The host supplied no completed result or finish time for these calls.
pub(super) fn record_run_end(tx: &mut store::Tx<'_>, endings: &[Value]) -> rusqlite::Result<()> {
    if endings.is_empty() {
        return Ok(());
    }
    let (_, mut state) = tx.transport()?;
    let mut changed = false;
    for ending in endings {
        let Some(run) = ending["run_id"].as_str() else {
            continue;
        };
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
            changed |= finish_cut_calls(tx, &mut state, run, &HashMap::new());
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
            let map = if state["canonical_controls"][&mid]["tools"][&call]["started"] == true {
                "canonical_controls"
            } else {
                "live_controls"
            };
            let previous = &mut state[map][&mid]["tools"][&call];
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
    let (_, mut state) = tx.transport()?;
    if state["live_controls"][&mid]["started"] != true {
        message_control(tx, json!({"type":"message_started","mid":mid}));
    }
    event["runner_event"] = json!("message");
    event["event"] = json!({"type":"message_finished","mid":mid});
    tx.event(event);
    if let Some(pending) = state["live_controls"].as_object_mut() {
        pending.remove(&mid);
    }
    tx.put_transport(&state)?;
    Ok(())
}

#[cfg(test)]
mod display_state_tests {
    use super::*;
    use crate::bridge::shim_v4::WindowIngest;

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

    fn part(source: &str, seq: u64, text: &str) -> Value {
        json!({"type":"message.part.updated","_source":{"id":source,"seq":seq},
            "properties":{"part":{"messageID":"m","id":"p","type":"text","text":text}}})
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
                            "content":[{"type":"text","text":"ok"}]}},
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
            }
            assert_eq!(finished["call_key"], "m_reply/call_1", "{finished}");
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

    /// A source change resets the live display only when the old source left something
    /// live: with nothing live, there is nothing for a reader to drop.
    #[test]
    fn a_new_event_source_resets_only_a_display_that_holds_live_text() {
        let mut state = DisplayState::default();
        let mut frames = state.sender.subscribe();
        state.observe(
            &json!({"type":"session.status","_source":{"id":"first","seq":1},"properties":{}}),
        );
        state.observe(
            &json!({"type":"session.status","_source":{"id":"second","seq":1},"properties":{}}),
        );
        assert!(frames.try_recv().is_err(), "an empty display was reset");
        state.observe(&part("second", 2, "live"));
        assert_eq!(frames.try_recv().unwrap()["type"], "text_delta");
        state.observe(&part("third", 1, "again"));
        assert_eq!(frames.try_recv().unwrap()["type"], "display_reset");
    }

    /// On a session that renders tags, the live lane shows the model's text cleaned of
    /// tag markers, as the transcript shows it: a marker the model is still writing is
    /// held back, and a finished one never reaches readers.
    #[test]
    fn a_tag_marker_the_model_writes_never_streams() {
        let delta = |seq: u64, text: &str| {
            json!({"type":"message.part.delta","_source":{"id":"plugin","seq":seq},
                "properties":{"messageID":"m","partID":"p","field":"text","delta":text}})
        };
        let mut state = DisplayState {
            clean_text: true,
            ..DisplayState::default()
        };
        let mut frames = state.sender.subscribe();
        state.observe(&part("plugin", 1, "§6"));
        state.observe(&delta(2, "0§ Tides"));
        state.observe(&delta(3, " make"));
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
        raw.observe(&part("plugin", 1, "§60§ Tides"));
        assert_eq!(frames.try_recv().unwrap()["delta"], "§60§ Tides");
    }

    /// A user's own message never streams on the live display: display frames carry no
    /// role, so a reader would draw its text as the model's.
    #[test]
    fn a_user_message_never_streams_on_the_live_display() {
        let mut state = DisplayState::default();
        let mut frames = state.sender.subscribe();
        state.observe(
            &json!({"type":"message.updated","_source":{"id":"plugin","seq":1},
            "properties":{"info":{"id":"m","role":"user","time":{"created":1}}}}),
        );
        state.observe(&part("plugin", 2, "the user's own words"));
        state.observe(
            &json!({"type":"message.part.delta","_source":{"id":"plugin","seq":3},
            "properties":{"messageID":"m","partID":"p","field":"text","delta":" and more"}}),
        );
        assert!(
            frames.try_recv().is_err(),
            "a user message streamed on the live display"
        );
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
            state.observe(&part("plugin", 1, "live"));
            frames
        };
        assert_eq!(frames.try_recv().unwrap()["type"], "text_delta");
        let finished = json!({"info":{"id":"m","role":"assistant"}});
        f.runner.finish_display(session, "m", &finished);
        assert!(
            frames.try_recv().is_err(),
            "a stored message reset the display"
        );
        {
            let mut states = f.runner.live_events.lock().unwrap();
            states
                .get_mut(session)
                .unwrap()
                .observe(&part("plugin", 2, "removed"));
        }
        assert_eq!(frames.try_recv().unwrap()["type"], "text_delta");
        f.runner.finish_display(session, "m", &Value::Null);
        assert_eq!(frames.try_recv().unwrap()["type"], "display_reset");
        f.runner.finish_display(session, "never-live", &Value::Null);
        assert!(
            frames.try_recv().is_err(),
            "a removed message holding nothing live reset the display"
        );
    }
}
