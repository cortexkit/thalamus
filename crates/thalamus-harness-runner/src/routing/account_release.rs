//! `account_release` withdraws a question, not an admission the runner started.
use super::{
    drain_deadline, outbox, pause, AccountForError, DrainDeadline, Provider, Relay, TIMEOUT,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};
use tokio::time::Instant;

pub(super) const KIND: &str = "account_release";
pub(super) const METHOD: &str = "route.account_release";

#[cfg(test)]
mod tests;

pub(super) fn unanswered<T>(
    result: &Result<Result<T, AccountForError>, tokio::time::error::Elapsed>,
) -> bool {
    match result {
        Err(_) | Ok(Err(AccountForError::Unavailable)) => true,
        Ok(Err(AccountForError::Refused(body))) => !body["code"].is_string(),
        // These daemon errors can arrive after the question reached routing.
        // Refusing to open the channel in the first place doesn't lose a reply.
        Ok(Err(AccountForError::Away { code, .. })) => {
            super::live::DAEMON_ROUTE_CODES.contains(&code.as_str())
        }
        _ => false,
    }
}

/// Internal run-summary metadata, omitted when empty. Older runners ignore it
/// and may drop it when rewriting the run; in that case a reservation expires
/// at routing instead of being returned early.
const PATH: &str = "$.open_account_questions";
type Questions = BTreeMap<String, Unresolved>;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct Unresolved {
    module: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    repeat_after_ms: Option<u64>,
}

type RunKey = (String, String);
pub(super) type InFlight = BTreeMap<RunKey, BTreeMap<String, ActiveQuestion>>;

#[derive(Default)]
pub(super) struct ActiveQuestion {
    calls: usize,
    admitted: bool,
    deadline_ms: u64,
}

/// A selection future can be dropped on a request abort. Keep the question
/// registered until it is answered or dropped, so a concurrent stop cannot release
/// an earlier ask under this id while its retry is still on the wire.
pub(super) struct Question {
    relay: Arc<Relay>,
    run: RunKey,
    id: String,
    unresolved: Unresolved,
    fork: bool,
    active: bool,
}

impl Question {
    pub(super) fn sent(
        relay: &Arc<Relay>,
        (session, run): (&str, &str),
        id: &str,
        module: &str,
        deadline: Instant,
        fork: bool,
    ) -> Option<Self> {
        if relay
            .provider
            .cached_capabilities(module)
            .is_some_and(|listed| !listed.contains(KIND))
        {
            return None;
        }
        Some(Self::new(relay, (session, run), id, module, deadline, fork))
    }

    pub(super) fn for_key(
        relay: &Arc<Relay>,
        run: (&str, &str),
        id: &str,
        module: &str,
        deadline: Instant,
    ) -> Self {
        // Even a router without a release method can return a hold that needs to go back.
        Self::new(relay, run, id, module, deadline, false)
    }

    fn new(
        relay: &Arc<Relay>,
        (session, run): (&str, &str),
        id: &str,
        module: &str,
        deadline: Instant,
        fork: bool,
    ) -> Self {
        // Use the outbox's wall-clock anchor (not the run's logical clock). Round
        // up so a deadline with fractional milliseconds is never shortened.
        let left = deadline.saturating_duration_since(Instant::now());
        let repeat_after_ms = relay
            .outbox
            .now_ms()
            .saturating_add(left.as_millis() as u64 + 1);
        let run = (session.to_owned(), run.to_owned());
        if !fork {
            let mut flights = relay
                .in_flight_questions
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let active = flights
                .entry(run.clone())
                .or_default()
                .entry(id.to_owned())
                .or_default();
            active.calls += 1;
            active.deadline_ms = active.deadline_ms.max(repeat_after_ms);
        }
        Self {
            relay: relay.clone(),
            run,
            id: id.into(),
            fork,
            active: true,
            unresolved: Unresolved {
                module: module.into(),
                repeat_after_ms: Some(repeat_after_ms),
            },
        }
    }

    /// Returns true if any overlapping ask under this id installed its admission.
    fn unregister(&mut self, admitted: bool) -> bool {
        self.active = false;
        let mut was_admitted = admitted;
        if !self.fork {
            let mut flights = self
                .relay
                .in_flight_questions
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if let Some(ids) = flights.get_mut(&self.run) {
                if let Some(active) = ids.get_mut(&self.id) {
                    active.admitted |= admitted;
                    was_admitted = active.admitted;
                    active.calls -= 1;
                    if active.calls == 0 {
                        ids.remove(&self.id);
                    }
                }
                if ids.is_empty() {
                    flights.remove(&self.run);
                }
            }
        }
        was_admitted
    }

    /// Once the start is queued, its store transaction removes the question.
    pub(super) fn admitted(mut self) {
        self.unregister(true);
    }

    pub(super) fn mark_answered(&mut self) {
        self.unresolved.repeat_after_ms = None;
    }

    /// Record the release obligation before placing a provisional admission. If the
    /// runner dies before it reads the answer, a later stop still knows what to give back.
    pub(super) fn remember_before_send(&self) -> Result<bool, crate::Error> {
        let relay = &self.relay;
        let _order = relay.order();
        Ok(relay.outbox.store().with_conn_fenced(|tx| {
            if abandoned_key(tx, &self.id)? {
                return Ok(false);
            }
            let Some((false, mut questions)) = read_summary(tx, &self.run, false)? else {
                return Ok(false);
            };
            let question = questions.entry(self.id.clone()).or_default();
            question.module.clone_from(&self.unresolved.module);
            question.repeat_after_ms = question
                .repeat_after_ms
                .max(self.unresolved.repeat_after_ms);
            write_questions(tx, &self.run, &questions)?;
            Ok(true)
        })?)
    }

    pub(super) async fn finish(mut self, remember: bool, unanswered: bool) {
        let _ = tokio::task::spawn_blocking(move || self.settle(remember, unanswered, false)).await;
    }

    pub(super) async fn expired(mut self) {
        let _ = tokio::task::spawn_blocking(move || self.settle(false, false, true)).await;
    }

    fn settle(&mut self, remember: bool, unanswered: bool, expired: bool) {
        let relay = self.relay.clone();
        let _order = relay.order();
        let admitted = self.unregister(false);
        let remember = remember && !admitted;
        if !unanswered {
            self.unresolved.repeat_after_ms = None;
        }
        if self.fork {
            if remember {
                relay.store_starts();
                relay.queue_account_releases(
                    &self.run,
                    Some((&self.id, &self.unresolved)),
                    None,
                    true,
                );
            }
        } else {
            // A previously unanswered retry may still be owed even when this answer
            // needs no release of its own. Run finish waits on the last in-flight ask.
            relay.store_starts();
            relay.queue_account_releases(
                &self.run,
                remember.then_some((&self.id, &self.unresolved)),
                expired.then_some(self.id.as_str()),
                false,
            );
        }
    }
}

impl Drop for Question {
    fn drop(&mut self) {
        if self.active {
            let mut question = Self {
                relay: self.relay.clone(),
                run: self.run.clone(),
                id: self.id.clone(),
                unresolved: self.unresolved.clone(),
                fork: self.fork,
                active: true,
            };
            self.active = false;
            tokio::task::spawn_blocking(move || question.settle(true, true, false));
        }
    }
}

fn read_summary(
    tx: &Connection,
    run: &RunKey,
    retiring: bool,
) -> rusqlite::Result<Option<(bool, Questions)>> {
    let row = tx.query_row(
        "SELECT COALESCE(json_extract(summary,'$.state') NOT IN ('pending','active'),0),json_extract(summary,?3)
         FROM harness_runner_run r WHERE session_ref=?1 AND run_id=?2
           AND (?4 OR NOT EXISTS(SELECT 1 FROM harness_runner_session s WHERE s.session_ref=r.session_ref
               AND json_extract(s.record,'$.expired_at') IS NOT NULL
               AND json_extract(s.record,'$.lineage')=json_extract(r.summary,'$.lineage')))",
        params![run.0, run.1, PATH, retiring],
        |row| Ok((row.get(0)?, row.get::<_, Option<String>>(1)?)),
    ).optional()?;
    row.map(|(ended, raw)| {
        let questions = raw
            .map_or(Ok(Questions::new()), |raw| serde_json::from_str(&raw))
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    1,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?;
        Ok((ended, questions))
    })
    .transpose()
}

fn write_questions(tx: &Connection, run: &RunKey, questions: &Questions) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE harness_runner_run SET summary=CASE WHEN ?4 IS NULL THEN json_remove(summary,?3)
             ELSE json_set(summary,?3,json(?4)) END WHERE session_ref=?1 AND run_id=?2",
        params![
            run.0,
            run.1,
            PATH,
            (!questions.is_empty()).then(|| json!(questions).to_string())
        ],
    )?;
    Ok(())
}

/// The pause from an earlier build may be the only durable copy of this question.
/// Save it when the run's terminal write is about to replace the pause. A
/// continuation uses an existing admission, which is finished by observation.
pub(crate) fn keep_terminal_pause(
    tx: &Connection,
    session: &str,
    run: &str,
) -> rusqlite::Result<()> {
    let run = (session.to_owned(), run.to_owned());
    if let Some(id) = paused_card(tx, &run)? {
        let (_, mut questions) =
            read_summary(tx, &run, false)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        if let std::collections::btree_map::Entry::Vacant(entry) = questions.entry(id) {
            entry.insert(Unresolved::default());
            write_questions(tx, &run, &questions)?;
        }
    }
    Ok(())
}

fn paused_card(tx: &Connection, run: &RunKey) -> rusqlite::Result<Option<String>> {
    let id: Option<String> = tx
        .query_row(
            "SELECT json_extract(summary,'$.restart.routing_spend.question.admission_id')
         FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2
           AND json_extract(summary,'$.restart.routing_spend.question.mode') IS NOT 'continue'
           AND json_type(summary,'$.restart.routing_spend.spend_limit.card_id')='text'",
            params![run.0, run.1],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten();
    if let Some(id) = id {
        if !is_admitted(tx, run, &id)? {
            return Ok(Some(id));
        }
    }
    Ok(None)
}

fn is_admitted(tx: &Connection, run: &RunKey, id: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_routing_admissions
         WHERE session_ref=?1 AND run_id=?2 AND admission_id=?3)",
        params![run.0, run.1, id],
        |row| row.get(0),
    )
}

pub(super) fn forget_admitted(
    tx: &Connection,
    session: &str,
    run: &str,
    id: &str,
) -> rusqlite::Result<()> {
    let run = (session.to_owned(), run.to_owned());
    if let Some((_, mut questions)) = read_summary(tx, &run, false)? {
        if questions.remove(id).is_some() {
            write_questions(tx, &run, &questions)?;
        }
    } else {
        // A re-ask can get an admission while retirement is erasing the run.
        // The late finish owns it; cancel any release staged by retirement.
        tx.execute(
            "UPDATE harness_runner_routing_outbox SET params=json_set(params,'$.cancelled',1)
                    WHERE event_id=?1 AND kind=?2",
            params![format!("{id}:{KIND}"), KIND],
        )?;
    }
    Ok(())
}

fn insert(
    tx: &Connection,
    run: &str,
    id: &str,
    question: &Unresolved,
    now: u64,
    after_flight: Option<u64>,
) -> rusqlite::Result<usize> {
    let mut params =
        json!({"admission_id": id, "run_id": run, "repeat_after_ms": question.repeat_after_ms});
    if let Some(due) = after_flight {
        params["after_flight_ms"] = json!(due);
    }
    // Older senders read any text kind and JSON object. They send this as an
    // observation, which routing refuses because it is not an observation.
    // An older pause doesn't record a destination. If this fallback address doesn't
    // resolve, a sender from before account releases re-discovers the router.
    let module = if question.module.is_empty() {
        "routing"
    } else {
        &question.module
    };
    tx.execute(
        "INSERT OR IGNORE INTO harness_runner_routing_outbox(event_id,module,kind,params,stored_at_ms)
         VALUES (?1,?2,?3,?4,?5)",
        params![format!("{id}:{KIND}"), module, KIND, params.to_string(), now as i64],
    )
}

pub(crate) fn abandoned_key(tx: &Connection, id: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_routing_outbox
          WHERE event_id=?1 AND json_extract(params,'$.abandoned_key')=1)",
        [format!("{id}:{KIND}")],
        |row| row.get(0),
    )
}

pub(super) fn bind_abandoned_key(
    tx: &Connection,
    id: &str,
    verdict: Option<&str>,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE harness_runner_routing_outbox SET
         params=json_set(params,'$.abandoned_key',1,'$.abandoned_verdict',?2)
         WHERE event_id=?1",
        params![format!("{id}:{KIND}"), verdict],
    )?;
    Ok(())
}

pub(crate) fn returned_abandoned_hold(
    tx: &Connection,
    request: &str,
    hold: &super::PlacedHold,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE harness_runner_routing_outbox SET
         params=json_set(params,'$.after_budget_hold',?2,'$.budget_owner',?3)
         WHERE kind=?4 AND json_extract(params,'$.abandoned_verdict')=?1",
        params![request, hold.hold_id, hold.owner(), KIND],
    )?;
    Ok(())
}

pub(super) fn terminal_runs(
    store: &cortexkit_store::SqliteStore,
) -> Result<Vec<RunKey>, crate::Error> {
    Ok(store.with_read(|tx| {
        tx.prepare(
            "SELECT session_ref, run_id FROM harness_runner_run
                    WHERE json_type(summary,?1)='object'
                      AND json_extract(summary,'$.state') NOT IN ('pending','active')",
        )?
        .query_map([PATH], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
    })?)
}

impl Relay {
    /// Called in the same write as the phase change, under `order`. Keep the old
    /// address on the release and let any in-flight answer return its hold first.
    pub(super) fn abandon_key_question(
        &self,
        tx: &Connection,
        (session, run): (&str, &str),
        id: &str,
        module: &str,
    ) -> rusqlite::Result<usize> {
        let run = (session.to_owned(), run.to_owned());
        let Some((_, mut questions)) = read_summary(tx, &run, false)? else {
            return Ok(0);
        };
        let flight = self
            .in_flight_questions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&run)
            .and_then(|ids| ids.get(id))
            .map(|active| active.deadline_ms);
        let found = questions.remove(id);
        if found.is_none() && flight.is_none() {
            return Ok(0);
        }
        let mut question = found.unwrap_or_default();
        question.module = module.to_owned();
        question.repeat_after_ms = question.repeat_after_ms.max(flight);
        let inserted = insert(tx, &run.1, id, &question, self.outbox.now_ms(), flight)?;
        bind_abandoned_key(tx, id, None)?;
        write_questions(tx, &run, &questions)?;
        Ok(inserted)
    }

    pub(super) fn release_unstarted_model(&self, admission: &super::Admitted) {
        self.queue_account_releases(
            &(
                admission.session.clone().unwrap_or_default(),
                admission.run.clone(),
            ),
            Some((
                &admission.id,
                &Unresolved {
                    module: admission.module.clone(),
                    repeat_after_ms: None,
                },
            )),
            None,
            true,
        );
    }

    /// Called under `order`, after any observations already decided for this run.
    fn queue_account_releases(
        &self,
        run: &RunKey,
        remember: Option<(&str, &Unresolved)>,
        forget: Option<&str>,
        fork: bool,
    ) {
        let now = self.outbox.now_ms();
        let result = self.outbox.commit_external(|| {
            let summary = if fork {
                None
            } else {
                self.outbox
                    .store()
                    .with_read(|tx| read_summary(tx, run, false))?
            };
            let Some((ended, questions)) = summary else {
                let Some((id, question)) = remember else {
                    return Ok(((), 0));
                };
                let inserted = self
                    .outbox
                    .store()
                    .with_conn_fenced(|tx| insert(tx, &run.1, id, question, now, None))?;
                return Ok(((), inserted));
            };
            if remember.is_none()
                && (!ended || questions.is_empty())
                && forget.is_none_or(|id| !questions.contains_key(id))
            {
                return Ok(((), 0));
            }
            let inserted = self.outbox.store().with_conn_fenced(|tx| {
                let Some((ended, mut questions)) = read_summary(tx, run, false)? else {
                    return remember.map_or(Ok(0), |(id, question)| {
                        insert(tx, &run.1, id, question, now, None)
                    });
                };
                let old_len = questions.len();
                let mut changed = false;
                if let Some(id) = forget {
                    questions.remove(id);
                }
                if let Some((id, question)) = remember {
                    if !is_admitted(tx, run, id)? && !abandoned_key(tx, id)? {
                        let entry = questions
                            .entry(id.to_owned())
                            .or_insert_with(|| question.clone());
                        entry.repeat_after_ms = entry.repeat_after_ms.max(question.repeat_after_ms);
                        entry.module.clone_from(&question.module);
                        changed = true;
                    }
                }
                let mut inserted = 0;
                if ended {
                    let flights = self
                        .in_flight_questions
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    let sending = flights.get(run);
                    let mut settled = Vec::new();
                    for (id, question) in &questions {
                        if sending.is_some_and(|ids| ids.contains_key(id)) {
                            continue;
                        }
                        inserted += insert(tx, &run.1, id, question, now, None)?;
                        settled.push(id.clone());
                    }
                    for id in settled {
                        questions.remove(&id);
                    }
                }
                if changed || questions.len() != old_len {
                    write_questions(tx, run, &questions)?;
                }
                Ok(inserted)
            })?;
            Ok(((), inserted))
        });
        if let Err(error) = result {
            tracing::warn!(target: "routing", session_ref = run.0, run_id = run.1, %error, "could not store abandoned account questions");
        }
    }

    pub(super) fn release_terminal_questions(&self, run: &RunKey) {
        self.queue_account_releases(run, None, None, false);
    }
}

pub(in crate::routing) fn store_after_budget_release(
    tx: &Connection,
    module: &str,
    run: &str,
    admission: &str,
    hold: Option<&super::PlacedHold>,
    now: u64,
) -> rusqlite::Result<usize> {
    let question = Unresolved {
        module: module.to_owned(),
        repeat_after_ms: None,
    };
    let inserted = insert(tx, run, admission, &question, now, None)?;
    if let Some(hold) = hold {
        tx.execute(
            "UPDATE harness_runner_routing_outbox SET
                params=json_set(params,'$.after_budget_hold',?2,'$.budget_owner',?3)
             WHERE event_id=?1",
            params![format!("{admission}:{KIND}"), hold.hold_id, hold.owner()],
        )?;
    }
    Ok(inserted)
}

pub(in crate::routing) fn wait_for_budget_verdict(
    tx: &Connection,
    admission: &str,
    until: u64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE harness_runner_routing_outbox SET
         params=json_set(params,'$.after_budget_verdict_ms',?2)
         WHERE event_id=?1",
        params![format!("{admission}:{KIND}"), until as i64],
    )?;
    Ok(())
}

impl Relay {
    /// A terminal run queues its provisional release in the run write, outside the
    /// ordinary outbox push. Let the reader look past its in-memory queue for that row.
    pub(crate) fn wake_provisional_releases(&self) {
        let _ = self.outbox.commit_external(|| Ok(((), 1)));
    }
}

/// A retired chat erases its runs rather than storing terminal run records. Move
/// its questions into the outbox before the tombstone fences the run rows.
pub(crate) struct Retirement {
    flight_deadlines: BTreeMap<(String, String), u64>,
    now_ms: u64,
}

impl Relay {
    pub(crate) fn commit_account_retirement(
        &self,
        session: &str,
        commit: impl FnOnce(Option<&Retirement>) -> Result<usize, crate::Error>,
    ) -> Result<(), crate::Error> {
        let _order = self.order();
        self.store_starts();
        let flight_deadlines = self
            .in_flight_questions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|((found, _), _)| found == session)
            .flat_map(|((_, run), ids)| {
                ids.iter()
                    .map(|(id, active)| ((run.clone(), id.clone()), active.deadline_ms))
            })
            .collect();
        let retire = Retirement {
            flight_deadlines,
            now_ms: self.outbox.now_ms(),
        };
        self.outbox
            .commit_external(|| Ok(((), commit(Some(&retire))?)))
    }
}

pub(crate) fn retire_questions(
    tx: &Connection,
    session: &str,
    lineage: &str,
    retirement: Option<&Retirement>,
) -> rusqlite::Result<usize> {
    // Journal replay can run against a snapshot that predates the outbox.
    if !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='harness_runner_routing_outbox')",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        return Ok(0);
    }
    let now = retirement.map_or_else(|| crate::now().0, |retirement| retirement.now_ms);
    let runs = tx.prepare("SELECT run_id FROM harness_runner_run WHERE session_ref=?1
                           AND json_extract(summary,'$.lineage')=?2
                           AND (json_type(summary,?3)='object' OR (json_extract(summary,'$.state') IN ('pending','active')
                           AND json_type(summary,'$.restart.routing_spend.spend_limit.card_id')='text'))")?
        .query_map(params![session, lineage, PATH], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut inserted = 0;
    for run in runs {
        let run = (session.to_owned(), run);
        let Some((ended, mut questions)) = read_summary(tx, &run, true)? else {
            continue;
        };
        if !ended {
            if let Some(id) = paused_card(tx, &run)? {
                questions.entry(id).or_default();
            }
        }
        for (id, mut question) in questions {
            if !is_admitted(tx, &run, &id)? {
                let after_flight = retirement.and_then(|retired| {
                    retired
                        .flight_deadlines
                        .get(&(run.1.clone(), id.clone()))
                        .copied()
                });
                question.repeat_after_ms = question.repeat_after_ms.max(after_flight);
                inserted += insert(tx, &run.1, &id, &question, now, after_flight)?;
            }
        }
    }
    Ok(inserted)
}

enum SendRelease {
    Answered,
    Unsupported,
    Away,
}

async fn send(provider: &dyn Provider, row: &outbox::Row) -> SendRelease {
    let bound = row.observation.params["abandoned_key"] == 1;
    let result = tokio::time::timeout(TIMEOUT, async {
        let target = provider.target().await;
        let former =
            bound && !matches!(&target, Ok((module, _)) if module == &row.observation.module);
        let module = if former {
            // A provisional key placement belongs to its original router. If that
            // router is gone, the placement expires there rather than moving here.
            row.observation.module.clone()
        } else {
            let (module, listed) = target.map_err(|_| ())?;
            let supported = match listed {
                Some(listed) => listed.contains(KIND),
                None => match provider.wait_capabilities(&module).await {
                    Some(listed) => listed.contains(KIND),
                    None => provider
                        .lists_capability(&module, KIND)
                        .await
                        .map_err(|_| ())?,
                },
            };
            if !supported {
                return Ok::<_, ()>(SendRelease::Unsupported);
            }
            module
        };
        let id = &row.observation.params["admission_id"];
        // The run's session may already have been deleted. The runner's authenticated
        // identity and the admission id are enough for routing to match the question.
        let reply = provider
            .call(&module, METHOD, json!({"admission_id": id}))
            .await;
        Ok(match reply {
            Ok(answer)
                if answer["release"]["admission_id"] == *id
                    && answer["release"]["released"].is_boolean()
                    && answer["release"]["lease_ended"].is_boolean()
                    && answer["release"]
                        .get("state")
                        .is_some_and(|state| state.is_null() || state.is_string()) =>
            {
                SendRelease::Answered
            }
            Err(super::CallFailure::Refused(body))
                if body["code"].as_str().is_some_and(|code| {
                    code != super::NOT_READY
                        && super::retry_class(code, &body["detail"]) == super::RetryClass::Permanent
                }) =>
            {
                SendRelease::Answered
            }
            _ if former => SendRelease::Unsupported,
            _ => SendRelease::Away,
        })
    })
    .await;
    match result {
        Ok(Ok(reply)) => reply,
        // A missing former owner cannot keep other releases waiting behind this one.
        _ if bound => SendRelease::Unsupported,
        _ => SendRelease::Away,
    }
}

/// Send this row or leave it for its next eligible attempt. False means the
/// relay's shutdown deadline passed before the row could be settled.
pub(super) async fn deliver(
    transport: &dyn Provider,
    outbox: &Arc<outbox::Outbox>,
    row: outbox::Row,
    backoff: &mut Option<std::time::Duration>,
    stopping: &mut tokio::sync::watch::Receiver<DrainDeadline>,
) -> bool {
    let waiting = row.clone();
    let unblocked = outbox
        .storage(move |outbox| {
            if waiting.observation.params["cancelled"] == 1 {
                outbox.remove(&waiting)?;
                return Ok(false);
            }
            if let Some(due) = waiting.observation.params["after_flight_ms"]
                .as_u64()
                .filter(|due| *due > outbox.now_ms())
            {
                outbox.defer_release(&waiting, due, false)?;
                return Ok(false);
            }
            if let Some(due) = outbox.earlier_reply_retry(&waiting)? {
                outbox.defer_release(&waiting, due.saturating_add(1), false)?;
                return Ok(false);
            }
            if let Some(until) = waiting.observation.params["after_budget_verdict_ms"].as_u64() {
                if until > outbox.now_ms() {
                    outbox.defer_release(&waiting, until, false)?;
                    return Ok(false);
                }
            }
            if let Some(hold) = waiting.observation.params["after_budget_hold"].as_str() {
                let owner = waiting.observation.params["budget_owner"].as_str();
                let owed = outbox.store().with_read(|conn| {
                    conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM harness_runner_budget_release WHERE
                          hold_id=?1 AND COALESCE(owner,?3)=?2)",
                        params![hold, owner, super::LEGACY_BUDGET_OWNER],
                        |row| row.get::<_, bool>(0),
                    )
                })?;
                if owed {
                    outbox.defer_release(&waiting, outbox.now_ms().saturating_add(100), false)?;
                    return Ok(false);
                }
            }
            Ok(true)
        })
        .await;
    match unblocked {
        Ok(false) => return true,
        Ok(true) => {}
        Err(error) => {
            tracing::warn!(target: "routing", event_id = %row.observation.event_id, %error, "could not check ordering for an account release");
            return pause(backoff, stopping).await;
        }
    }
    let result = tokio::select! {
        biased;
        result = send(transport, &row) => result,
        () = drain_deadline(stopping) => return false,
    };
    let repeat = match result {
        SendRelease::Away => return pause(backoff, stopping).await,
        SendRelease::Answered => row.observation.params["repeat_after_ms"].as_u64(),
        SendRelease::Unsupported => None,
    };
    let event_id = row.observation.event_id.clone();
    if let Err(error) = outbox
        .storage(move |outbox| match repeat {
            Some(due) => outbox.defer_release(&row, due, true),
            None => outbox.remove(&row),
        })
        .await
    {
        tracing::warn!(target: "routing", event_id, %error, "could not record the account release answer");
        return pause(backoff, stopping).await;
    }
    *backoff = None;
    true
}
