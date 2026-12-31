use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection};

use super::{
    continuation::ExhaustedAccount, request_reports::Route, Admission, Admitted, Choice, Relay,
    RunEnd, Selection,
};

pub(super) type ByRun = BTreeMap<(String, String), RunAdmissions>;

#[derive(Default)]
pub(super) struct RunAdmissions {
    pub held: Vec<Admitted>,
    /// Admission IDs by the provider and model the host asked for. Restored admissions
    /// can still receive reports and be released, but can't answer a new question.
    pub reusable: BTreeMap<(String, String), String>,
    /// Evidence from a quota report matched to the account routing admitted.
    pub exhausted: Option<(String, ExhaustedAccount)>,
    pub prepaid: Option<super::prepaid::Stop>,
    pub limit_event: Option<Route>,
}

impl RunAdmissions {
    pub fn forget_credential(&mut self, credential: &str) {
        self.reusable.retain(|_, id| {
            !self
                .held
                .iter()
                .any(|a| a.id == *id && a.account.credential_id == credential)
        });
    }
}

impl Relay {
    /// The reminder may use the last main admission, but it may not choose another. Where
    /// nobody chooses accounts, it goes out as the run's other requests did.
    pub(crate) fn answer_check_choice(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        candidates: Option<&serde_json::Value>,
    ) -> Option<Selection> {
        let key = (session.to_owned(), run.to_owned());
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let Some(admitted) = admissions.get_mut(&key).and_then(|record| {
            let held = record.held.iter_mut().rev();
            held.into_iter()
                .find(|admitted| !admitted.side && !admitted.awaiting_model_request)
        }) else {
            let unrouted = self.unrouted.lock().unwrap_or_else(|p| p.into_inner());
            return unrouted
                .get(&key)
                .filter(|run| run.host_chooses.load(Ordering::Relaxed))
                .map(|_| Selection::of(Admission::NoRouter));
        };
        if admitted.provider != provider || admitted.model != model {
            return None;
        }
        self.hand_out(session, admitted, candidates)
    }
}

// Keep the choice's existing JSON keys so older builds can still read the row.
#[derive(serde::Serialize, serde::Deserialize)]
struct StoredChoice {
    #[serde(flatten)]
    choice: Choice,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decision_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decision_lease_until_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    side: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prepaid: Option<super::prepaid::Stop>,
}

fn encode_account(admission: &Admitted) -> rusqlite::Result<String> {
    serde_json::to_string(&StoredChoice {
        choice: Choice {
            paid_credits: false,
            ..admission.account.clone()
        },
        decision_id: admission.decision_id.clone(),
        decision_lease_until_ms: admission.decision_lease_until_ms,
        side: admission.side,
        prepaid: None,
    })
    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

#[derive(Default)]
pub(super) struct OpenAdmissions {
    pub by_run: ByRun,
    pub latest: BTreeMap<String, Admitted>,
    pub limited: BTreeSet<String>,
    pub ended: BTreeSet<(String, String)>,
    pub paused: BTreeMap<(String, String), RunEnd>,
}

impl OpenAdmissions {
    pub(super) fn load(store: &SqliteStore) -> Result<Self, crate::Error> {
        Ok(store.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT a.session_ref,a.run_id,a.admission_id,a.module,a.provider,a.model,
                        a.account,a.head_turn,a.origin,a.limited,
                         json_extract(r.summary,'$.state') NOT IN ('pending','active'),
                         json_extract(r.summary,'$.restart.plan.going_on') IS 0,
                         json_extract(r.summary,'$.restart.plan.host_error'),
                         json_extract(r.summary,'$.restart.plan.failed_at_ms'), a.paid_credits
                 FROM harness_runner_routing_admissions a LEFT JOIN harness_runner_run r
                 ON r.session_ref=a.session_ref AND r.run_id=a.run_id ORDER BY a.seq",
            )?;
            let mut rows = statement.query([])?;
            let mut open = Self::default();
            while let Some(row) = rows.next()? {
                let session: String = row.get(0)?;
                let account: String = row.get(6)?;
                let account: StoredChoice = serde_json::from_str(&account).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        6,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })?;
                let admitted = Admitted {
                    awaiting_model_request: false,
                    chosen_at: 0,
                    gateway_attempt: None,
                    run: row.get(1)?,
                    session: Some(session.clone()),
                    id: row.get(2)?,
                    module: row.get(3)?,
                    provider: row.get(4)?,
                    model: row.get(5)?,
                    account: Choice {
                        paid_credits: row.get::<_, Option<i64>>(14)? == Some(1),
                        ..account.choice
                    },
                    decision_id: account.decision_id,
                    decision_lease_until_ms: account.decision_lease_until_ms,
                    head_turn: row.get(7)?,
                    origin: row.get(8)?,
                    // After a restart we cannot know whether the host sent the
                    // request. Finish it normally rather than claiming it did not go out.
                    used: true,
                    model_retirement: Default::default(),
                    side: account.side,
                };
                let key = (session.clone(), admitted.run.clone());
                if row.get::<_, Option<bool>>(10)?.unwrap_or(false) {
                    open.ended.insert(key.clone());
                } else if row.get::<_, bool>(11)? && account.prepaid.is_none() {
                    let error: Option<String> = row.get(12)?;
                    open.paused.insert(
                        key.clone(),
                        RunEnd {
                            state: "error".to_owned(),
                            error: error
                                .as_deref()
                                .and_then(|error| serde_json::from_str(error).ok()),
                            ended_at_ms: row
                                .get::<_, Option<i64>>(13)?
                                .and_then(|ms| u64::try_from(ms).ok()),
                        },
                    );
                } else if !admitted.side {
                    open.latest.insert(session, admitted.clone());
                }
                if row.get::<_, bool>(9)? {
                    open.limited.insert(admitted.id.clone());
                }
                let record = open.by_run.entry(key).or_default();
                if let Some(stop) = account.prepaid {
                    record.exhausted = Some((admitted.id.clone(), stop.exhausted.clone()));
                    record.prepaid = Some(stop);
                }
                record.held.push(admitted);
            }
            // Waiting for another key after a credit refusal keeps the original
            // admission. Recovering a different admission must not release it.
            open.paused.retain(|key, _| {
                !open
                    .by_run
                    .get(key)
                    .is_some_and(|run| run.prepaid.is_some())
            });
            Ok(open)
        })?)
    }
}

pub(super) fn remove_decision_leases(
    store: &SqliteStore,
    ids: &[String],
) -> Result<(), crate::Error> {
    Ok(store.with_conn_fenced(|tx| {
        let mut update = tx.prepare_cached(
            "UPDATE harness_runner_routing_admissions
             SET account=json_remove(account,'$.decision_lease_until_ms') WHERE admission_id=?1",
        )?;
        for id in ids {
            update.execute([id])?;
        }
        Ok(())
    })?)
}

pub(super) enum Change<'a> {
    None,
    Start(&'a str, &'a Admitted),
    Continue(&'a Admitted),
    Finish(&'a Admitted),
    FinishMany(&'a [Admitted]),
    Limited(&'a Admitted),
    Empty(&'a Admitted, &'a super::prepaid::Stop),
}

impl Change<'_> {
    pub(super) fn apply(self, tx: &Connection, seq: Option<i64>) -> rusqlite::Result<()> {
        match self {
            Self::Start(session, admission) => {
                // A repeated start may be queued behind a finish. Do not recreate
                // its row unless a new start was actually stored.
                if let Some(seq) = seq {
                    let account = encode_account(admission)?;
                    tx.execute(
                        "INSERT INTO harness_runner_routing_admissions
                         (seq,session_ref,run_id,admission_id,module,provider,model,account,head_turn,origin,paid_credits)
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
                         ON CONFLICT(module,admission_id) DO NOTHING",
                        params![seq, session, admission.run, admission.id, admission.module,
                            admission.provider, admission.model, account, admission.head_turn,
                            admission.origin, admission.account.paid_credits.then_some(1)],
                    )?;
                    super::account_release::forget_admitted(
                        tx,
                        session,
                        &admission.run,
                        &admission.id,
                    )?;
                }
            }
            Self::Continue(admission) => {
                if let Some(seq) = seq {
                    let changed = tx.execute(
                        "UPDATE harness_runner_routing_admissions
                         SET seq=?1,account=?2,limited=0,paid_credits=?3
                         WHERE module=?4 AND admission_id=?5 AND run_id=?6",
                        params![
                            seq,
                            encode_account(admission)?,
                            admission.account.paid_credits.then_some(1),
                            admission.module,
                            admission.id,
                            admission.run
                        ],
                    )?;
                    if changed != 1 {
                        return Err(rusqlite::Error::QueryReturnedNoRows);
                    }
                }
            }
            Self::Finish(admission) => {
                tx.execute(
                    "DELETE FROM harness_runner_routing_admissions
                     WHERE module=?1 AND admission_id=?2 AND run_id=?3",
                    params![admission.module, admission.id, admission.run],
                )?;
            }
            Self::FinishMany(admissions) => {
                for admission in admissions {
                    Self::Finish(admission).apply(tx, None)?;
                }
            }
            Self::Empty(admission, stop) => {
                // A continuation replaces the account in this row, clearing the stop. Until
                // then even a restart between the observation and the offer keeps the proof.
                let stopped = serde_json::to_string(stop)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                let changed = tx.execute(
                    "UPDATE harness_runner_routing_admissions
                     SET account=json_set(account,'$.prepaid',json(?1)),limited=1
                     WHERE module=?2 AND admission_id=?3 AND run_id=?4
                       AND json_extract(account,'$.credential_id')=?5
                       AND json_extract(account,'$.decision_id')=?6",
                    params![
                        stopped,
                        admission.module,
                        admission.id,
                        admission.run,
                        admission.account.credential_id,
                        admission.decision_id
                    ],
                )?;
                if changed != 1 {
                    return Err(rusqlite::Error::QueryReturnedNoRows);
                }
            }
            Self::Limited(admission) => {
                tx.execute(
                    "UPDATE harness_runner_routing_admissions SET limited=1
                     WHERE module=?1 AND admission_id=?2 AND run_id=?3",
                    params![admission.module, admission.id, admission.run],
                )?;
            }
            Self::None => {}
        }
        Ok(())
    }
}
