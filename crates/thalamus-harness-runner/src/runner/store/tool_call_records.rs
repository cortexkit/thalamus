//! Durable plan tool-call records, one per session and call key (`head_tools`). The
//! runner records an attempt before dispatch and can replay its recorded outcome when
//! `execute` is repeated. If the previous outcome was lost, recovery can resend a call
//! the provider declared read-only (`pure`), under a new provider key. Older builds can
//! open the store without this table.
use super::*;

/// How long a call's record is kept once the host's history holds the call's result: the
/// record then only says the call ran, so a late repeat of it is told its result is no
/// longer held instead of running it again.
pub const TOMBSTONE_KEPT_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// Bound the number of records checked or deleted in each write transaction.
const TOMBSTONE_PRUNE_BATCH: usize = 512;

/// The condition under which the ledger keeps a stored late result however old it is
/// (`Ledger::keep_late_results_while`): it belongs to a call whose record still waits for
/// its outcome, under the key the provider was last sent, or to a call handed back on the
/// person's steer whose result is still owed to the session as a notice
/// (`handed_back_calls`).
pub(crate) const LATE_KEPT_WHILE: &str = "EXISTS(SELECT 1 FROM harness_runner_tool_call c \
     WHERE c.provider=harness_late_result.provider AND c.provider_key=harness_late_result.call_key \
     AND c.state IN ('dispatched','held')) \
     OR EXISTS(SELECT 1 FROM harness_runner_yielded_call y \
     WHERE y.provider=harness_late_result.provider AND y.provider_key=harness_late_result.call_key \
     AND y.noticed_at IS NULL)";

/// Where a recorded call stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallState {
    /// Sent to its provider, with no answer yet.
    Dispatched,
    /// The provider holds it: its result comes on the provider's late-results feed.
    Held,
    /// Its outcome is recorded.
    Done,
    /// Its result was lost and it may have run; it is never sent again.
    Unknown,
    /// The host's history holds its result, so the outcome is no longer kept.
    Tombstone,
}

impl CallState {
    fn parse(text: &str) -> rusqlite::Result<Self> {
        Ok(match text {
            "dispatched" => Self::Dispatched,
            "held" => Self::Held,
            "done" => Self::Done,
            "unknown" => Self::Unknown,
            "tombstone" => Self::Tombstone,
            _ => return Err(rusqlite::Error::InvalidQuery),
        })
    }

    /// Whether the call still waits for its outcome.
    pub fn open(self) -> bool {
        matches!(self, Self::Dispatched | Self::Held)
    }
}

/// What the runner keeps of the provider's held reply while the call waits for its late
/// result. It sits in the record's `outcome` column, which an open call doesn't use, and
/// gives way to the outcome. A call an older build held has none.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct HeldReply {
    /// The provider's own word for why it holds the call.
    pub reason: String,
    /// When the runner received the held reply, in milliseconds since the epoch.
    pub at_ms: u64,
    /// The run the call belongs to, when one was known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Whether the tool and its provider can let the held call go for a message, by the
    /// catalog the run was started with.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub releasable: bool,
}

/// One recorded call.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolCallRecord {
    /// The host's durable key for the call.
    pub call_key: String,
    /// The model's id for the call, which a later step may reuse.
    pub tool_call_id: String,
    /// The module instance that last sent the call to its provider.
    pub incarnation: String,
    /// The module that serves the tool.
    pub provider: String,
    /// Explicit selection; `provider` holds the resolved target, not the current plan's mapping.
    pub tool_route: Option<crate::native_tools::tool_routes::RecordedRoute>,
    pub tool: String,
    /// The exact schema pin sent to the provider.
    pub schema_pin: String,
    /// The digest of the call's arguments (`head_tools::args_digest`).
    pub args_digest: String,
    /// Dispatched arguments kept while a call is open. A pure call may need them to
    /// retry; an explicit route records them after stripping its machine argument.
    pub args: Option<Value>,
    /// The tool's execution mode as its provider declared it when the call was sent
    /// (`pure`, `mutating` or `unfenceable`), or `None` when it declared none.
    pub execution_mode: Option<String>,
    /// The session's scope the call was sent under, as JSON: its late result must name it.
    pub scope: String,
    /// When, in milliseconds since the epoch, the provider's answer was due at the latest.
    pub deadline_at: u64,
    pub state: CallState,
    /// The call's outcome (`native_tools::Outcome` as JSON) once it is done.
    pub outcome: Option<Value>,
    /// The key the provider was last sent: the call key, or `<call key>#rerun-<n>` for the
    /// n-th time a lost read-only call was sent again, since a provider never runs a key
    /// it has seen twice.
    pub provider_key: String,
    /// How many times the call was sent.
    pub dispatches: u64,
    /// The provider's answer to the call's withdrawal (`tool.withdraw`), when the host
    /// stopped the call while its provider held it: `withdrawn` or `refused` (it never
    /// ran), `completed`, `already_started`, or any other reply as it came. A withdrawal
    /// with no final answer is `{"unanswered": <why>}`, which proves nothing about whether
    /// the call stopped. `withdraw_pending` also records the next retry's epoch milliseconds.
    pub withdrawal: Option<Value>,
    /// What the plan's checks before the call changed or refused, or `None` when the call
    /// went out as the model wrote it.
    pub pre_tool: Option<super::pre_tool::PreTool>,
}

impl ToolCallRecord {
    /// Why the plan's checks kept the call from being sent, when they did. The record then
    /// holds the call's error result, and no provider has the call.
    pub fn refused(&self) -> Option<&str> {
        self.pre_tool.as_ref()?.refused.as_deref()
    }

    pub fn remote_route(&self) -> Option<&cortexkit_role_llm_runner::tool_routes::ToolRoute> {
        self.tool_route.as_ref()?.remote()
    }

    /// The provider accepted the withdrawal but has yet to give a definitive answer.
    /// A stopped or expired host request does not cancel the withdrawal itself.
    pub(crate) fn withdrawal_retry_at(&self) -> Option<u64> {
        let withdrawal = self.withdrawal.as_ref()?;
        (withdrawal["unanswered"] == cortexkit_role_tool_provider::errors::WITHDRAW_PENDING)
            .then(|| withdrawal["retry_at"].as_u64().unwrap_or_default())
    }

    /// Whether the call's settled outcome reached the model as a successful result. A reply
    /// with nothing for the model counts as failed: the model was given a fixed error.
    pub fn reads_as_succeeded(&self) -> bool {
        self.withdrawal.is_none()
            && self
                .outcome
                .as_ref()
                .is_some_and(|outcome| !crate::tool_result::reads_as_failed(outcome))
    }

    /// Whether this record says the module stopped the call before its provider answered
    /// it: a stop withdrew the call from a provider holding it, or cut off the module's
    /// request to the provider, which is then recorded as the outcome `cancelled`. The
    /// result a host then stores for the call can't tell the stop from the tool's own
    /// failure, so such a record is kept whole when the host stores that result, and reads
    /// take the stop from it.
    pub fn stopped_unanswered(&self) -> bool {
        self.withdrawal.is_some()
            || (self.state == CallState::Done
                && self
                    .outcome
                    .as_ref()
                    .is_some_and(|outcome| outcome["outcome"] == "cancelled"))
    }

    /// The key the provider is sent for the `dispatch`-th sending of call `call_key`.
    pub(crate) fn provider_key_for(call_key: &str, dispatch: u64) -> String {
        match dispatch {
            0 | 1 => call_key.to_owned(),
            n => format!("{call_key}#rerun-{}", n - 1),
        }
    }

    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, Self)> {
        let json = |text: Option<String>| -> rusqlite::Result<Option<Value>> {
            text.map(|text| serde_json::from_str(&text))
                .transpose()
                .map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })
        };
        let state = CallState::parse(&row.get::<_, String>(12)?)?;
        Ok((
            row.get(0)?,
            Self {
                call_key: row.get(1)?,
                tool_call_id: row.get(2)?,
                incarnation: row.get(3)?,
                provider: row.get(4)?,
                tool: row.get(5)?,
                schema_pin: row.get(6)?,
                args_digest: row.get(7)?,
                args: json(row.get(8)?)?,
                execution_mode: row.get(9)?,
                scope: row.get(10)?,
                deadline_at: row.get::<_, i64>(11)? as u64,
                state,
                // An open call's column holds its held reply ([`HeldReply`]), if anything.
                outcome: if state.open() {
                    None
                } else {
                    json(row.get(13)?)?
                },
                provider_key: row.get(14)?,
                dispatches: row.get::<_, i64>(15)? as u64,
                withdrawal: json(row.get(16)?)?,
                tool_route: json(row.get(17)?)?
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            17,
                            rusqlite::types::Type::Text,
                            Box::new(error),
                        )
                    })?,
                pre_tool: json(row.get(18)?)?
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            18,
                            rusqlite::types::Type::Text,
                            Box::new(error),
                        )
                    })?,
            },
        ))
    }
}

const COLUMNS: &str = "session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,args,execution_mode,scope,deadline_at,state,outcome,provider_key,dispatches,withdrawal,tool_route,\
     (SELECT p.record FROM harness_runner_pre_tool p WHERE p.session_ref=harness_runner_tool_call.session_ref \
      AND p.call_key=harness_runner_tool_call.call_key)";

// A routed call's identity, and what a check made of a call, are needed for reads as long
// as its history is kept.
const PRUNABLE_TOMBSTONE: &str = "state='tombstone' AND NOT EXISTS (
    SELECT 1 FROM harness_runner_yielded_call y
    WHERE y.session_ref=harness_runner_tool_call.session_ref
      AND y.call_key=harness_runner_tool_call.call_key AND y.noticed_at IS NULL) AND (
    tool_route IS NULL OR json_extract(tool_route,'$.remote') != 1 OR NOT EXISTS (
        SELECT 1 FROM harness_runner_call_dispatch d
        WHERE d.session_ref=harness_runner_tool_call.session_ref
          AND d.call_key=harness_runner_tool_call.call_key))
    AND NOT EXISTS (SELECT 1 FROM harness_runner_pre_tool p
        WHERE p.session_ref=harness_runner_tool_call.session_ref
          AND p.call_key=harness_runner_tool_call.call_key)";

/// A call its provider holds ([`Tx::held_calls`]).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct HeldRow {
    pub call: cortexkit_role_llm_runner::run::HeldCall,
    pub run_id: Option<String>,
    pub releasable: bool,
}

/// The provider-side identity of a call still owed a terminal result at retirement.
pub struct AwaitedCall {
    pub provider: String,
    pub key: String,
    pub carrier: String,
    pub scope: String,
}

/// What a call's record adds to the host's message that made the call.
#[derive(Default)]
pub(crate) struct RecordedDispatch {
    /// Where the call went, when its arguments chose it.
    pub route: Option<(String, crate::native_tools::tool_routes::RecordedRoute)>,
    /// What the plan's checks changed or refused.
    pub pre_tool: Option<super::pre_tool::PreTool>,
}

impl Tx<'_> {
    /// Keep the route epoch with the same attempt that owns the dispatch proof.
    pub(crate) fn record_late_dispatch_epoch(
        &self,
        key: &str,
        epoch: Option<u64>,
    ) -> rusqlite::Result<()> {
        match epoch {
            Some(epoch) => self.tx.execute(
                "INSERT OR REPLACE INTO harness_runner_late_dispatch_epoch
                 (session_ref,call_key,provider,provider_key,incarnation,dispatches,scope_epoch)
                 SELECT session_ref,call_key,provider,provider_key,incarnation,dispatches,?3
                 FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key=?2",
                params![self.session_ref, key, epoch.to_string()],
            )?,
            None => self.tx.execute(
                "DELETE FROM harness_runner_late_dispatch_epoch WHERE session_ref=?1 AND call_key=?2",
                params![self.session_ref, key],
            )?,
        };
        Ok(())
    }

    pub(crate) fn late_dispatch_epoch(
        &self,
        record: &ToolCallRecord,
    ) -> rusqlite::Result<Option<u64>> {
        self.tx
            .query_row(
                "SELECT scope_epoch FROM harness_runner_late_dispatch_epoch
             WHERE session_ref=?1 AND call_key=?2 AND provider=?3 AND provider_key=?4
               AND incarnation=?5 AND dispatches=?6",
                params![
                    self.session_ref,
                    record.call_key,
                    record.provider,
                    record.provider_key,
                    record.incarnation,
                    crate::sqlite_integer::sql_i64(record.dispatches)?
                ],
                |row| dispatch_epoch_from_row(row, 0),
            )
            .optional()
    }

    /// The provider and route selection of call `key`, if the lane attempted delivery.
    pub(crate) fn dispatched_route(
        &self,
        key: &str,
    ) -> rusqlite::Result<Option<(String, crate::native_tools::tool_routes::RecordedRoute)>> {
        Ok(self.recorded_dispatch(key)?.and_then(|call| call.route))
    }

    /// What reads of call `key` need of its record beside the host's own message, or `None`
    /// when the record says nothing that the message doesn't.
    pub(crate) fn recorded_dispatch(
        &self,
        key: &str,
    ) -> rusqlite::Result<Option<RecordedDispatch>> {
        let Some(record) = self.tool_call_record(key)? else {
            return Ok(None);
        };
        let route = match record.tool_route {
            Some(route) if self.call_dispatch(key)?.is_some() => Some((record.provider, route)),
            _ => None,
        };
        Ok(
            (route.is_some() || record.pre_tool.is_some()).then_some(RecordedDispatch {
                route,
                pre_tool: record.pre_tool,
            }),
        )
    }

    pub(crate) fn awaited_at_retirement(
        &self,
        ledger: &crate::management::SharedLedger,
    ) -> rusqlite::Result<Vec<AwaitedCall>> {
        let mut calls = self.tx.prepare(
            "SELECT provider,provider_key,?2,scope,call_key FROM harness_runner_tool_call
             WHERE session_ref=?1 AND state='held'
             UNION SELECT provider,provider_key,carrier,scope,call_key FROM harness_runner_yielded_call
             WHERE session_ref=?1 AND noticed_at IS NULL",
        )?;
        let mut late = self.tx.prepare(
            "SELECT entry FROM harness_late_result WHERE provider=?1 AND call_key=?2 ORDER BY rowid",
        )?;
        let mut waiting = Vec::new();
        for call in calls.query_map(params![self.session_ref, crate::MODULE_ID], |row| {
            Ok((
                AwaitedCall {
                    provider: row.get(0)?,
                    key: row.get(1)?,
                    carrier: row.get(2)?,
                    scope: row.get(3)?,
                },
                row.get::<_, String>(4)?,
            ))
        })? {
            let (call, key) = call?;
            let entries = late
                .query_map(params![call.provider, call.key], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            // A terminal result already in the ledger is not still running, even if
            // the held call or yielded notice has not taken it yet.
            let exact = match self.tool_call_record(&key)? {
                Some(record)
                    if record.provider == call.provider && record.provider_key == call.key =>
                {
                    self.late_dispatch_epoch(&record)?
                }
                _ => None,
            };
            if serde_json::from_str(&call.scope).ok().is_none_or(|scope| {
                let legacy = crate::native_tools::legacy_late_proof(
                    ledger,
                    &call.provider,
                    &call.key,
                    &scope,
                    &call.carrier,
                );
                crate::native_tools::matching_late_result(
                    &entries,
                    &call.key,
                    &scope,
                    &call.carrier,
                    exact,
                    legacy,
                )
                .is_none()
            }) {
                waiting.push(call);
            }
        }
        Ok(waiting)
    }

    /// The session's record of call `key`, if one was written.
    pub fn tool_call_record(&self, key: &str) -> rusqlite::Result<Option<ToolCallRecord>> {
        self.tx
            .query_row(
                &format!("SELECT {COLUMNS} FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key=?2"),
                params![self.session_ref, key],
                ToolCallRecord::from_row,
            )
            .optional()
            .map(|found| found.map(|(_, record)| record))
    }

    /// The plan's name of the tool that call `key` was made with, without the rest of its
    /// record, which can hold a long result.
    pub(crate) fn recorded_tool(&self, key: &str) -> rusqlite::Result<Option<String>> {
        self.tx
            .prepare_cached(
                "SELECT tool FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key=?2",
            )?
            .query_row(params![self.session_ref, key], |row| row.get(0))
            .optional()
    }

    /// Whether a reply's key prefix has any recorded call, including settled siblings.
    pub(crate) fn has_calls_of_reply(&self, prefix: &str) -> rusqlite::Result<bool> {
        // The slash separates the reply identity from each call id. Zero immediately
        // follows the slash in the key's byte order.
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_tool_call
             WHERE session_ref=?1 AND call_key>=?2 AND call_key<?3)",
            params![self.session_ref, format!("{prefix}/"), format!("{prefix}0")],
            |row| row.get(0),
        )
    }

    /// The session's recorded calls still waiting for their outcomes, by key.
    pub(crate) fn open_tool_call_records(&self) -> rusqlite::Result<Vec<ToolCallRecord>> {
        self.tx
            .prepare(&format!(
                "SELECT {COLUMNS} FROM harness_runner_tool_call INDEXED BY harness_runner_tool_call_recovery
                 WHERE session_ref=?1 AND state != 'tombstone' AND state IN ('dispatched','held')
                 ORDER BY call_key"
            ))?
            .query_map(params![self.session_ref], ToolCallRecord::from_row)?
            .map(|found| found.map(|(_, record)| record))
            .collect()
    }

    /// The modules on other computers that calls between two times went to, each with the name
    /// that the plan had for its computer then.
    pub(crate) fn routed_calls_between(
        &self,
        from: u64,
        to: u64,
    ) -> rusqlite::Result<Vec<(String, String)>> {
        use crate::native_tools::tool_routes::RecordedRoute;
        let bound = |at: u64| i64::try_from(at).unwrap_or(i64::MAX);
        let mut routed = self.tx.prepare(
            "SELECT provider, tool_route FROM harness_runner_tool_call
             WHERE session_ref=?1 AND tool_route IS NOT NULL AND changed_at BETWEEN ?2 AND ?3",
        )?;
        let routed =
            routed.query_map(params![self.session_ref, bound(from), bound(to)], |row| {
                let route = row.get::<_, String>(1)?;
                let route: RecordedRoute = serde_json::from_str(&route).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        1,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })?;
                Ok((row.get(0)?, route))
            })?;
        let named = |(provider, route): (String, RecordedRoute)| {
            Some((provider, route.remote()?.value.clone()))
        };
        routed
            .filter_map(|row| row.map(named).transpose())
            .collect()
    }

    /// Calls that reached dispatch and acquired a terminal record during this run,
    /// but whose record has not been retired after the host recorded its result.
    pub(crate) fn unjournaled_dispatches_since(
        &self,
        started: u64,
    ) -> rusqlite::Result<Vec<(String, String)>> {
        self.tx
            .prepare(
                "SELECT c.call_key,c.tool_call_id FROM harness_runner_tool_call c
                       INDEXED BY harness_runner_tool_call_recovery
                       WHERE c.session_ref=?1 AND c.state != 'tombstone'
                         AND c.state IN ('done','unknown') AND c.changed_at>=?2
                         AND EXISTS (SELECT 1 FROM harness_runner_call_dispatch d
                                     WHERE d.session_ref=c.session_ref AND d.call_key=c.call_key)",
            )?
            .query_map(
                params![self.session_ref, crate::sqlite_integer::sql_i64(started)?],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?
            .collect()
    }

    /// When the session's record of call `key` last changed, in milliseconds since the
    /// epoch, or `None` when no record was written. A record is written when the call
    /// reaches the runner and changes as the call settles, so for a call still out (or
    /// settled in the step that made it) this is no earlier than the model request that
    /// made the call.
    pub(crate) fn tool_call_changed_at(&self, key: &str) -> rusqlite::Result<Option<u64>> {
        self.tx
            .query_row(
                "SELECT changed_at FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key=?2",
                params![self.session_ref, key],
                |row| row.get::<_, i64>(0),
            )
            .optional()
            .map(|found| found.map(|at| u64::try_from(at).unwrap_or(0)))
    }

    /// Record a call about to be sent to its provider, unless its key is already
    /// recorded. Whether it was recorded here decides whether it is sent: a key recorded
    /// first by another request is answered from that record instead.
    pub fn record_tool_call(&self, record: &ToolCallRecord, now: u64) -> rusqlite::Result<bool> {
        let changed = self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_tool_call(session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,args,execution_mode,scope,deadline_at,state,outcome,provider_key,dispatches,changed_at,tool_route) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'dispatched',NULL,?13,?14,?15,?16)",
            params![
                self.session_ref,
                record.call_key,
                record.tool_call_id,
                record.incarnation,
                record.provider,
                record.tool,
                record.schema_pin,
                record.args_digest,
                record.args.as_ref().map(Value::to_string),
                record.execution_mode,
                record.scope,
                record.deadline_at as i64,
                record.provider_key,
                record.dispatches as i64,
                now as i64,
                record.tool_route.as_ref().map(|route| serde_json::json!(route).to_string()),
            ],
        )?;
        if changed == 1 {
            self.forget_result_cut(&record.call_key)?;
            if let Some(checked) = &record.pre_tool {
                self.put_pre_tool(&record.call_key, checked)?;
            }
        }
        Ok(changed == 1)
    }

    /// The provider holds call `key`, as sent the `dispatches`-th time by `incarnation`.
    pub(crate) fn tool_call_held(
        &self,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        reply: Option<&HeldReply>,
        now: u64,
    ) -> rusqlite::Result<bool> {
        let reply = reply.map(|reply| serde_json::json!({ "held": reply }).to_string());
        Ok(self.moved_hold(self.tx.execute(
            "UPDATE harness_runner_tool_call SET state='held', outcome=?6, changed_at=?5 \
             WHERE session_ref=?1 AND call_key=?2 AND state='dispatched' AND incarnation=?3 AND dispatches=?4",
            params![self.session_ref, key, incarnation, dispatches as i64, now as i64, reply],
        )?))
    }

    /// The session's calls that their providers hold, the longest held first, each with the
    /// run it belongs to when that was known and whether it can be let go for a message.
    pub(crate) fn held_calls(&self) -> rusqlite::Result<Vec<HeldRow>> {
        let mut held = self
            .tx
            .prepare_cached(
                "SELECT call_key,tool,provider,outcome,changed_at FROM harness_runner_tool_call
                 INDEXED BY harness_runner_tool_call_recovery
                 WHERE session_ref=?1 AND state != 'tombstone' AND state='held'",
            )?
            .query_map([self.session_ref], |row| {
                let reply = row
                    .get::<_, Option<String>>(3)?
                    .and_then(|text| serde_json::from_str::<Value>(&text).ok())
                    .and_then(|mut stored| serde_json::from_value(stored["held"].take()).ok());
                let reply = match reply {
                    Some(reply) => reply,
                    // An older build kept only when the record changed.
                    None => HeldReply {
                        reason: "held".into(),
                        at_ms: u64::try_from(row.get::<_, i64>(4)?).unwrap_or(0),
                        run_id: None,
                        releasable: false,
                    },
                };
                Ok(HeldRow {
                    call: cortexkit_role_llm_runner::run::HeldCall::new(
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        reply.reason,
                        reply.at_ms,
                    ),
                    run_id: reply.run_id,
                    releasable: reply.releasable,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        held.sort_by(|a, b| {
            (a.call.held_at_ms(), a.call.call_key()).cmp(&(b.call.held_at_ms(), b.call.call_key()))
        });
        Ok(held)
    }

    /// Record call `key`'s outcome, when it still waits for one as sent the
    /// `dispatches`-th time by `incarnation`, and take the late results stored under
    /// every key its provider was sent, in this transaction: an outcome taken from the
    /// late-results feed is never lost between the two. Answers whether it was recorded
    /// here; when it wasn't, the record had already moved on and says what the call's
    /// answer is.
    ///
    /// A call set `unknown` while it was still out ([`Self::tool_call_unknown`]) takes its
    /// outcome too: being told it may have run never stopped it, so a result that comes
    /// for it afterwards is what it did. A call lost at its deadline ([`Self::lose_tool_call`])
    /// is never waited on afterwards, so nothing settles it.
    pub fn settle_tool_call(
        &self,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        outcome: &Value,
        now: u64,
    ) -> rusqlite::Result<bool> {
        let text = outcome.to_string();
        let settle = |from: &str| {
            self.tx.execute(
                &format!(
                    "UPDATE harness_runner_tool_call SET state='done', outcome=?5, args=NULL, changed_at=?6 \
                     WHERE session_ref=?1 AND call_key=?2 AND state IN ({from}) AND incarnation=?3 AND dispatches=?4"
                ),
                params![self.session_ref, key, incarnation, dispatches as i64, text, now as i64],
            )
        };
        let changed = settle("'dispatched','unknown'")? == 1 || self.moved_hold(settle("'held'")?);
        if changed {
            // A federation refusal that proves non-delivery supersedes the dispatch
            // marker written before forwarding. Keep earlier attempts of a pure retry.
            if dispatches == 1
                && outcome["outcome"] == "provider_error"
                && outcome["code"]
                    .as_str()
                    .is_some_and(crate::native_tools::tool_routes::never_sent)
            {
                self.tx.execute(
                    "DELETE FROM harness_runner_call_dispatch WHERE session_ref=?1 AND call_key=?2 AND EXISTS \
                     (SELECT 1 FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key=?2 AND provider LIKE 'fed:%' AND tool_route IS NOT NULL)",
                    params![self.session_ref, key],
                )?;
            }
            // A timeout, cancellation or transport failure is not a provider answer.
            if matches!(
                outcome["outcome"].as_str(),
                Some("completed" | "provider_error")
            ) {
                self.record_call_answered_at(key, now)?;
            }
            let unknown = outcome["outcome"] == "outcome_unknown";
            let may_answer = unknown || outcome["outcome"] == "completed";
            // Share the lookup settlement already makes. Only the answering tool's
            // successful or uncertain result can write a run's answer evidence.
            let (provider, answer): (String, Option<(String, String, String, String)>) = self.tx.query_row(
                "SELECT c.provider, CASE WHEN ?3 AND c.tool=json_extract(s.record,'$.answer_check.tool') THEN c.tool END,
                        c.tool_call_id, json_extract(s.record,'$.harness'), json_extract(s.record,'$.lineage')
                   FROM harness_runner_tool_call c LEFT JOIN harness_runner_session s ON s.session_ref=c.session_ref
                  WHERE c.session_ref=?1 AND c.call_key=?2",
                params![self.session_ref, key, may_answer],
                |r| {
                    let tool: Option<String> = r.get(1)?;
                    let answer = match tool {
                        Some(tool) => Some((tool, r.get(2)?, r.get(3)?, r.get(4)?)),
                        None => None,
                    };
                    Ok((r.get(0)?, answer))
                },
            )?;
            if let Some((tool, call, harness, lineage)) =
                answer.filter(|_| unknown || !crate::tool_result::reads_as_failed(outcome))
            {
                if let Some(reply) = super::super::answer_check::call_reply(&harness, key, &call) {
                    self.record_answer_reply(&lineage, &tool, &reply, unknown)?;
                }
            }
            // A result for the current sending can still become a notice after an
            // unknown answer. Preserve evidence the feed already acknowledged, unless
            // that evidence was itself the expired entry that supplied the answer.
            let preserve_current =
                outcome["outcome"] == "outcome_unknown" && outcome["detail"]["cause"] != "expired";
            for sent in 1..=dispatches {
                if sent == dispatches && preserve_current {
                    continue;
                }
                thalamus_harness::ledger::forget_late_in(
                    self.tx,
                    &provider,
                    &ToolCallRecord::provider_key_for(key, sent),
                )?;
            }
        }
        Ok(changed)
    }

    fn record_answer_reply(
        &self,
        lineage: &str,
        tool: &str,
        reply: &str,
        unknown: bool,
    ) -> rusqlite::Result<()> {
        // A gateway can settle the tool before the assistant row arrives. Keep the
        // id on the live run in that case; it counts only if intake assigns it there.
        self.tx.prepare_cached(
            "UPDATE harness_runner_run SET
               record=CASE WHEN ?5 THEN json_remove(record,'$.answered') ELSE json_insert(record,'$.answered.replies[#]',?4) END,
               summary=CASE WHEN ?5 THEN json_remove(summary,'$.answered') ELSE json_insert(summary,'$.answered.replies[#]',?4) END
             WHERE session_ref=?1 AND run_id=COALESCE(
               (SELECT run_id FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?4),
               (SELECT run_id FROM harness_runner_run WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=?2
                AND json_extract(summary,'$.state') IN ('active','pending')
                ORDER BY CASE json_extract(summary,'$.state') WHEN 'active' THEN 0 ELSE 1 END, seq LIMIT 1))
             AND json_extract(summary,'$.state') IN ('active','pending')
             AND json_extract(summary,'$.answered.tool')=?3
             AND (?5 OR NOT EXISTS(SELECT 1 FROM json_each(summary,'$.answered.replies') WHERE value=?4))"
        )?.execute(params![self.session_ref, lineage, tool, reply, unknown])?;
        Ok(())
    }

    /// The replies of `run` that called `tool`, or `None` when one of those calls is still open
    /// or nobody knows how it ended. A reply that isn't stored yet counts as the run's.
    pub(in crate::runner) fn replies_with_calls_of(
        &self,
        session: &crate::runner::SessionRecord,
        run: &crate::runner::RunRecord,
        tool: &str,
    ) -> rusqlite::Result<Option<std::collections::BTreeSet<String>>> {
        let mut query = self.tx.prepare_cached(
            "SELECT c.call_key, c.tool_call_id, c.state FROM harness_runner_tool_call c
             WHERE c.session_ref=?1 AND c.tool=?2",
        )?;
        let calls = query.query_map(params![self.session_ref, tool], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        let mut replies = std::collections::BTreeSet::new();
        for call in calls {
            let (key, call, state) = call?;
            let Some(reply) = super::super::answer_check::call_reply(&session.harness, &key, &call)
            else {
                continue;
            };
            if !self.is_reply_of(run, &reply)? {
                continue;
            }
            if !matches!(state.as_str(), "done" | "tombstone") {
                return Ok(None);
            }
            replies.insert(reply);
        }
        Ok(Some(replies))
    }

    /// Whether `reply` belongs to `run`. One that isn't stored yet can.
    fn is_reply_of(&self, run: &crate::runner::RunRecord, reply: &str) -> rusqlite::Result<bool> {
        let owner = self
            .tx
            .prepare_cached(
                "SELECT run_id FROM harness_runner_entry
                  WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
            )?
            .query_row((self.session_ref, &run.lineage, reply), |row| {
                row.get::<_, Option<String>>(0)
            })
            .optional()?;
        Ok(owner.is_none_or(|owner| owner.as_deref() == Some(run.run_id.as_str())))
    }

    /// Check only an indexed set of unresolved dispatches, never the run's replies
    /// or the outcomes of its settled calls.
    pub(in crate::runner) fn has_unsettled_answer_calls(
        &self,
        session: &crate::runner::SessionRecord,
        run: &crate::runner::RunRecord,
    ) -> rusqlite::Result<bool> {
        let mut query = self.tx.prepare_cached(
            "SELECT call_key,tool_call_id FROM harness_runner_tool_call INDEXED BY harness_runner_tool_call_recovery
             WHERE session_ref=?1 AND state<>'tombstone' AND state IN ('dispatched','held','unknown')"
        )?;
        let calls = query.query_map([self.session_ref], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        for call in calls {
            let (key, call) = call?;
            let Some(reply) = super::super::answer_check::call_reply(&session.harness, &key, &call)
            else {
                continue;
            };
            if self.is_reply_of(run, &reply)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Record the latest reply (including a pending withdrawal) for call `key`, while
    /// the call was out as sent the `dispatches`-th time by `incarnation`.
    pub(crate) fn record_withdrawal(
        &self,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        answer: &Value,
        now: u64,
    ) -> rusqlite::Result<bool> {
        Ok(self.tx.execute(
            "UPDATE harness_runner_tool_call SET withdrawal=?5, changed_at=?6 \
             WHERE session_ref=?1 AND call_key=?2 AND state IN ('dispatched','held') AND incarnation=?3 AND dispatches=?4",
            params![self.session_ref, key, incarnation, dispatches as i64, answer.to_string(), now as i64],
        )? == 1)
    }

    /// Call `key`'s result was lost and it may have run: it is answered so from now on,
    /// and never sent again. Only when it is still out as sent the `dispatches`-th time
    /// by `incarnation`.
    pub(crate) fn lose_tool_call(
        &self,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        now: u64,
    ) -> rusqlite::Result<bool> {
        Ok(self.tx.execute(
            "UPDATE harness_runner_tool_call SET state='unknown', args=NULL, changed_at=?5 \
             WHERE session_ref=?1 AND call_key=?2 AND state='dispatched' AND incarnation=?3 AND dispatches=?4",
            params![self.session_ref, key, incarnation, dispatches as i64, now as i64],
        )? == 1)
    }

    /// Call `key`, still out as sent the `dispatches`-th time by `incarnation`, was asked
    /// to stop where it can't be reached: an earlier run of the module sent it, so nothing
    /// here can stop it or tell whether it ran. It is answered that it may have run from
    /// now on, and never sent again; its late result, should one still come, settles it
    /// ([`Self::settle_tool_call`]). A held call is set so as well as a dispatched one.
    pub(crate) fn tool_call_unknown(
        &self,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        now: u64,
    ) -> rusqlite::Result<bool> {
        let lose = |from: &str| {
            self.tx.execute(
                &format!(
                    "UPDATE harness_runner_tool_call SET state='unknown', outcome=NULL, args=NULL, changed_at=?5 \
                     WHERE session_ref=?1 AND call_key=?2 AND state='{from}' AND incarnation=?3 AND dispatches=?4"
                ),
                params![self.session_ref, key, incarnation, dispatches as i64, now as i64],
            )
        };
        Ok(lose("dispatched")? == 1 || self.moved_hold(lose("held")?))
    }

    /// Whether a write that puts a call on hold, or takes one off, changed it. The run then
    /// waits for other calls than before ([`Self::held_changed`]).
    fn moved_hold(&self, rows: usize) -> bool {
        if rows == 1 {
            self.held_changed.set(true);
        }
        rows == 1
    }

    /// Send call `key` again, from `incarnation`, when its result was lost as sent the
    /// `dispatches`-th time by `from`: the record counts the new sending and names the key
    /// the provider is sent this time. Answers that key, or `None` when the record had
    /// moved on.
    pub(crate) fn resend_tool_call(
        &self,
        key: &str,
        from: (&str, u64),
        incarnation: &str,
        deadline_at: u64,
        now: u64,
    ) -> rusqlite::Result<Option<String>> {
        let (from_incarnation, dispatches) = from;
        let provider_key = ToolCallRecord::provider_key_for(key, dispatches + 1);
        let changed = self.tx.execute(
            "UPDATE harness_runner_tool_call SET incarnation=?5, dispatches=?4+1, provider_key=?6, deadline_at=?7, changed_at=?8 \
             WHERE session_ref=?1 AND call_key=?2 AND state='dispatched' AND incarnation=?3 AND dispatches=?4",
            params![
                self.session_ref,
                key,
                from_incarnation,
                dispatches as i64,
                incarnation,
                provider_key,
                deadline_at as i64,
                now as i64,
            ],
        )?;
        if changed == 1 {
            self.resend_post_tool(key, &provider_key)?;
        }
        Ok((changed == 1).then_some(provider_key))
    }

    /// The host's history now holds the results of the session's calls named by `keys`,
    /// and of the calls the model named `call_ids`: their records keep only that they ran,
    /// for [`TOMBSTONE_KEPT_MS`]. A call still out is left alone. The selection identity of
    /// a dispatched remote call outlives its result so reads can still name its computer.
    pub fn tombstone_tool_calls(
        &self,
        keys: &[String],
        call_ids: &[String],
        now: u64,
    ) -> rusqlite::Result<()> {
        if keys.is_empty() && call_ids.is_empty() {
            return Ok(());
        }
        for key in keys {
            self.tx.execute(
                "UPDATE harness_runner_tool_call SET state='tombstone', outcome=NULL, args=NULL, changed_at=?3 \
                 WHERE session_ref=?1 AND call_key=?2 AND state IN ('done','unknown')",
                params![self.session_ref, key, now as i64],
            )?;
        }
        for call in call_ids {
            self.tx.execute(
                // The model's id finds the call. By state, SQLite would read every settled
                // call the session still keeps.
                "UPDATE harness_runner_tool_call INDEXED BY harness_runner_tool_call_model \
                 SET state='tombstone', outcome=NULL, args=NULL, changed_at=?3 \
                 WHERE session_ref=?1 AND tool_call_id=?2 AND state IN ('done','unknown')",
                params![self.session_ref, call, now as i64],
            )?;
        }
        self.tx.execute(
            &format!(
                "DELETE FROM harness_runner_tool_call INDEXED BY harness_runner_tool_call_prune
                      WHERE session_ref=?1 AND {PRUNABLE_TOMBSTONE} AND changed_at<?2"
            ),
            params![
                self.session_ref,
                now.saturating_sub(TOMBSTONE_KEPT_MS) as i64
            ],
        )?;
        Ok(())
    }

    /// Move call `key`'s answer deadline to `at`, as time passing would, for tests.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn set_tool_call_deadline(&self, key: &str, at: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_tool_call SET deadline_at=?3 WHERE session_ref=?1 AND call_key=?2",
            params![self.session_ref, key, at as i64],
        )?;
        Ok(())
    }
}

pub(super) fn dispatch_epoch_from_row(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<u64> {
    let epoch: String = row.get(at)?;
    epoch.parse().map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(at, rusqlite::types::Type::Text, Box::new(error))
    })
}

impl Store {
    /// Every recorded call still waiting for its outcome, with its session reference.
    pub(crate) fn open_tool_calls(&self) -> Result<Vec<(String, ToolCallRecord)>, Error> {
        Ok(self.db.with_read(|connection| {
            let mut query = connection.prepare(&format!(
                "SELECT {COLUMNS} FROM harness_runner_tool_call INDEXED BY harness_runner_tool_call_open
                 WHERE state IN ('dispatched','held') ORDER BY session_ref, call_key"
            ))?;
            let rows = query
                .query_map([], ToolCallRecord::from_row)?
                .collect();
            rows
        })?)
    }

    /// Drop expired tombstones unless reads still need their remote dispatch identity.
    #[track_caller]
    pub fn prune_tool_call_tombstones(&self, now: u64) -> Result<usize, Error> {
        let mut prune = TombstonePrune::new(now);
        let mut deleted = 0;
        while let Some(batch) = prune.next(self)? {
            deleted += batch;
        }
        Ok(deleted)
    }

    #[track_caller]
    fn delete_tool_call_tombstone_batch(
        &self,
        cutoff: i64,
        keys: &[(String, String)],
    ) -> Result<usize, Error> {
        let _timing = super::WriterTiming::new("");
        Ok(self.db.with_conn_fenced(|tx| {
            // A session frozen for a move refuses every delete of its rows (the move's SQL
            // backstop triggers), and one refused row would abort the whole prune. Leave a
            // frozen session's tombstones until its move ends.
            let frozen = tx
                .query_row(
                    "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='runner_move_freeze'",
                    [],
                    |_| Ok(()),
                )
                .optional()?
                .map_or("", |()| {
                    " AND session_ref NOT IN (SELECT session_ref FROM runner_move_freeze)"
                });
            // Recheck the state, expiry, dispatch identity and move fence in the
            // write transaction because they may have changed since the scan.
            let mut delete = tx.prepare_cached(&format!(
                "DELETE FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key=?2
                 AND {PRUNABLE_TOMBSTONE} AND changed_at<?3{frozen}"
            ))?;
            let mut deleted = 0;
            for (session, call) in keys {
                deleted += delete.execute(params![session, call, cutoff])?;
            }
            Ok(deleted)
        })?)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn before_tombstone_prune_for_test(&self, before: impl FnOnce() + Send + 'static) {
        *self.before_tombstone_prune.lock().unwrap() = Some(Box::new(before));
    }
}

/// Cursor for one store-wide pass, with a fixed expiry cutoff across all batches.
pub(crate) struct TombstonePrune {
    cutoff: i64,
    after: (String, String),
}

impl TombstonePrune {
    pub(crate) fn new(now: u64) -> Self {
        Self {
            cutoff: now.saturating_sub(TOMBSTONE_KEPT_MS) as i64,
            // The primary key is (session_ref, call_key), and call keys are never empty.
            after: (String::new(), String::new()),
        }
    }

    #[track_caller]
    pub(crate) fn next(&mut self, store: &Store) -> Result<Option<usize>, Error> {
        #[cfg(any(test, feature = "test-seams"))]
        if self.after.1.is_empty() {
            let before = store.before_tombstone_prune.lock().unwrap().take();
            if let Some(before) = before {
                before();
            }
        }
        // Find candidates with a read query: there can be a large gap between
        // expired tombstones. Advance past candidates even if a move protects them.
        let keys: Vec<(String, String)> = store.db.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT session_ref,call_key FROM harness_runner_tool_call
                 WHERE (session_ref,call_key)>(?1,?2) AND state='tombstone' AND changed_at<?3
                 ORDER BY session_ref,call_key LIMIT ?4",
            )?;
            let rows = query.query_map(
                params![
                    self.after.0,
                    self.after.1,
                    self.cutoff,
                    TOMBSTONE_PRUNE_BATCH as i64
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            rows.collect()
        })?;
        let Some(last) = keys.last() else {
            return Ok(None);
        };
        let deleted = store.delete_tool_call_tombstone_batch(self.cutoff, &keys)?;
        self.after.clone_from(last);
        Ok(Some(deleted))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StoreAssembly;

    #[test]
    fn restart_call_checks_skip_retired_and_earlier_calls() {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        use std::cell::Cell;

        thread_local! { static STEPS: Cell<i32> = const { Cell::new(0) }; }
        fn count(event: TraceEvent<'_>) {
            if let TraceEvent::Profile(stmt, _) = event {
                if stmt.sql().contains("FROM harness_runner_tool_call") {
                    STEPS.set(STEPS.get() + stmt.get_status(rusqlite::StatementStatus::VmStep));
                }
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        let store = Store::open(db.clone()).unwrap();
        db.with_conn_fenced(|tx| {
            tx.execute_batch(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4000),
                 calls(k,state,at) AS (
                    SELECT 'old-'||i, CASE i%2 WHEN 0 THEN 'tombstone' ELSE 'done' END, 1 FROM n
                    UNION ALL VALUES ('a','held',2), ('b','dispatched',2), ('c','done',2),
                                     ('d','unknown',3), ('e','done',3), ('f','tombstone',3))
                 INSERT INTO harness_runner_tool_call
                    (session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,
                     scope,deadline_at,state,provider_key,dispatches,changed_at)
                 SELECT 'test',k,k,'i','provider','tool','pin','digest','{}',1,state,k,1,at FROM calls;
                 INSERT INTO harness_runner_call_dispatch
                 SELECT session_ref,call_key,'provider','pin' FROM harness_runner_tool_call WHERE call_key!='e';",
            )
        }).unwrap();
        db.with_conn_mut(|conn| conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(count)))
            .unwrap();
        store
            .write("test", |tx| {
                STEPS.set(0);
                let open = tx.open_tool_call_records()?;
                let open_steps = STEPS.replace(0);
                let mut settled = tx.unjournaled_dispatches_since(2)?;
                let settled_steps = STEPS.replace(0);
                println!("Recovery query VM steps: open={open_steps}, settled={settled_steps}");
                assert_eq!(
                    open.iter().map(|r| r.call_key.as_str()).collect::<Vec<_>>(),
                    ["a", "b"]
                );
                settled.sort();
                assert_eq!(
                    settled,
                    [("c".into(), "c".into()), ("d".into(), "d".into())]
                );
                for steps in [open_steps, settled_steps] {
                    assert!(
                        (1..1000).contains(&steps),
                        "open: {open_steps}, settled: {settled_steps}"
                    );
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn tombstone_prune_continues_past_a_full_batch_of_frozen_calls() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        let store = Store::open(db.clone()).unwrap();
        db.with_conn_fenced(|tx| {
            tx.execute_batch(
                "INSERT INTO runner_move_cut VALUES ('cut','[]','none');
                 INSERT INTO runner_move_freeze VALUES ('frozen','cut','frozen','frozen');",
            )?;
            let mut insert = tx.prepare(
                "INSERT INTO harness_runner_tool_call
                 (session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,
                  scope,deadline_at,state,provider_key,dispatches,changed_at)
                 VALUES (?1,?2,?2,'instance','provider','tool','pin','digest','{}',1,'tombstone',?2,1,1)",
            )?;
            for n in 0..TOMBSTONE_PRUNE_BATCH {
                insert.execute(params!["frozen", n.to_string()])?;
            }
            insert.execute(params!["ready", "expired"])?;
            Ok(())
        })
        .unwrap();

        assert_eq!(
            store
                .prune_tool_call_tombstones(TOMBSTONE_KEPT_MS + 2)
                .unwrap(),
            1
        );
        assert_eq!(
            db.with_read(|conn| conn.query_row(
                "SELECT count(*) FROM harness_runner_tool_call",
                [],
                |r| r.get::<_, i64>(0)
            ))
            .unwrap(),
            TOMBSTONE_PRUNE_BATCH as i64
        );
    }
}
