use super::{
    bus::{Bus, Delivery},
    contract,
    deadline::RequestBudget,
};
use async_trait::async_trait;
use contract::{
    notice::{AdvanceNotice, ViewReady},
    setup::{SetupAnswer, SetupRequest},
    view::{CompactionView, ViewDisposition, ViewGetAnswer, ViewGetRequest},
};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use std::{sync::Arc, time::Duration};
use thalamus_runner_core::{
    compaction::{
        store::Step, Boundary, Engine, Harness, NoticeInput, Plan, SignedPolicy, Transcript,
    },
    TagLedger,
};

pub const NAMESPACE: &str = "cc_async_compaction";
const MIGRATIONS: &[Migration] = &[Migration { version: 1, statements: "
CREATE TABLE cc_async_compaction_setup(session_ref TEXT PRIMARY KEY, answer BLOB NOT NULL);
CREATE TABLE cc_async_compaction_delivery(session_ref TEXT NOT NULL, receipt TEXT NOT NULL, outcome TEXT NOT NULL, PRIMARY KEY(session_ref,receipt)) WITHOUT ROWID;
CREATE TABLE cc_async_compaction_overflow(session_ref TEXT PRIMARY KEY, view_version TEXT, overflow TEXT NOT NULL);
DROP TABLE IF EXISTS usage_facts;
DROP TABLE IF EXISTS usage_boot_state;
" }];

#[derive(Debug)]
pub struct Error(pub String);
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Error {}
impl From<thalamus_runner_core::compaction::Error> for Error {
    fn from(e: thalamus_runner_core::compaction::Error) -> Self {
        Self(e.to_string())
    }
}
impl From<cortexkit_store::StoreError> for Error {
    fn from(e: cortexkit_store::StoreError) -> Self {
        Self(e.to_string())
    }
}

#[async_trait]
pub trait Provider: Send + Sync {
    async fn describe(&self) -> Result<serde_json::Value, String>;
    async fn setup(&self, request: &SetupRequest, budget: Duration) -> Result<Vec<u8>, String>;
    async fn view_get(&self, request: &ViewGetRequest) -> Result<ViewGetAnswer, String>;
}

/// The caller serializes admissions, tag-byte freezing and request boundaries with
/// the gateway's lineage actor. Bus intake only stages a view; it cannot apply one.
pub struct Session {
    store: Arc<SqliteStore>,
    reference: String,
    engine: Engine,
    tags: TagLedger,
    setup_lock: tokio::sync::Mutex<()>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OverflowRecord {
    pub view_version: Option<u64>,
    pub overflow: contract::ride::Overflow,
}
impl Session {
    pub fn open(store: Arc<SqliteStore>, reference: &str) -> Result<Self, Error> {
        let engine = Engine::open(store.clone(), reference)?;
        if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
            return Err(Error("async gateway schema is ahead of this binary".into()));
        }
        let tags = TagLedger::from_shared(store.clone()).map_err(|e| Error(e.to_string()))?;
        Ok(Self {
            store,
            reference: reference.into(),
            engine,
            tags,
            setup_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// A recorded Setup is replayed without another RPC, including after restart.
    /// Refusals and malformed replies never acquire the write-once ready slot.
    pub async fn setup(
        &self,
        provider: &impl Provider,
        request: &SetupRequest,
        budget: Duration,
    ) -> Result<SetupAnswer, Error> {
        let _setup = self.setup_lock.lock().await;
        if let Some(answer) = self.recorded_setup()? {
            return Ok(answer);
        }
        super::check_describe(&provider.describe().await.map_err(Error)?)?;
        if request
            .params
            .get("serializer_profile")
            .and_then(serde_json::Value::as_str)
            != Some(super::SERIALIZER_PROFILE)
        {
            return Err(Error("invalid_params: params.serializer_profile".into()));
        }
        let wire = tokio::time::timeout(budget, provider.setup(request, budget))
            .await
            .map_err(|_| Error("compaction_unavailable: setup deadline".into()))?
            .map_err(|e| Error(format!("compaction_unavailable: {e}")))?;
        let answer: SetupAnswer = serde_json::from_slice(&wire)
            .map_err(|_| Error("compaction_unavailable: invalid setup".into()))?;
        if answer.request_id() != request.request_id {
            return Err(Error(
                "compaction_unavailable: setup request mismatch".into(),
            ));
        }
        let SetupAnswer::Ready {
            initial, ceiling, ..
        } = &answer
        else {
            let SetupAnswer::Refuse { code, reason, .. } = &answer else {
                unreachable!()
            };
            return Err(Error(format!("{}: {reason}", code.as_str())));
        };
        super::check_setup_echo(&serde_json::from_slice(&wire).map_err(|e| Error(e.to_string()))?)?;
        initial.check().map_err(|e| Error(e.name().into()))?;
        if let Some(ceiling) = ceiling {
            ceiling.check().map_err(|e| Error(e.name().into()))?;
        }
        let end = request
            .newest
            .as_ref()
            .map_or(Some(0), |m| m.ordinal.checked_add(1))
            .ok_or_else(|| Error("setup coverage overflow".into()))?;
        if initial.range.to > end {
            return Err(Error("setup range beyond admitted history".into()));
        }
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO cc_async_compaction_setup VALUES (?1,?2)",
                params![self.reference, wire],
            )?;
            Ok(())
        })?;
        self.recorded_setup()?
            .ok_or_else(|| Error("setup record missing".into()))
    }

    pub fn recorded_setup(&self) -> Result<Option<SetupAnswer>, Error> {
        let bytes: Option<Vec<u8>> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT answer FROM cc_async_compaction_setup WHERE session_ref=?1",
                [&self.reference],
                |r| r.get(0),
            )
            .optional()
        })?;
        bytes
            .map(|bytes| serde_json::from_slice(&bytes).map_err(|e| Error(e.to_string())))
            .transpose()
    }

    pub fn boundary(
        &self,
        lineage: &str,
        transcript: &[Transcript],
        harness: &impl Harness,
        policy: SignedPolicy,
    ) -> Result<Boundary, Error> {
        if self.recorded_setup()?.is_none() {
            return Err(Error("compaction_unavailable: setup not recorded".into()));
        }
        Ok(self.engine.step(Step {
            lineage,
            transcript,
            ledger: &self.tags,
            render_tags: false,
            provider: "anthropic",
            render_assistant_text_tags: false,
            harness,
            signed_policy: policy,
            revert_below: transcript.len() as u64,
        })?)
    }

    pub fn initial_plan(&self) -> Result<Plan, Error> {
        let Some(SetupAnswer::Ready { initial, .. }) = self.recorded_setup()? else {
            return Err(Error("compaction_unavailable: setup not recorded".into()));
        };
        let mut plan = Plan::default();
        plan.edits
            .push(thalamus_runner_core::compaction::Edit::ReplaceRange {
                from: initial.range.from,
                to: initial.range.to,
                bytes: serde_json::to_string(&initial.replacement)
                    .map_err(|e| Error(e.to_string()))?,
            });
        Ok(plan)
    }

    /// record_notice commits sequence, headers and consumed events before a bus
    /// implementation can observe the claim check. Publish failures retain it.
    pub fn advanced(&self, input: NoticeInput<'_>) -> Result<AdvanceNotice, Error> {
        Ok(self.engine.record_notice(input)?)
    }

    pub async fn publish_pending(&self, bus: &impl Bus) -> Result<usize, Error> {
        let pending = self.engine.unpublished()?;
        let mut count = 0;
        for notice in pending {
            bus.publish(&notice).await.map_err(Error)?;
            self.engine.published(notice.seq)?;
            count += 1;
        }
        Ok(count)
    }

    /// Stage the replacement named by a view_ready event without changing the
    /// model-facing history. Only boundary() applies it; a missed event leaves
    /// the previous replacement active rather than forwarding the client's array.
    pub fn intake(
        &self,
        ready: &ViewReady,
        view: &CompactionView,
        lineage: &str,
        transcript: &[Transcript],
    ) -> Result<ViewDisposition, Error> {
        Ok(self
            .engine
            .intake(ready, view, lineage, transcript, transcript.len() as u64)?)
    }

    /// The bus worker routes known session references here. Unknown sessions are
    /// acknowledged and dropped by that worker, without fetching provider data.
    pub async fn consume(
        &self,
        delivery: &Delivery,
        provider: &impl Provider,
        bus: &impl Bus,
        lineage: &str,
        transcript: &[Transcript],
    ) -> Result<(), Error> {
        let ready = ViewReady::from_headers(&delivery.headers).map_err(|e| Error(e.name()))?;
        if ready.session_ref != self.reference {
            return Err(Error("view ready routed to wrong session".into()));
        }
        let recorded: bool = self.store.with_read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM cc_async_compaction_delivery WHERE session_ref=?1 AND receipt=?2)", params![self.reference, delivery.receipt], |r| r.get(0),
        ))?;
        if !recorded {
            let request = ViewGetRequest::new(&ready.session_ref, ready.view_version);
            let fetched = provider.view_get(&request).await.map_err(Error)?;
            let outcome = match fetched {
                ViewGetAnswer::View { view } => {
                    format!("{:?}", self.intake(&ready, &view, lineage, transcript)?)
                }
                ViewGetAnswer::Refuse { code, .. } => format!("refuse:{code}"),
                _ => "unknown_answer".into(),
            };
            self.store.with_conn_fenced(|conn| {
                conn.execute(
                    "INSERT OR IGNORE INTO cc_async_compaction_delivery VALUES (?1,?2,?3)",
                    params![self.reference, delivery.receipt, outcome],
                )?;
                Ok(())
            })?;
        }
        bus.ack(&delivery.receipt).await.map_err(Error)
    }

    /// Freeze the provider policy, but clip this pause to the HTTP request's
    /// remaining first-byte allowance. An exhausted budget refuses, never sends.
    pub fn ceiling_machine(
        &self,
        budget: &RequestBudget,
    ) -> Result<thalamus_runner_core::compaction::rides::Machine, Error> {
        let Some(SetupAnswer::Ready { mut ceiling, .. }) = self.recorded_setup()? else {
            return Err(Error("compaction_unavailable: setup not recorded".into()));
        };
        if let Some(policy) = &mut ceiling {
            policy.wait_ms = budget
                .pause_ms(policy.wait_ms)
                .ok_or_else(|| Error("context_ceiling: request deadline exhausted".into()))?;
        }
        thalamus_runner_core::compaction::rides::Machine::new(&self.reference, ceiling, None)
            .map_err(Error)
    }

    /// The observer of the failed send supplies that send's applied version,
    /// not the version that a concurrent later boundary may already have applied.
    pub fn record_overflow(
        &self,
        status: u16,
        body: &[u8],
        view_version: Option<u64>,
    ) -> Result<bool, Error> {
        if (200..300).contains(&status) {
            return Ok(false);
        }
        let bounded = &body[..body.len().min(64 * 1024)];
        let value: serde_json::Value = match serde_json::from_slice(bounded) {
            Ok(value) => value,
            Err(_) => return Ok(false),
        };
        let Some(overflow) = value["error"]["message"]
            .as_str()
            .and_then(super::deadline::overflow)
        else {
            return Ok(false);
        };
        let json = serde_json::to_string(&overflow).map_err(|e| Error(e.to_string()))?;
        self.store.with_conn_fenced(|conn| {
            conn.execute("INSERT INTO cc_async_compaction_overflow VALUES (?1,?2,?3) ON CONFLICT(session_ref) DO UPDATE SET view_version=excluded.view_version,overflow=excluded.overflow", params![self.reference, view_version.map(|v| v.to_string()), json])?;
            Ok(())
        })?;
        Ok(true)
    }

    pub fn pending_overflow(&self) -> Result<Option<OverflowRecord>, Error> {
        let row: Option<(Option<String>, String)> = self.store.with_read(|conn| conn.query_row("SELECT view_version,overflow FROM cc_async_compaction_overflow WHERE session_ref=?1", [&self.reference], |r| Ok((r.get(0)?, r.get(1)?))).optional())?;
        row.map(|(version, json)| {
            Ok(OverflowRecord {
                view_version: version
                    .map(|v| {
                        v.parse()
                            .map_err(|_| Error("stored overflow version".into()))
                    })
                    .transpose()?,
                overflow: serde_json::from_str(&json).map_err(|e| Error(e.to_string()))?,
            })
        })
        .transpose()
    }

    pub fn begin_ceiling(
        &self,
        machine: &mut thalamus_runner_core::compaction::rides::Machine,
        clock: &impl thalamus_runner_core::compaction::rides::Clock,
        size: u64,
        window: u64,
        applied_version: Option<u64>,
    ) -> Result<thalamus_runner_core::compaction::rides::Action, Error> {
        use thalamus_runner_core::compaction::rides::Action;
        let pending = self.pending_overflow()?;
        let mut action = machine.begin(
            clock,
            size,
            window,
            pending.is_some(),
            pending.as_ref().map_or(applied_version, |p| p.view_version),
        );
        if let Action::Ride(request) = &mut action {
            request.overflow = pending.map(|p| p.overflow);
        }
        Ok(action)
    }

    pub fn clear_overflow_after_newer_view(&self, applied_version: u64) -> Result<bool, Error> {
        let Some(pending) = self.pending_overflow()? else {
            return Ok(false);
        };
        if pending.view_version.is_some_and(|v| applied_version <= v) {
            return Ok(false);
        }
        let json = serde_json::to_string(&pending.overflow).map_err(|e| Error(e.to_string()))?;
        Ok(self.store.with_conn_fenced(|conn| {
            conn.execute(
                "DELETE FROM cc_async_compaction_overflow WHERE session_ref=?1 AND view_version IS ?2 AND overflow=?3",
                params![self.reference, pending.view_version.map(|v| v.to_string()), json],
            )
        })? > 0)
    }
}

#[cfg(test)]
mod tests;
