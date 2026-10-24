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
        store::Step, Boundary, Engine, Harness, NoticeInput, Plan, SignedPolicy, TagRender,
        Transcript,
    },
    TagStore,
};

pub const NAMESPACE: &str = "cc_async_compaction";
pub const MIGRATIONS: &[Migration] = &[Migration { version: 1, statements: "
CREATE TABLE cc_async_compaction_setup(session_ref TEXT PRIMARY KEY, answer BLOB NOT NULL);
CREATE TABLE cc_async_compaction_delivery(session_ref TEXT NOT NULL, receipt TEXT NOT NULL, outcome TEXT NOT NULL, PRIMARY KEY(session_ref,receipt)) WITHOUT ROWID;
CREATE TABLE cc_async_compaction_overflow(session_ref TEXT PRIMARY KEY, view_version TEXT, overflow TEXT NOT NULL);
DROP TABLE IF EXISTS usage_facts;
DROP TABLE IF EXISTS usage_boot_state;
" }, Migration { version: 2, statements: "
CREATE TABLE cc_async_compaction_binding(session_ref TEXT PRIMARY KEY, binding TEXT NOT NULL);
CREATE TABLE cc_async_compaction_guidance(session_ref TEXT NOT NULL, model TEXT NOT NULL, frozen TEXT NOT NULL, PRIMARY KEY(session_ref,model)) WITHOUT ROWID;
CREATE TABLE cc_async_compaction_context(session_ref TEXT PRIMARY KEY, model TEXT NOT NULL, surface TEXT NOT NULL, events TEXT NOT NULL);
CREATE TABLE cc_async_compaction_loss(session_ref TEXT PRIMARY KEY, original_scope TEXT NOT NULL, floors TEXT NOT NULL);
CREATE TABLE cc_async_compaction_generation(session_ref TEXT PRIMARY KEY, generation_floor TEXT NOT NULL);
CREATE TABLE cc_async_compaction_branch(session_ref TEXT PRIMARY KEY, original_scope TEXT NOT NULL, target_scope TEXT);
" }, Migration { version: 3, statements: "
-- One row per model reply a managed conversation admitted, by the digest of its ingest
-- bytes: a new session's first request is matched against it to recognise a fork.
CREATE TABLE cc_async_compaction_fork_witness(digest TEXT NOT NULL, session_ref TEXT NOT NULL, session_id TEXT NOT NULL, PRIMARY KEY(digest,session_ref)) WITHOUT ROWID;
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

/// Keep a Setup refusal's wire code separate from its diagnostic text. The
/// gateway must not infer a terminal structural refusal from a reason string or
/// from another concurrent turn's last-refusal diagnostic.
#[derive(Debug)]
pub struct SetupFailure {
    pub code: Option<contract::errors::RefuseCode>,
    error: Error,
}
impl std::fmt::Display for SetupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.error, f)
    }
}
impl std::error::Error for SetupFailure {}
impl From<Error> for SetupFailure {
    fn from(error: Error) -> Self {
        Self { code: None, error }
    }
}
impl From<cortexkit_store::StoreError> for SetupFailure {
    fn from(error: cortexkit_store::StoreError) -> Self {
        Error::from(error).into()
    }
}

#[async_trait]
pub trait Provider: Send + Sync {
    async fn catalog(
        &self,
        _request: &cortexkit_role_tool_provider::catalog::CatalogRequest,
    ) -> Result<cortexkit_role_tool_provider::catalog::CatalogAnswer, String> {
        Err("guidance_unavailable".into())
    }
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
    tags: TagStore,
    setup_lock: tokio::sync::Mutex<()>,
    last_setup_refusal: std::sync::Mutex<Option<SetupRefusal>>,
}

/// The typed fields of a provider's Setup refusal: the contract's code and the
/// provider's own code, when it sends one (Magic Context says `bus_not_ready`
/// while its compaction bus is still connecting).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct SetupRefusal {
    pub code: String,
    pub provider_code: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OverflowRecord {
    pub view_version: Option<u64>,
    pub overflow: contract::ride::Overflow,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Binding {
    pub project: String,
    pub session: String,
    pub session_id: String,
    pub agent_id: Option<String>,
    pub provider: String,
    pub scope: thalamus_core::mid::cc_step_state::Scope,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Guidance {
    pub text: String,
    pub digest: String,
    pub tools: Vec<String>,
    pub composition: serde_json::Map<String, serde_json::Value>,
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub struct RecoveryFloors {
    pub tags: u64,
    pub lineage_generation: u64,
    pub notice_seq: u64,
}

// Head and worker guidance are distinct catalog items. A worker needs the
// conversation's model to select its tool surface, not a provider default.
pub const HEAD_GUIDANCE_PRESET: &str = "head";
pub const WORKER_GUIDANCE_PRESET: &str = "worker";

impl Session {
    pub fn main_model(&self) -> Result<Option<String>, Error> {
        Ok(self.store.with_read(|conn| {
            conn.query_row(
                "SELECT model FROM cc_async_compaction_context WHERE session_ref=?1",
                [&self.reference],
                |r| r.get(0),
            )
            .optional()
        })?)
    }
    pub fn pending_branch(
        &self,
    ) -> Result<
        Option<(
            thalamus_core::mid::cc_step_state::Scope,
            Option<thalamus_core::mid::cc_step_state::Scope>,
        )>,
        Error,
    > {
        let row:Option<(String,Option<String>)>=self.store.with_read(|conn|conn.query_row("SELECT original_scope,target_scope FROM cc_async_compaction_branch WHERE session_ref=?1",[&self.reference],|r|Ok((r.get(0)?,r.get(1)?))).optional())?;
        row.map(|(old, new)| {
            Ok((
                serde_json::from_str(&old).map_err(|e| Error(e.to_string()))?,
                new.map(|s| serde_json::from_str(&s).map_err(|e| Error(e.to_string())))
                    .transpose()?,
            ))
        })
        .transpose()
    }
    pub fn begin_branch(
        &self,
        scope: &thalamus_core::mid::cc_step_state::Scope,
    ) -> Result<(), Error> {
        let scope = serde_json::to_string(scope).map_err(|e| Error(e.to_string()))?;
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO cc_async_compaction_branch VALUES (?1,?2,NULL)",
                params![self.reference, scope],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    pub fn target_branch(
        &self,
        scope: &thalamus_core::mid::cc_step_state::Scope,
    ) -> Result<(), Error> {
        let scope = serde_json::to_string(scope).map_err(|e| Error(e.to_string()))?;
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "UPDATE cc_async_compaction_branch SET target_scope=?2 WHERE session_ref=?1",
                params![self.reference, scope],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    pub fn finish_branch(&self) -> Result<(), Error> {
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "DELETE FROM cc_async_compaction_branch WHERE session_ref=?1",
                [&self.reference],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    pub fn recovery_generation_floor(&self) -> Result<u64, Error> {
        let value: Option<String> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT generation_floor FROM cc_async_compaction_generation WHERE session_ref=?1",
                [&self.reference],
                |r| r.get(0),
            )
            .optional()
        })?;
        value
            .map(|v| {
                v.parse()
                    .map_err(|_| Error("invalid recovery generation floor".into()))
            })
            .transpose()
            .map(|v| v.unwrap_or(0))
    }
    pub fn pending_state_loss(
        &self,
    ) -> Result<Option<(thalamus_core::mid::cc_step_state::Scope, RecoveryFloors)>, Error> {
        let row: Option<(String, String)> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT original_scope,floors FROM cc_async_compaction_loss WHERE session_ref=?1",
                [&self.reference],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
        })?;
        row.map(|(scope, floors)| {
            Ok((
                serde_json::from_str(&scope).map_err(|e| Error(e.to_string()))?,
                serde_json::from_str(&floors).map_err(|e| Error(e.to_string()))?,
            ))
        })
        .transpose()
    }
    pub fn begin_state_loss(
        &self,
        scope: &thalamus_core::mid::cc_step_state::Scope,
        mut floors: RecoveryFloors,
    ) -> Result<(), Error> {
        if floors.tags >= i64::MAX as u64 || floors.notice_seq == u64::MAX {
            return Err(Error("recovery counter space exhausted".into()));
        }
        let original = if let Some((old, previous)) = self.pending_state_loss()? {
            floors.tags = floors.tags.max(previous.tags);
            floors.lineage_generation = floors.lineage_generation.max(previous.lineage_generation);
            floors.notice_seq = floors.notice_seq.max(previous.notice_seq);
            old
        } else {
            scope.clone()
        };
        let scope = serde_json::to_string(&original).map_err(|e| Error(e.to_string()))?;
        let floors = serde_json::to_string(&floors).map_err(|e| Error(e.to_string()))?;
        self.store.with_conn_fenced(|conn| {conn.execute("INSERT INTO cc_async_compaction_loss VALUES (?1,?2,?3) ON CONFLICT(session_ref) DO UPDATE SET floors=excluded.floors",params![self.reference,scope,floors])?;Ok(())})?;
        Ok(())
    }
    pub fn reset_engine_after_loss(&self, notice_floor: u64) -> Result<(), Error> {
        self.engine.reset_after_state_loss()?;
        self.engine.raise_notice_floor(notice_floor)?;
        Ok(())
    }
    pub fn reset_engine_for_branch(&self) -> Result<(), Error> {
        Ok(self.engine.reset_after_state_loss()?)
    }
    pub fn finish_state_loss(&self, floors: RecoveryFloors) -> Result<(), Error> {
        self.store.with_conn_fenced(|conn|{
            conn.execute("DELETE FROM cc_async_compaction_branch WHERE session_ref=?1",[&self.reference])?;
            conn.execute("INSERT INTO cc_async_compaction_generation VALUES (?1,?2) ON CONFLICT(session_ref) DO UPDATE SET generation_floor=excluded.generation_floor",params![self.reference,floors.lineage_generation.to_string()])?;
            conn.execute("DELETE FROM cc_async_compaction_overflow WHERE session_ref=?1",[&self.reference])?;
            conn.execute("UPDATE cc_async_compaction_context SET events='[]' WHERE session_ref=?1",[&self.reference])?;
            conn.execute("DELETE FROM cc_async_compaction_loss WHERE session_ref=?1",[&self.reference])?;
            Ok(())
        })?;
        Ok(())
    }
    pub fn applied_view(&self) -> Option<Arc<CompactionView>> {
        self.engine.applied_view()
    }
    /// The refusal from this session's most recent Setup attempt, or `None` when
    /// that attempt was not refused (or no attempt was needed).
    pub fn last_setup_refusal(&self) -> Option<SetupRefusal> {
        self.last_setup_refusal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub fn pending_version(&self) -> Option<u64> {
        self.engine.pending_version()
    }
    pub fn marker_due(&self) -> Option<(u64, contract::view::ViewCut)> {
        self.engine.marker_due()
    }
    pub fn has_pending_marker(&self) -> Result<bool, Error> {
        Ok(self.engine.has_pending_marker()?)
    }
    pub fn current_plan(&self) -> Result<Plan, Error> {
        match self.engine.applied_view() {
            Some(view) => Ok(thalamus_runner_core::compaction::plan::preferred_plan(
                &view,
            )),
            None => self.initial_plan(),
        }
    }
    pub fn bindings(store: &SqliteStore) -> Result<Vec<(String, Binding)>, Error> {
        let rows: Vec<(String, String)> = store.with_read(|conn| {
            let mut query =
                conn.prepare("SELECT session_ref,binding FROM cc_async_compaction_binding")?;
            let rows = query.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            rows.collect()
        })?;
        rows.into_iter()
            .map(|(reference, json)| {
                Ok((
                    reference,
                    serde_json::from_str(&json).map_err(|e| Error(e.to_string()))?,
                ))
            })
            .collect()
    }

    /// Forget this conversation's fork evidence, the digests of the model replies it
    /// admitted. The gateway has no conversation expiry or deletion today; whatever
    /// later removes a conversation's binding must call this with it, so the replies of
    /// a conversation that is gone never mark a new session as its fork. A witness
    /// whose binding is gone already stops counting (`admission::fork_parent`); this
    /// removes the rows too.
    pub fn forget_fork_witness(&self) -> Result<(), Error> {
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "DELETE FROM cc_async_compaction_fork_witness WHERE session_ref=?1",
                [&self.reference],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    /// Whether the gateway has bound a conversation to `reference`, without loading
    /// every binding.
    pub fn is_bound(store: &SqliteStore, reference: &str) -> Result<bool, Error> {
        Ok(store.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM cc_async_compaction_binding WHERE session_ref=?1)",
                [reference],
                |r| r.get(0),
            )
        })?)
    }

    pub fn bind(&self, binding: &Binding) -> Result<(), Error> {
        let json = serde_json::to_string(binding).map_err(|e| Error(e.to_string()))?;
        self.store.with_conn_fenced(|conn| {
            conn.execute("INSERT INTO cc_async_compaction_binding VALUES (?1,?2) ON CONFLICT(session_ref) DO UPDATE SET binding=excluded.binding", params![self.reference,json])?;
            Ok(())
        })?;
        Ok(())
    }

    pub async fn guidance(
        &self,
        provider: &impl Provider,
        module: &str,
        model: &str,
        worker: bool,
        refresh: bool,
    ) -> Result<Guidance, Error> {
        use cortexkit_role_tool_provider::catalog::{
            composition_digest, system_text_digest, CatalogRequest, SystemTextItem,
        };
        let stored: Option<String> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT frozen FROM cc_async_compaction_guidance WHERE session_ref=?1 AND model=?2",
                params![self.reference, model],
                |r| r.get(0),
            )
            .optional()
        })?;
        if let Some(json) = stored.filter(|_| !refresh) {
            return serde_json::from_str(&json).map_err(|e| Error(e.to_string()));
        }
        // One preset for both fetches and for both items of the second. A provider
        // serves each preset its own tools, so a preflight under another preset lists
        // tools the composed request does not serve, and a text item whose preset
        // differs from the tool item's (absent means the provider's default) is refused.
        let preset = if worker {
            WORKER_GUIDANCE_PRESET
        } else {
            HEAD_GUIDANCE_PRESET
        };
        // The provider this gateway sets up compaction with is the session's
        // compaction provider, and both fetches say so: a provider serves its
        // compacting tools (such as ctx_reduce) and text only to a session that
        // compacts. The tool-provider contract keeps `composition` off a preflight,
        // so the preflight asks through the provider's own `compacting` param, which
        // attach requires the provider to support (`compacting-preflight/v1`). Its
        // answer lists the compacting tools the composed request below must name,
        // and the composed request carries the same param so the two always agree.
        let compacting: serde_json::Map<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({ "compacting": true }))
                .map_err(|e| Error(e.to_string()))?;
        let offered = provider
            .catalog(
                &CatalogRequest::new(compacting.clone())
                    .with_preset(preset)
                    .with_system_text(SystemTextItem {
                        preset: Some(preset.into()),
                        params: compacting.clone(),
                    }),
            )
            .await
            .map_err(|e| Error(format!("guidance_unavailable: {e}")))?;
        let mut names: Vec<String> = offered.tools.iter().map(|t| t.name.clone()).collect();
        names.sort();
        if names.windows(2).any(|p| p[0] == p[1]) {
            return Err(Error(
                "guidance_unavailable: duplicate canonical tool".into(),
            ));
        }
        let tools: Vec<_> = offered
            .tools
            .iter()
            .map(|t| serde_json::json!({"name":t.name,"capabilities":t.capabilities}))
            .collect();
        let composition: serde_json::Map<String,serde_json::Value> = serde_json::from_value(serde_json::json!({"compaction":{"provider":module},"providers":[{"provider":module,"tools":tools}],"step_transform_items":[]})).map_err(|e| Error(e.to_string()))?;
        let expected = composition_digest(&serde_json::Value::Object(composition.clone()))
            .map_err(|e| Error(e.to_string()))?;
        let request = CatalogRequest::new(compacting.clone())
            .with_preset(preset)
            .with_composition(composition.clone())
            .with_system_text(SystemTextItem {
                preset: Some(preset.into()),
                params: serde_json::from_value(if worker {
                    serde_json::json!({"model":model,"compacting":true})
                } else {
                    serde_json::json!({"compacting":true})
                })
                .map_err(|e| Error(e.to_string()))?,
            });
        let answer = provider
            .catalog(&request)
            .await
            .map_err(|e| Error(format!("guidance_unavailable: {e}")))?;
        let text = answer
            .system_text
            .ok_or_else(|| Error("guidance_unavailable: missing system_text".into()))?;
        let bytes = text
            .text
            .ok_or_else(|| Error("guidance_unavailable: refused system_text".into()))?;
        if text.item_digest != system_text_digest(&bytes)
            || text.tool_names.as_ref() != Some(&names)
            || answer
                .composition_digest
                .as_ref()
                .is_some_and(|digest| digest != &expected)
            || text
                .composition_digest
                .as_ref()
                .is_some_and(|digest| digest != &expected)
        {
            return Err(Error(
                "guidance_unavailable: catalog text/tool/digest mismatch".into(),
            ));
        }
        let guidance = Guidance {
            text: bytes,
            digest: text.item_digest,
            tools: names,
            composition,
        };
        let json = serde_json::to_string(&guidance).map_err(|e| Error(e.to_string()))?;
        self.store.with_conn_fenced(|conn| {
            conn.execute("INSERT INTO cc_async_compaction_guidance VALUES (?1,?2,?3) ON CONFLICT(session_ref,model) DO UPDATE SET frozen=excluded.frozen",params![self.reference,model,json])?;
            Ok(())
        })?;
        Ok(guidance)
    }

    pub fn request_context(
        &self,
        model: &str,
        surface: &str,
    ) -> Result<Vec<contract::ride::RideCause>, Error> {
        let mut causes = Vec::new();
        self.store.with_conn_fenced(|conn| {
            let previous: Option<(String,String,String)> = conn.query_row("SELECT model,surface,events FROM cc_async_compaction_context WHERE session_ref=?1", [&self.reference], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let mut events: Vec<String> = previous.as_ref().map(|p| serde_json::from_str(&p.2)).transpose().map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?.unwrap_or_default();
            if let Some((old,old_surface,_)) = previous {
                if old != model { causes.push(contract::ride::RideCause::ModelChange); if !events.iter().any(|e| e == "model_change") {events.push("model_change".into());} }
                if old_surface != surface { causes.push(contract::ride::RideCause::SurfaceChange); if !events.iter().any(|e| e == "surface_change") {events.push("surface_change".into());} }
            }
            let events = serde_json::to_string(&events).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            conn.execute("INSERT INTO cc_async_compaction_context VALUES (?1,?2,?3,?4) ON CONFLICT(session_ref) DO UPDATE SET model=excluded.model,surface=excluded.surface,events=excluded.events", params![self.reference,model,surface,events])?;
            Ok(())
        })?;
        Ok(causes)
    }

    pub fn queue_event(&self, event: contract::notice::Event, sent_ttl: bool) -> Result<(), Error> {
        Ok(self.engine.queue_event(event, sent_ttl)?)
    }
    pub fn marker_outcome(
        &self,
        version: u64,
        cut: &str,
        outcome: contract::notice::MarkerOutcome,
    ) -> Result<(), Error> {
        Ok(self.engine.marker_outcome(version, cut, outcome)?)
    }

    pub fn open(
        store: Arc<SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        reference: &str,
    ) -> Result<Self, Error> {
        let engine = Engine::open(store.clone(), high_water.clone(), reference)?;
        if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
            return Err(Error("async gateway schema is ahead of this binary".into()));
        }
        let tags =
            TagStore::from_shared(store.clone(), high_water).map_err(|e| Error(e.to_string()))?;
        Ok(Self {
            store,
            reference: reference.into(),
            engine,
            tags,
            setup_lock: tokio::sync::Mutex::new(()),
            last_setup_refusal: std::sync::Mutex::new(None),
        })
    }

    /// A recorded Setup is replayed without another RPC, including after restart.
    /// Refusals and malformed replies never acquire the write-once ready slot.
    pub async fn setup(
        &self,
        provider: &impl Provider,
        request: &SetupRequest,
        budget: Duration,
    ) -> Result<SetupAnswer, SetupFailure> {
        let _setup = self.setup_lock.lock().await;
        *self
            .last_setup_refusal
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        if let Some(answer) = self.recorded_setup()? {
            return Ok(answer);
        }
        let describe = provider.describe().await.map_err(Error)?;
        super::check_describe(&describe)?;
        if let Some(set) = crate::reminders::templates_from_describe(&describe).map_err(Error)? {
            crate::reminders::Reminders::open(self.store.clone())
                .map_err(Error)?
                .freeze(&self.reference, &set)
                .map_err(Error)?;
        }
        if request
            .params
            .get("serializer_profile")
            .and_then(serde_json::Value::as_str)
            != Some(super::SERIALIZER_PROFILE)
        {
            return Err(Error("invalid_params: params.serializer_profile".into()).into());
        }
        let wire = tokio::time::timeout(budget, provider.setup(request, budget))
            .await
            .map_err(|_| Error("compaction_unavailable: setup deadline".into()))?
            .map_err(|e| Error(format!("compaction_unavailable: {e}")))?;
        let answer: SetupAnswer = serde_json::from_slice(&wire)
            .map_err(|_| Error("compaction_unavailable: invalid setup".into()))?;
        if answer.request_id() != request.request_id {
            return Err(Error("compaction_unavailable: setup request mismatch".into()).into());
        }
        let Some(initial) = answer.initial() else {
            let Some(code) = answer.refuse_code() else {
                return Err(Error("compaction_unavailable: unknown setup answer".into()).into());
            };
            let reason = answer.refuse_reason().unwrap_or_default();
            *self
                .last_setup_refusal
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(SetupRefusal {
                code: code.as_str().to_string(),
                provider_code: answer.provider_code().map(str::to_owned),
            });
            return Err(SetupFailure {
                code: Some(code.clone()),
                error: Error(format!("{}: {reason}", code.as_str())),
            });
        };
        super::check_setup_echo(&serde_json::from_slice(&wire).map_err(|e| Error(e.to_string()))?)?;
        initial.check().map_err(|e| Error(e.name().into()))?;
        if let Some(ceiling) = answer.ceiling() {
            ceiling.check().map_err(|e| Error(e.name().into()))?;
        }
        let end = request
            .newest
            .as_ref()
            .map_or(Some(0), |m| m.ordinal.checked_add(1))
            .ok_or_else(|| Error("setup coverage overflow".into()))?;
        if initial.range.to > end {
            return Err(Error("setup range beyond admitted history".into()).into());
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
            .map_err(Into::into)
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

    /// One step boundary over the lineage's admitted `sources`, which `transcript`
    /// presents to the engine. Admission already froze each message's numbers into
    /// the bytes the gateway forwards, so the engine renders only the placeholders of
    /// dropped counted parts, from the same numbering.
    pub fn boundary(
        &self,
        lineage: &str,
        sources: &[thalamus_core::mid::cc_step_state::SourceMessage],
        transcript: &[Transcript],
        harness: &impl Harness,
        policy: SignedPolicy,
    ) -> Result<Boundary, Error> {
        if self.recorded_setup()?.is_none() {
            return Err(Error("compaction_unavailable: setup not recorded".into()));
        }
        let numbering = super::admission::compute(&self.tags, &self.reference, lineage, sources)?;
        Ok(self.engine.step(Step {
            lineage,
            transcript,
            tags: TagRender::Frozen(&numbering),
            provider: "anthropic",
            harness,
            signed_policy: policy,
            revert_below: transcript.len() as u64,
        })?)
    }

    pub fn initial_plan(&self) -> Result<Plan, Error> {
        let answer = self.recorded_setup()?;
        let Some(initial) = answer.as_ref().and_then(SetupAnswer::initial) else {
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
        let pending: Option<String> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT events FROM cc_async_compaction_context WHERE session_ref=?1",
                [&self.reference],
                |r| r.get(0),
            )
            .optional()
        })?;
        if let Some(pending) = pending {
            let events: Vec<String> =
                serde_json::from_str(&pending).map_err(|e| Error(e.to_string()))?;
            for event in events {
                self.engine.queue_event(
                    contract::notice::Event::parse(&event).map_err(|e| Error(e.name()))?,
                    false,
                )?;
            }
        }
        let notice = self.engine.record_notice(input)?;
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "UPDATE cc_async_compaction_context SET events='[]' WHERE session_ref=?1",
                [&self.reference],
            )?;
            Ok(())
        })?;
        Ok(notice)
    }

    pub async fn publish_pending(&self, bus: &(impl Bus + ?Sized)) -> Result<usize, Error> {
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
        bus: &(impl Bus + ?Sized),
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
        sent_ttl_ms: Option<u64>,
    ) -> Result<thalamus_runner_core::compaction::rides::Machine, Error> {
        let Some(answer) = self.recorded_setup()?.filter(SetupAnswer::is_ready) else {
            return Err(Error("compaction_unavailable: setup not recorded".into()));
        };
        let mut ceiling = answer.ceiling().cloned();
        if let Some(policy) = &mut ceiling {
            policy.wait_ms = budget
                .pause_ms(policy.wait_ms)
                .ok_or_else(|| Error("context_ceiling: request deadline exhausted".into()))?;
        }
        thalamus_runner_core::compaction::rides::Machine::new(&self.reference, ceiling, sent_ttl_ms)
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
