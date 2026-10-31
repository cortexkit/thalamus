//! `export-moved-session pages`: what this runner will serve for a moved session's
//! adoption lineage, and the Setup it will send, produced offline before the session's
//! head starts.
//!
//! Magic Context's offline first pass prepares the moved session from these files, and
//! the first live Setup and reads must equal them. So this runs the runner's own code on
//! a scratch store: the head starts as `harness.host_start` starts it, the plugin's
//! open names the window's marker key, Setup runs against a provider scripted to answer
//! with the move's checkpoint, the window OpenCode will give the plugin is ingested as
//! its first batch, and `session.read` pages it with the provider's own parameters. The
//! copied OpenCode database stands in for the host. Plan admission fetches no tool
//! catalogs: each provider answers with exactly the tools the plan's composition names,
//! which changes nothing Setup or a read carries.
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, value::RawValue, Map, Value};

use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
use crate::management::OpenModel;
use crate::native_tools::{OpenedRoute, Outcome, Provider, Route};
use crate::runner::host::{Host, HostState, Launch, Launched};
use crate::Error;
use thalamus_harness::contract::{
    DeliverError, HarnessIdentity, HostHandle, HostId, InterruptError, SessionHandle, SessionId,
};
use thalamus_harness::ledger::{DeliveryRequest, Receipt};
use thalamus_harness::read_surface::{ReadError, Usage};

/// The parameters Magic Context's live first pass sends to `session.read`, which these pages
/// repeat so the offline and live pages carry the same bytes.
const READ_MAX_BYTES: u64 = 1_048_576;

#[derive(Debug, PartialEq)]
pub(crate) struct Args {
    db: PathBuf,
    session: String,
    cut: String,
    tag_checkpoint: u64,
    plan: PathBuf,
    model: OpenModel,
    variant: Option<String>,
    window: u64,
    output: Option<u64>,
    project_root: PathBuf,
    store: PathBuf,
    out: PathBuf,
}

/// Parse `pages --db --session --cut --tag-checkpoint --plan --model <provider/model>
/// --window --project-root --store --out [--output] [--variant]`. Each flag once;
/// anything else is refused before a file is opened.
pub(crate) fn parse(args: impl Iterator<Item = OsString>) -> Result<Args, Error> {
    const FLAGS: [&str; 12] = [
        "--db",
        "--session",
        "--cut",
        "--tag-checkpoint",
        "--plan",
        "--model",
        "--variant",
        "--window",
        "--output",
        "--project-root",
        "--store",
        "--out",
    ];
    let mut values: BTreeMap<&'static str, String> = BTreeMap::new();
    let mut args = args.peekable();
    while let Some(flag) = args.next() {
        let Some(name) = FLAGS
            .iter()
            .copied()
            .find(|name| flag.to_str() == Some(*name))
        else {
            return Err(format!("unknown argument {flag:?}").into());
        };
        let value = args
            .next()
            .ok_or_else(|| format!("{name} needs a value"))?
            .into_string()
            .map_err(|_| format!("{name} is not UTF-8"))?;
        if values.insert(name, value).is_some() {
            return Err(format!("{name} given twice").into());
        }
    }
    // The optional flags first, so `take` holds the only borrow of `values` after them.
    let variant = values.remove("--variant");
    let output = values.remove("--output");
    let mut take = |name: &str| -> Result<String, Error> {
        values
            .remove(name)
            .ok_or_else(|| format!("{name} is required").into())
    };
    let number = |name: &str, value: String| -> Result<u64, Error> {
        value
            .parse()
            .map_err(|_| format!("{name} is not a whole number").into())
    };
    let model = take("--model")?;
    let (provider, id) = model
        .split_once('/')
        .filter(|(provider, id)| !provider.is_empty() && !id.is_empty())
        .ok_or("--model is <provider>/<model>")?;
    let args = Args {
        db: take("--db")?.into(),
        session: take("--session")?,
        cut: take("--cut")?,
        tag_checkpoint: number("--tag-checkpoint", take("--tag-checkpoint")?)?,
        plan: take("--plan")?.into(),
        model: OpenModel {
            provider: provider.into(),
            id: id.into(),
        },
        variant,
        window: number("--window", take("--window")?)?,
        output: output.map(|value| number("--output", value)).transpose()?,
        project_root: take("--project-root")?.into(),
        store: take("--store")?.into(),
        out: take("--out")?.into(),
    };
    Ok(args)
}

/// The exported files: one `session.read` page per line, and the Setup record.
impl Args {
    pub(super) fn out(&self) -> &Path {
        &self.out
    }
}

pub(crate) struct Exported {
    pub pages: Vec<String>,
    pub setup: Value,
}

pub(crate) fn run(args: Args) -> Result<Exported, Error> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(export(&args))
}

async fn export(args: &Args) -> Result<Exported, Error> {
    // The window OpenCode will give the head's plugin: every message from the adoption
    // cut on, which is the marker the move keyed. The plugin reports the counted ones.
    let reader = crate::opencode_rows::readonly_database(&args.db)?;
    let messages = reader.read(|conn| super::session_messages(conn, &args.session))?;
    let at = super::cut_position(&messages, &args.cut)?;
    super::require_finished(&messages, at)?;
    let marker = &messages[at];
    let key = marker["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|part| part["type"] == "compaction")
        .map(|part| part["cortexkit"].clone())
        .ok_or("the cut message carries no compaction part: run the move's apply first")?;
    let checkpoint: cortexkit_role_llm_runner::tags::MarkerCheckpoint =
        serde_json::from_value(key.clone()).map_err(|_| "the cut's marker key is malformed")?;
    if checkpoint.session != args.session {
        return Err("the cut's marker key names another session".into());
    }
    if checkpoint.tag_checkpoint != args.tag_checkpoint {
        return Err("the cut's marker key has another tag checkpoint".into());
    }
    let (Some(message_count), Some(head_cut)) =
        (checkpoint.message_count, checkpoint.head_cut.clone())
    else {
        return Err("the cut's marker key lacks message_count or head_cut".into());
    };
    if !crate::compaction::opencode::counted(marker) {
        return Err("the cut message is not a counted message".into());
    }
    let window: Vec<Value> = messages[at..]
        .iter()
        .filter(|message| crate::compaction::opencode::counted(message))
        .cloned()
        .collect();
    drop(reader);

    // The live head's first lineage id follows from the store's lineage floor, which
    // only a store restore raises, and from the session having no earlier record there:
    // this export reproduces the floor every store starts with, for a session the live
    // store has never held.
    let session_ref =
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: crate::MODULE_ID,
            harness: "opencode",
            session: &args.session,
        });
    let live = live_store(&args.store, &session_ref)?;
    if live.floor != 0 {
        return Err(
            "the harness store's lineage floor is above 0, which this export does not reproduce"
                .into(),
        );
    }
    if live.holds_session {
        return Err("the harness store already holds this session".into());
    }
    let plan: Map<String, Value> = serde_json::from_slice(&std::fs::read(&args.plan)?)
        .map_err(|_| "--plan is not a JSON object")?;
    let render_tags = plan.get("render_tags") == Some(&json!(true));

    let scratch = Scratch::new()?;
    let (store, ledger, _) = crate::wire::open_ledger(&scratch.ack())?;
    let high_water = ledger
        .lock()
        .map_err(|_| "ledger mutex poisoned")?
        .high_water()
        .ok_or("high-water check missing")?;
    let catalogs = CompositionCatalogs::new(&plan)?;
    let host = Arc::new(OfflineHost {
        database: args.db.clone(),
        session: args.session.clone(),
        model: args.model.clone(),
        limits: (args.window, args.output),
        messages: window.clone(),
        tools: catalogs.names(),
    });
    let runner = crate::runner::Runner::new(
        store.clone(),
        high_water.clone(),
        ledger.clone(),
        host,
        Some(Arc::new(catalogs)),
    )?;
    let provider = Arc::new(ScriptedProvider::new(
        json!({
            "tag_checkpoint": checkpoint.tag_checkpoint,
            "cut": args.cut,
            "message_count": message_count,
            "head_cut": head_cut,
        }),
        message_count,
    ));
    let compaction = crate::compaction::service::Compaction::open(
        store.clone(),
        high_water.clone(),
        provider.clone(),
        Arc::new(QuietBus),
        Arc::new(|| crate::now().0),
    )?;
    crate::wire::restore_runner_sessions(&runner, &store, &high_water, compaction)?;

    // Start the head as core does, then open it as its plugin does.
    let binding = binding(&args.project_root, &args.session);
    let mut model = json!({"provider": args.model.provider, "model": args.model.id});
    if let Some(variant) = &args.variant {
        model["variant"] = json!(variant);
    }
    let start = json!({"method": "harness.host_start", "params": {"send_id": "export-moved-session", "plan": plan, "model": model}});
    runner
        .dispatch(&binding, start.to_string().as_bytes())
        .await
        .map_err(|refusal| format!("host start refused: {refusal:?}"))?;
    let session_ref = binding
        .session_ref()
        .map_err(|refusal| format!("{refusal:?}"))?;
    runner
        .window_marker(&session_ref, Some(key))
        .await
        .map_err(|reason| format!("window marker refused: {reason}"))?;
    runner
        .open(&session_ref)
        .await
        .map_err(|reason| format!("open refused: {reason}"))?;
    let record = runner
        .session(&session_ref)
        .map_err(|refusal| format!("{refusal:?}"))?
        .ok_or("the head's session record is missing")?;
    if let Some(failure) = &record.setup_failure {
        return Err(format!("Setup failed: {} {}", failure.code, failure.reason).into());
    }
    let request = provider
        .setup_request()
        .ok_or("the head's open sent no Setup")?;

    // The plugin's first batch reports the window it captured.
    let batch = Batch {
        lineage: record.lineage.clone(),
        base: None,
        messages: window
            .iter()
            .map(|message| Message {
                mid: message["info"]["id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                live: false,
                point_read: false,
                tag_rendered: Some(render_tags),
                digest: crate::runner::store::transcript::digest(message),
                model_digest: None,
                edit: None,
                tags: Vec::new(),
                message: message.clone(),
            })
            .collect(),
        steps: Vec::new(),
        refusal: None,
        resync: None,
    };
    runner
        .batch(&session_ref, batch)
        .await
        .map_err(|reason| format!("batch refused: {reason}"))?;

    // Page the adoption lineage exactly as the provider's live first pass does.
    let mut pages = Vec::new();
    let mut from = message_count;
    loop {
        let read = json!({"method": "session.read", "params": {
            "from_ordinal": from,
            "max_bytes": READ_MAX_BYTES,
            "media": "descriptors",
            "lineage_id": record.lineage,
        }});
        let page = runner
            .dispatch(&binding, read.to_string().as_bytes())
            .await
            .map_err(|refusal| format!("session.read refused: {refusal:?}"))?;
        let next = serde_json::from_str::<Value>(&page)?["next_from_ordinal"].as_u64();
        pages.push(page);
        match next {
            Some(next) if next > from => from = next,
            Some(_) => return Err("session.read did not advance".into()),
            None => break,
        }
    }
    let project_root = std::fs::canonicalize(&args.project_root)?;
    Ok(Exported {
        pages,
        setup: json!({
            "project_root": project_root.to_string_lossy(),
            "runner_module": crate::MODULE_ID,
            "runner_describe": crate::runner::served_describe(),
            "request": request,
        }),
    })
}

struct LiveStore {
    /// The store's lineage floor (`high_water_floor`, family `lineages`); 0 when the
    /// store never recorded one.
    floor: u64,
    /// Whether the store already holds a runner record for the session.
    holds_session: bool,
}

/// What the live harness store says about the head's first lineage, from a read-only
/// open.
fn live_store(store: &Path, session_ref: &str) -> Result<LiveStore, Error> {
    use rusqlite::OptionalExtension;
    let conn = rusqlite::Connection::open_with_flags(
        store,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let table = |name: &str| -> rusqlite::Result<bool> {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [name],
            |row| row.get(0),
        )
    };
    let floor = if table("high_water_floor")? {
        conn.query_row(
            "SELECT floor FROM high_water_floor WHERE family=?1",
            [thalamus_high_water::LINEAGES.name],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .unwrap_or(0)
        .max(0) as u64
    } else {
        0
    };
    let holds_session = table("harness_runner_session")?
        && conn
            .query_row(
                "SELECT 1 FROM harness_runner_session WHERE session_ref=?1",
                [session_ref],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
    Ok(LiveStore {
        floor,
        holds_session,
    })
}

/// The route binding core's `harness.host_start` arrives on: the head's session, the
/// project as its working folder, attested to the session's owner.
fn binding(project_root: &Path, session: &str) -> crate::runner::Binding {
    use subc_protocol::scope::{ScopeKind, ScopeStamp};
    let owner = subc_protocol::Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    let root = project_root.to_string_lossy().into_owned();
    let mut stamp = ScopeStamp::new(owner.clone(), "export-moved-session", 1, ScopeKind::Head);
    stamp.workdir = Some(root.clone());
    crate::runner::Binding {
        identity: subc_protocol::BindIdentity::new(&root, "opencode", session),
        principal: Some(owner),
        stamp: Some(stamp),
        role_versions: None,
    }
}

/// A scratch store directory, removed when dropped.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Result<Self, Error> {
        let path =
            std::env::temp_dir().join(format!("ck-thalamus-export-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path)?;
        Ok(Self(path))
    }
    fn ack(&self) -> subc_protocol::ModuleHelloAckBody {
        use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
        subc_protocol::ModuleHelloAckBody {
            negotiated_ver: 2,
            subc_ops: vec![],
            subc_capabilities: vec![],
            machine_id: None,
            storage: Some(
                serde_json::to_value(StorageDescriptor {
                    module_id: crate::MODULE_ID.into(),
                    storage_namespace: crate::MODULE_ID.into(),
                    isolation: Isolation::Module,
                    backend: StorageBackend::Sqlite {
                        path: self.0.join("store.db").display().to_string(),
                    },
                })
                .expect("a storage descriptor is JSON"),
            ),
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The copied OpenCode database standing in for the head's host: it launches nothing,
/// answers the model's limits as OpenCode resolves them, and serves the window.
struct OfflineHost {
    /// The copied database: where the runner reads message bodies back from, as the
    /// live runner reads them from the head's own database.
    database: PathBuf,
    session: String,
    model: OpenModel,
    limits: (u64, Option<u64>),
    messages: Vec<Value>,
    /// The tool names each provider offers, as the host would register them.
    tools: BTreeMap<String, Vec<String>>,
}

impl OfflineHost {
    fn raw(message: &Value) -> Box<RawValue> {
        RawValue::from_string(message.to_string()).expect("a message is JSON")
    }
}

#[async_trait]
impl Host for OfflineHost {
    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        // The host registers each selected provider's tools, as admission fetched them.
        let registrations = launch
            .selections
            .iter()
            .map(|selection| crate::native_tools::Registration {
                module_id: selection.module_id.clone(),
                preset: selection.preset.clone(),
                names: self
                    .tools
                    .get(&selection.module_id)
                    .cloned()
                    .unwrap_or_default(),
                dropped: Vec::new(),
            })
            .collect();
        Ok(Launched {
            session: SessionHandle {
                id: SessionId(format!("export:{key}")),
                host: HostHandle {
                    id: HostId("export".into()),
                    harness: HarnessIdentity::Opencode,
                },
                native_id: thalamus_harness::contract::NativeSessionId(self.session.clone()),
            },
            registrations,
            model: Some(self.model.clone()),
            content: Some(
                crate::runner::store::harness_content::ContentLocator::Opencode {
                    database: self.database.clone(),
                    session: self.session.clone(),
                },
            ),
        })
    }
    async fn deliver(&self, _: &str, _: DeliveryRequest) -> Result<Receipt, DeliverError> {
        Err(DeliverError::TransportUnavailable)
    }
    async fn prepare_ids(&self, _: &str, _: DeliveryRequest) -> Result<Receipt, DeliverError> {
        Err(DeliverError::TransportUnavailable)
    }
    async fn interrupt(&self, _: &str, _: &SessionId) -> Result<(), InterruptError> {
        Err(InterruptError::TransportUnavailable)
    }
    async fn message(
        &self,
        _: &str,
        _: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        Ok(self
            .messages
            .iter()
            .find(|message| message["info"]["id"] == mid)
            .map(Self::raw))
    }
    async fn newest(&self, _: &str, _: &SessionId) -> Result<Vec<Box<RawValue>>, ReadError> {
        Ok(self.messages.iter().map(Self::raw).collect())
    }
    async fn state(&self, _: &str, _: &SessionId) -> Result<(HostState, Option<Usage>), ReadError> {
        Ok((HostState::Idle, None))
    }
    async fn delete(&self, _: &str, _: &SessionId) -> bool {
        false
    }
    async fn stop(&self, _: &str, _: &SessionId) -> Result<(), Error> {
        Ok(())
    }
    async fn model_limits(
        &self,
        _: &str,
        _: &SessionId,
        _: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, Error> {
        Ok(Some(self.limits))
    }
}

/// Tool catalogs answered from the plan's own composition: each provider offers
/// exactly the tools the composition names for it, under the plan's composition
/// digest, and any required system text is empty. Admission then records the plan as
/// the live head's admission does, without the providers' text and tool definitions,
/// which no Setup or read carries.
struct CompositionCatalogs {
    tools: BTreeMap<String, Vec<Value>>,
    composition_digest: String,
}

impl CompositionCatalogs {
    fn new(plan: &Map<String, Value>) -> Result<Self, Error> {
        let composition_digest = plan
            .get("composition_digest")
            .and_then(Value::as_str)
            .ok_or("the plan carries no composition_digest")?
            .to_owned();
        let tools = crate::runner::plan::composed_tools_by_provider(plan)
            .map_err(|refusal| format!("the plan's composition is unreadable: {refusal:?}"))?
            .into_iter()
            .map(|(provider, tools)| {
                let tools = tools
                    .into_iter()
                    .map(|(name, capabilities)| {
                        json!({"name": name, "description": name, "semantics": 1,
                            "schema_digest": "0".repeat(64), "capabilities": capabilities,
                            "input_schema": {"type": "object", "properties": {}}})
                    })
                    .collect();
                (provider, tools)
            })
            .collect();
        Ok(Self {
            tools,
            composition_digest,
        })
    }
}

impl CompositionCatalogs {
    fn names(&self) -> BTreeMap<String, Vec<String>> {
        self.tools
            .iter()
            .map(|(provider, tools)| {
                let names = tools
                    .iter()
                    .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
                    .collect();
                (provider.clone(), names)
            })
            .collect()
    }
}

#[async_trait]
impl Provider for CompositionCatalogs {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(self.tools.keys().cloned().collect())
    }
    async fn open(
        &self,
        module_id: &str,
        _session: Option<&str>,
        _scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        let tools = self.tools.get(module_id).cloned().unwrap_or_default();
        Ok(OpenedRoute {
            route: Arc::new(CatalogRoute {
                tools,
                composition_digest: self.composition_digest.clone(),
            }),
            pushes: tokio::sync::mpsc::channel(1).1,
        })
    }
}

struct CatalogRoute {
    tools: Vec<Value>,
    composition_digest: String,
}

#[async_trait]
impl Route for CatalogRoute {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        let names: Vec<&Value> = self.tools.iter().map(|tool| &tool["name"]).collect();
        let mut catalog = json!({"generation": "export", "catalog_digest": "export",
            "composition_digest": self.composition_digest, "tools": self.tools});
        if body["arguments"]
            .get("system_text")
            .is_some_and(|text| !text.is_null())
        {
            catalog["system_text"] = json!({"text": "", "tool_names": names,
                "item_digest": "export", "preflight_digest": "export",
                "composition_digest": self.composition_digest});
        }
        Ok(catalog)
    }
    async fn close(&self) {}
}

/// The compaction provider, scripted to answer Setup ready with the move's checkpoint
/// and to keep the request the runner sent.
struct ScriptedProvider {
    checkpoint: Value,
    /// Where the lineage starts: the scripted initial view inserts nothing there.
    first_ordinal: u64,
    setup: Arc<Mutex<Option<Value>>>,
}

impl ScriptedProvider {
    fn new(checkpoint: Value, first_ordinal: u64) -> Self {
        Self {
            checkpoint,
            first_ordinal,
            setup: Arc::default(),
        }
    }
    /// The Setup request without the members that change on every send (`request_id`,
    /// `now`).
    fn setup_request(&self) -> Option<Value> {
        let mut request = self.setup.lock().ok()?.clone()?;
        if let Some(fields) = request.as_object_mut() {
            fields.remove("request_id");
            fields.remove("now");
        }
        Some(request)
    }
}

impl crate::compaction::service::Routes for ScriptedProvider {
    fn client(
        &self,
        _provider: &str,
        _project: crate::compaction::service::Project<'_>,
    ) -> crate::compaction::client::Client {
        crate::compaction::client::Client::new(Arc::new(ScriptedTransport(ScriptedProvider {
            checkpoint: self.checkpoint.clone(),
            first_ordinal: self.first_ordinal,
            setup: self.setup.clone(),
        })))
    }
}

struct ScriptedTransport(ScriptedProvider);

#[async_trait]
impl crate::compaction::client::Transport for ScriptedTransport {
    async fn request(
        &self,
        body: Vec<u8>,
        _: Duration,
    ) -> Result<Vec<u8>, crate::compaction::client::Error> {
        let body: Value = serde_json::from_slice(&body).unwrap_or_default();
        let params = &body["params"];
        let answer = match body["method"].as_str().unwrap_or_default() {
            "role.describe" => json!({"majors":[{"version":"compaction-provider/v1",
                "ops":crate::compaction::contract::REQUIRED_OPS}],
                "implementation_version":"export","capabilities":[]}),
            "compaction.setup" => {
                if let Ok(mut setup) = self.0.setup.lock() {
                    *setup = Some(params.clone());
                }
                let at = self.0.first_ordinal;
                json!({"answer":"ready","request_id":params["request_id"],
                    "initial":{"compaction_id":"export","version":1,"range":{"from":at,"to":at},"replacement":[]},
                    "checkpoint": self.0.checkpoint})
            }
            _ => json!({}),
        };
        Ok(answer.to_string().into_bytes())
    }
}

/// Notices go nowhere: nothing reads them offline.
struct QuietBus;

#[async_trait]
impl crate::compaction::publisher::Bus for QuietBus {
    async fn publish_advance(
        &self,
        _: &crate::compaction::contract::notice::AdvanceNotice,
    ) -> Result<(), &'static str> {
        Ok(())
    }
}
