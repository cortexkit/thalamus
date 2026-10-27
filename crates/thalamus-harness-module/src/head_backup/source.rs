//! Reads the agent and project registries to associate `head`-role sessions with
//! their project roots, without performing periodic backup polling.
use super::*;
use serde_json::json;
use std::{collections::HashMap, path::Path, time::Duration};
use subc_client_rs::{CallOptions, ConsumerIdentity, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

pub trait Queries: Send + Sync {
    fn list(&self, params: Value) -> Result<Value>;
    fn enumerate(&self) -> Result<Value>;
}
pub trait RootResolver: Send + Sync {
    fn refresh(&self) -> Result<()>;
    fn root(&self, project: &str, harness: &str, session: &str) -> Result<String>;
}
#[derive(Deserialize)]
struct Registry {
    generation: u64,
    incarnation: String,
    projects: Vec<Project>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Project {
    project_id: String,
    root_records: Vec<RootRecord>,
}
#[derive(Deserialize)]
struct RootRecord {
    root: String,
    identity: String,
}
#[derive(Default)]
struct Cache {
    token: Option<(u64, String)>,
    roots: HashMap<String, Vec<String>>,
}
pub trait SessionEvidence: Send + Sync {
    fn matches(&self, root: &Path, harness: &str, session: &str) -> Result<bool>;
}
pub struct NativeEvidence {
    pub store: Option<Arc<cortexkit_store::SqliteStore>>,
    pub opencode: Option<crate::opencode_rows::Config>,
    pub pi_sessions: Option<PathBuf>,
}
impl SessionEvidence for NativeEvidence {
    fn matches(&self, root: &Path, harness: &str, session: &str) -> Result<bool> {
        if harness == "opencode" {
            let config = self
                .opencode
                .as_ref()
                .ok_or("head_backup_opencode_unconfigured")?;
            let Some(directory) = crate::opencode_rows::session_directory(config, session)? else {
                return Ok(false);
            };
            let Ok(directory) = Path::new(&directory).canonicalize() else {
                return Ok(false);
            };
            return Ok(directory.starts_with(root.canonicalize()?));
        }
        if harness == "pi" {
            let head = Head {
                name: String::new(),
                harness: harness.into(),
                native_id: session.into(),
                project_root: root.to_str().ok_or("head_project_non_utf8")?.into(),
            };
            if let Some(store) = &self.store {
                let value: Option<String> = store.with_read(|c| {
                    c.query_row(
                        "SELECT state FROM hb_state WHERE ref=?1",
                        [head.reference()],
                        |r| r.get(0),
                    )
                    .optional()
                })?;
                if let Some(value) = value {
                    let mut state: super::State = serde_json::from_str(&value)?;
                    let checked = super::pi::check_known(
                        self.pi_sessions
                            .as_deref()
                            .ok_or("head_backup_pi_unconfigured")?,
                        &head,
                        &state,
                        None,
                    );
                    match checked {
                        Err(error) => {
                            if super::Backup::stop_code(&error.to_string())
                                == Some("pi_session_rewritten")
                            {
                                super::pauses::record(
                                    store,
                                    &head.reference(),
                                    "pi_session_rewritten",
                                    &error.to_string(),
                                    std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)?
                                        .as_secs(),
                                )?;
                            }
                            return Err(error);
                        }
                        Ok(Some(identity)) if state.native_identity.as_ref() != Some(&identity) => {
                            state.native_identity = Some(identity);
                            store.with_conn(|c| {
                                c.execute(
                                    "UPDATE hb_state SET state=?2 WHERE ref=?1",
                                    rusqlite::params![
                                        head.reference(),
                                        serde_json::to_string(&state).unwrap()
                                    ],
                                )?;
                                Ok(())
                            })?;
                        }
                        _ => {}
                    }
                }
            }
            return match super::pi::find(
                self.pi_sessions
                    .as_deref()
                    .ok_or("head_backup_pi_unconfigured")?,
                &head,
            ) {
                Ok(_) => Ok(true),
                Err(e) if e.to_string() == "head_session_missing" => Ok(false),
                Err(e) => Err(e),
            };
        }
        Ok(false)
    }
}
pub struct RegistryRoots<Q, E> {
    queries: Arc<Q>,
    evidence: E,
    cache: Mutex<Cache>,
}
impl<Q, E> RegistryRoots<Q, E> {
    pub fn new(queries: Arc<Q>, evidence: E) -> Self {
        Self {
            queries,
            evidence,
            cache: Mutex::new(Cache::default()),
        }
    }
}
impl<Q: Queries, E: SessionEvidence> RootResolver for RegistryRoots<Q, E> {
    fn refresh(&self) -> Result<()> {
        let registry: Registry = serde_json::from_value(self.queries.enumerate()?)?;
        let token = (registry.generation, registry.incarnation);
        let mut cache = self.cache.lock().map_err(|_| "head_roots_mutex_poisoned")?;
        if cache.token.as_ref() == Some(&token) {
            return Ok(());
        }
        let mut roots = HashMap::new();
        for project in registry.projects {
            let bound: Vec<_> = project
                .root_records
                .into_iter()
                .filter(|r| r.identity == "bound" && Path::new(&r.root).is_absolute())
                .map(|r| r.root)
                .collect();
            if roots.insert(project.project_id, bound).is_some() {
                return Err("head_project_duplicate_id".into());
            }
        }
        cache.roots = roots;
        cache.token = Some(token);
        Ok(())
    }
    fn root(&self, project: &str, harness: &str, session: &str) -> Result<String> {
        let roots = self
            .cache
            .lock()
            .map_err(|_| "head_roots_mutex_poisoned")?
            .roots
            .get(project)
            .ok_or("head_project_missing")?
            .clone();
        let mut matches = Vec::new();
        for root in &roots {
            if Path::new(root).is_dir()
                && self.evidence.matches(Path::new(root), harness, session)?
            {
                matches.push(root.clone());
            }
        }
        match matches.as_slice() {
            [root] => Ok(root.clone()),
            [] => Err("head_project_no_session_root".into()),
            _ => Err("head_project_multiple_session_roots".into()),
        }
    }
}
#[derive(Deserialize)]
struct Page {
    agents: Vec<Agent>,
    next_cursor: Option<String>,
}
#[derive(Deserialize)]
struct Agent {
    agent_id: String,
    name: String,
    role: String,
    project_id: Option<String>,
    residence: Option<Residence>,
}
#[derive(Deserialize)]
struct Residence {
    machine_id: Option<String>,
    harness: String,
    address_json: Value,
    residence_state: String,
}
pub struct CoreHeads<Q, R> {
    queries: Arc<Q>,
    roots: R,
    local_machine: Option<subc_protocol::MachineId>,
    notices: Mutex<super::notices::Notices>,
}
impl<Q, R> CoreHeads<Q, R> {
    pub fn new(queries: Arc<Q>, roots: R, local_machine: Option<subc_protocol::MachineId>) -> Self {
        Self {
            queries,
            roots,
            local_machine,
            notices: Mutex::new(super::notices::Notices::default()),
        }
    }
    fn skip(&self, agent: &Agent, reason: &str) {
        if let Ok(mut notices) = self.notices.lock() {
            if notices.insert(&agent.agent_id, reason) {
                tracing::warn!(target:"head_backup", head=agent.name, reason, "head source skipped agent");
            }
        }
    }
}
impl<Q: Queries, R: RootResolver> CoreHeads<Q, R> {
    fn load_heads(
        &self,
        moving: bool,
        mut listing: Option<&mut HeadListing>,
    ) -> Result<Vec<MoveHead>> {
        let local = self
            .local_machine
            .as_ref()
            .ok_or("head_backup_machine_unknown")?;
        self.roots.refresh()?;
        let mut params = json!({"role":"head"});
        let mut seen = HashSet::new();
        let mut heads = Vec::new();
        loop {
            let page: Page = serde_json::from_value(self.queries.list(params.clone())?)?;
            for agent in page.agents {
                if let Some(listing) = listing.as_deref_mut() {
                    // Missing residence or root evidence is not retirement authority.
                    // Only an explicitly foreign machine excludes a registry head.
                    if agent.role == "head"
                        && agent
                            .residence
                            .as_ref()
                            .and_then(|r| r.machine_id.as_deref())
                            .is_none_or(|m| m == local.as_str())
                    {
                        listing.local_identities.insert(agent.agent_id.clone());
                    }
                }
                let result = (|| -> Result<MoveHead> {
                    if agent.role != "head" {
                        return Err("head_source_non_head".into());
                    }
                    let residence = agent.residence.as_ref().ok_or("head_residence_missing")?;
                    if residence.machine_id.as_deref() != Some(local.as_str()) {
                        return Err("head_machine_elsewhere".into());
                    }
                    if residence.residence_state != "live"
                        && !(moving
                            && matches!(
                                residence.residence_state.as_str(),
                                "migrating" | "forced_flip_pending"
                            ))
                    {
                        return Err(format!("head_residence_{}", residence.residence_state).into());
                    }
                    if !matches!(residence.harness.as_str(), "opencode" | "pi") {
                        return Err("head_harness_unknown".into());
                    }
                    let native_id = residence
                        .address_json
                        .get("session")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .ok_or("head_native_session_missing")?;
                    let project_root = self.roots.root(
                        agent.project_id.as_deref().ok_or("head_project_missing")?,
                        &residence.harness,
                        native_id,
                    )?;
                    Ok(MoveHead {
                        head: Head {
                            name: agent.name.clone(),
                            harness: residence.harness.clone(),
                            native_id: native_id.into(),
                            project_root,
                        },
                        flip_in_progress: residence.residence_state != "live",
                    })
                })();
                match result {
                    Ok(head) => {
                        if let Some(listing) = listing.as_deref_mut() {
                            listing
                                .identities
                                .insert(head.head.reference(), agent.agent_id.clone());
                        }
                        heads.push(head);
                    }
                    Err(e) => {
                        let reason = e.to_string();
                        if let Some(listing) = listing.as_deref_mut() {
                            if listing.local_identities.contains(&agent.agent_id) {
                                listing.skipped.push(SkippedHead {
                                    identity: agent.agent_id.clone(),
                                    name: agent.name.clone(),
                                    reason: reason.clone(),
                                });
                            }
                        }
                        self.skip(&agent, &reason);
                    }
                }
            }
            match page.next_cursor {
                None => break,
                Some(cursor) if !cursor.is_empty() && seen.insert(cursor.clone()) => {
                    params["cursor"] = cursor.into()
                }
                _ => return Err("head_source_invalid_cursor".into()),
            }
        }
        Ok(heads)
    }
}

impl<Q: Queries, R: RootResolver> HeadSource for CoreHeads<Q, R> {
    fn heads(&self) -> Result<Vec<Head>> {
        Ok(self
            .load_heads(false, None)?
            .into_iter()
            .map(|a| a.head)
            .collect())
    }
    fn move_heads(&self) -> Result<Vec<MoveHead>> {
        self.load_heads(true, None)
    }
    fn listing(&self) -> Result<HeadListing> {
        let mut listing = HeadListing {
            heads: Vec::new(),
            identities: HashMap::new(),
            local_identities: HashSet::new(),
            skipped: Vec::new(),
        };
        listing.heads = self
            .load_heads(false, Some(&mut listing))?
            .into_iter()
            .map(|h| h.head)
            .collect();
        Ok(listing)
    }
}

pub struct LiveQueries {
    connection_file: PathBuf,
    root: PathBuf,
    options: CallOptions,
    runtime: tokio::runtime::Handle,
    consumer: tokio::sync::Mutex<Option<Arc<SubcConsumer>>>,
}
impl LiveQueries {
    pub fn new(
        connection_file: PathBuf,
        root: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
    ) -> Self {
        Self {
            connection_file,
            root,
            options: CallOptions {
                consumer_identity: nonce.map(|n| ConsumerIdentity {
                    module_id: crate::MODULE_ID.into(),
                    launch_nonce: n.value().into(),
                }),
                timeout: Duration::from_secs(10),
                ..CallOptions::default()
            },
            runtime: tokio::runtime::Handle::current(),
            consumer: tokio::sync::Mutex::new(None),
        }
    }
    fn query(&self, module: &str, method: &str, params: Value) -> Result<Value> {
        self.runtime.block_on(async {
            if self.options.consumer_identity.is_none() {
                return Err("head_source_caller_unattested".into());
            }
            let mut slot = self.consumer.lock().await;
            if slot.is_none() {
                *slot = Some(Arc::new(
                    SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                        .await?,
                ));
            }
            let consumer = slot.as_ref().ok_or("head_source_unavailable")?.clone();
            drop(slot);
            // Carry module attestation without a project/session carrier scope:
            // core grants agent.list only on the unscoped management route.
            let reply = consumer
                .call(
                    RouteTarget::ManagementSurface {
                        module_id: module.into(),
                    },
                    BindIdentity::new(self.root.clone(), crate::MODULE_ID, "head-backup"),
                    serde_json::to_vec(&json!({"method":method,"params":params}))?,
                    self.options.clone(),
                )
                .await?;
            let value: Value = serde_json::from_slice(&reply)?;
            value
                .get("result")
                .cloned()
                .ok_or_else(|| "head_source_reply_missing_result".into())
        })
    }
}
impl Queries for LiveQueries {
    fn list(&self, params: Value) -> Result<Value> {
        self.query("prefrontal-core", "agent.list", params)
    }
    fn enumerate(&self) -> Result<Value> {
        self.query("entorhinal", "enumerate", json!({}))
    }
}
