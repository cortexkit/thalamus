use super::{
    admission::{self, Open},
    commands::{self, Waiting},
    plan,
    profiles::{self, App, Profile},
    scopes::{self, Owner, Scope},
    views, window,
};

mod housekeeping;
use crate::{
    native_tools::SubcProvider,
    runner::{store::harness_content::ContentLocator, Refusal, Runner},
    settings::personal::Choices,
};
use cortexkit_store::SqliteStore;
use rusqlite::{params, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Weak,
    },
    time::Duration,
};
use tokio::sync::Mutex;

#[path = "tasks.rs"]
pub(crate) mod tasks;

const IDLE_MS: u64 = 30 * 60 * 1000;

#[path = "chat_list.rs"]
mod chat_list;

#[async_trait::async_trait]
pub(crate) trait Notice: Send + Sync {
    async fn chat_changed(&self, native: &str) {
        let _ = self
            .request(
                "personal_app/chat_changed",
                json!({"session_id":native}),
                Duration::from_secs(1),
                None,
            )
            .await;
    }

    async fn request(
        &self,
        method: &str,
        params: Value,
        limit: Duration,
        before_send: Option<BeforeSend>,
    ) -> Result<Value, AppRequestError>;

    fn closed(&self) {}
}

type AfterSend = Box<dyn FnOnce() + Send>;
pub(crate) type BeforeSend = Box<dyn FnOnce() -> Result<AfterSend, AppRequestError> + Send>;

#[derive(Debug)]
pub(crate) enum AppRequestError {
    Closed,
    TimedOut,
    Remote(Value),
    Invalid,
    Canceled,
}

pub(crate) struct AppRoute {
    harness: String,
    pub(super) process: String,
    state: Arc<Mutex<RouteState>>,
    live: AtomicBool,
    pub(super) notice: Arc<dyn Notice>,
    answers: Mutex<VecDeque<(u64, Arc<Answer>)>>,
}

type Answer = tokio::sync::OnceCell<Result<Value, Refusal>>;

impl AppRoute {
    pub(crate) fn new(harness: String, process: String, notice: Arc<dyn Notice>) -> Self {
        Self {
            harness,
            process,
            state: Arc::default(),
            live: AtomicBool::new(true),
            notice,
            answers: Mutex::default(),
        }
    }

    pub(crate) fn closed(&self) {
        self.live.store(false, Ordering::Release);
        self.notice.closed();
    }

    pub(super) fn live(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }

    pub(super) fn notice_while_open(&self, native: &str) -> Option<AfterSend> {
        // Hold the opening through the handover write and queue insertion, so an
        // explicit Pi close either prevents the handover or records that it ended.
        let opened = self.state.clone().try_lock_owned().ok()?;
        (self.live() && opened.opened.contains_key(native))
            .then(|| Box::new(move || drop(opened)) as AfterSend)
    }

    pub(crate) async fn answer_once(
        &self,
        corr: u64,
        work: impl std::future::Future<Output = Result<Value, Refusal>>,
    ) -> Result<Value, Refusal> {
        const KEPT: usize = 32;
        let answer = {
            let mut answers = self.answers.lock().await;
            if let Some((_, answer)) = answers.iter().find(|(request, _)| *request == corr) {
                answer.clone()
            } else {
                if answers.len() == KEPT {
                    let old = answers
                        .iter()
                        .position(|(_, answer)| answer.initialized())
                        .ok_or_else(scopes::unavailable)?;
                    answers.remove(old);
                }
                let answer = Arc::new(Answer::new());
                answers.push_back((corr, answer.clone()));
                answer
            }
        };
        answer.get_or_init(|| work).await.clone()
    }

    pub(crate) async fn attached(&self) -> bool {
        self.state.lock().await.attached.is_some()
    }
}

#[derive(Default)]
struct RouteState {
    attached: Option<Attached>,
    opened: BTreeMap<String, Opened>,
}

struct Opened {
    request: Open,
    scope_epoch: u64,
    answer: Value,
}

struct Attached {
    folder: PathBuf,
    profile: Profile,
    answer: Value,
    check: Option<Arc<super::installed::Check>>,
}

pub(crate) struct Apps {
    pub(crate) runner: Arc<Runner>,
    db: Arc<SqliteStore>,
    root: PathBuf,
    connection_file: PathBuf,
    pub(super) catalogs: Arc<SubcProvider>,
    pub(super) tools: super::tools::Tools,
    pub(super) person: Arc<super::host::Person>,
    pub(super) choices: Choices,
    state: Mutex<Chats>,
    checks: super::installed::Checks,
    housekeeping_connected: tokio::sync::Notify,
    housekeeping_opencode: tokio::sync::Notify,
    housekeeping_pi: tokio::sync::Notify,
    tasks: tasks::Tasks,
    notices: tokio::sync::Notify,
    /// A chat was closed, so its scope may end.
    closed: tokio::sync::Notify,
}

#[derive(Default)]
struct Chats {
    owner: Owner,
    routes: BTreeMap<String, Vec<Weak<AppRoute>>>,
}

#[derive(Deserialize)]
struct Attach {
    format: u64,
    app: Version,
    plugin: String,
    folder: PathBuf,
    store: AttachStore,
    check: Option<String>,
}

#[derive(Deserialize)]
struct Version {
    harness: App,
    version: String,
}

#[derive(Deserialize)]
struct AttachStore {
    database: Option<PathBuf>,
    data: Option<PathBuf>,
    sessions: Option<PathBuf>,
    config: PathBuf,
}

#[derive(Deserialize)]
struct Ensure {
    harness: App,
    config_dir: PathBuf,
    store: Option<PathBuf>,
}

impl Apps {
    pub(super) fn new(
        runner: Arc<Runner>,
        db: Arc<SqliteStore>,
        root: PathBuf,
        connection_file: PathBuf,
        catalogs: Arc<SubcProvider>,
        person: Arc<super::host::Person>,
        choices: Choices,
    ) -> Self {
        Self {
            runner,
            db,
            root,
            connection_file,
            catalogs,
            tools: super::tools::Tools::default(),
            person,
            choices,
            state: Mutex::default(),
            checks: super::installed::Checks::default(),
            housekeeping_connected: tokio::sync::Notify::new(),
            housekeeping_opencode: tokio::sync::Notify::new(),
            housekeeping_pi: tokio::sync::Notify::new(),
            tasks: tasks::Tasks::default(),
            notices: tokio::sync::Notify::new(),
            closed: tokio::sync::Notify::new(),
        }
    }

    pub(super) fn db(&self) -> &Arc<SqliteStore> {
        &self.db
    }

    pub(super) fn notices_changed(&self) {
        self.notices.notify_one();
    }

    pub(super) async fn notices_wake(&self) {
        self.notices.notified().await;
    }

    pub(super) async fn notice_window(&self, session: &str) -> Option<Arc<AppRoute>> {
        self.state
            .lock()
            .await
            .routes
            .get(session)?
            .iter()
            .rev()
            .filter_map(Weak::upgrade)
            .find(|route| route.live())
    }

    pub(crate) async fn connected(&self, connection: Arc<scopes::Connection>) {
        let mut state = self.state.lock().await;
        let _ = state.owner.connected(connection, &self.db).await;
        self.housekeeping_connected.notify_one();
    }

    pub(crate) fn serves_scope(&self, scope: &subc_protocol::scope::ScopeStamp) -> bool {
        self.scope(&scope.scope_ref)
            .is_ok_and(|record| record.is_some_and(|record| record.epoch == scope.scope_epoch))
    }

    pub(crate) fn ensure_profile(&self, params: Value) -> Result<Value, Refusal> {
        let input: Ensure = serde_json::from_value(params).map_err(|_| admission::unsupported())?;
        let path = input
            .store
            .or_else(|| input.harness.default_store(&input.config_dir))
            .ok_or_else(admission::unsupported)?;
        let profile = Profile::ensure(
            &self.db,
            &self.root,
            input.harness,
            &input.config_dir,
            &path,
            true,
        )
        .map_err(|_| admission::unsupported())?;
        super::installed::place(&self.root, input.harness).map_err(|error| {
            tracing::warn!(app = input.harness.harness(), %error, "could not place the personal plugin");
            Refusal::new("personal_plugin_unavailable", &format!("CortexKit could not install its {} plugin.", input.harness.name()), None)
        })?;
        Ok(
            json!({"profile_id":profile.profile_id,"name":profile.app.name(),"created":profile.created}),
        )
    }

    pub(crate) async fn check_app(&self, params: Value) -> Result<Value, Refusal> {
        self.checks.run(&self.db, &self.root, params).await
    }

    pub(crate) async fn attach(
        &self,
        route: &Arc<AppRoute>,
        connection: Option<&Arc<scopes::Connection>>,
        params: Value,
    ) -> Result<Value, Refusal> {
        if !connection.is_some_and(|connection| connection.supported) {
            return Err(Refusal::new(
                "personal_app_unsupported",
                "Update CortexKit to use this app's chats.",
                None,
            ));
        }
        let mut state = route.state.lock().await;
        if let Some(attached) = &state.attached {
            return Ok(attached.answer.clone());
        }
        let input: Attach = serde_json::from_value(params).map_err(|_| admission::unsupported())?;
        let app = input.app.harness;
        if input.format != 1 {
            return Err(Refusal::new(
                "personal_app_unsupported",
                &format!("Restart {}.", app.name()),
                None,
            ));
        }
        if app.harness() != route.harness || input.app.version.is_empty() || input.plugin.is_empty()
        {
            return Err(admission::unsupported());
        }
        if let Some(word) = input.check {
            let folder = admission::folder(&input.folder)?;
            let check = Arc::new(self.checks.attach(&word, app, &folder, input.app.version)?);
            let profile = check.profile();
            let answer = json!({"profile_id": profile.profile_id, "guidance_skip_marks": false});
            state.attached = Some(Attached {
                folder,
                profile,
                answer: answer.clone(),
                check: Some(check),
            });
            return Ok(answer);
        }
        let path = match (app, input.store.database, input.store.sessions) {
            (App::Opencode2, Some(database), None) => database,
            (App::Pi, None, Some(sessions)) => sessions,
            _ => return Err(admission::unsupported()),
        };
        let folder = admission::folder(&input.folder)?;
        let unusable = |error: &dyn std::fmt::Display| {
            tracing::warn!(target: "personal", app = app.harness(), %error, "a person's app keeps its chats where CortexKit can't follow them");
            admission::unsupported()
        };
        let store =
            profiles::app_store(&self.root, app, &path, false).map_err(|error| unusable(&error))?;
        if app == App::Opencode2 {
            admission::database_layout(&store)?;
        }
        let data = if app == App::Opencode2 {
            input
                .store
                .data
                .as_deref()
                .map(|path| {
                    let path = profiles::canonical(path).map_err(|_| admission::unsupported())?;
                    let root = self
                        .root
                        .canonicalize()
                        .map_err(|_| admission::unsupported())?;
                    if path.starts_with(root) {
                        return Err(admission::unsupported());
                    }
                    Ok(path)
                })
                .transpose()?
        } else {
            None
        };
        let mut profile =
            Profile::ensure(&self.db, &self.root, app, &input.store.config, &path, false)
                .map_err(|error| unusable(&error))?;
        profile.data_path = data;
        if let Err(error) = super::installed::keep_attached(&self.root, app, &input.plugin) {
            tracing::warn!(app = app.harness(), %error, "could not keep the attached plugin version");
        }
        let setting = self.choices.guidance(&profile.profile_id, None);
        let answer =
            json!({"profile_id":profile.profile_id,"guidance_skip_marks":setting.skip_marks});
        tracing::info!(target: "personal", app = app.harness(), version = %input.app.version, plugin = %input.plugin, profile = %profile.profile_id, "a person's app connected");
        let attached = Attached {
            folder,
            profile,
            answer: answer.clone(),
            check: None,
        };
        self.tasks.attached(route, &attached, input.app.version);
        state.attached = Some(attached);
        Ok(answer)
    }

    pub(crate) async fn request(
        self: &Arc<Self>,
        route: &Arc<AppRoute>,
        connection: Option<&Arc<scopes::Connection>>,
        managed: &Runner,
        method: &str,
        params: Value,
    ) -> Result<Value, Refusal> {
        let mut route_state = route.state.lock().await;
        if !route.live() {
            return Err(scopes::unavailable());
        }
        let Some(attached) = &route_state.attached else {
            return Err(Refusal::new(
                "personal_not_attached",
                "Connect your app to CortexKit first.",
                None,
            ));
        };
        let check = attached.check.clone();
        if check.is_some()
            && (method != "personal.exchange"
                || params["path"] != "/own/tools"
                || params["body"]["session_id"].is_string())
        {
            return Err(Refusal::new(
                "invalid_request",
                "The app check only fetches the tools.",
                None,
            ));
        }
        if let window::STATUS | window::PREVIEW | window::RUN = method {
            let profile = attached.profile.clone();
            // Magic Context may take a while, and the app's own requests go on meanwhile.
            drop(route_state);
            let scope = self.scope(&session(&profile, native_id(&params)?))?;
            let harness = profile.app.harness();
            return window::answer(&self.connection_file, harness, scope, method, &params).await;
        }
        match method {
            "personal.open" => {
                let input: Open =
                    serde_json::from_value(params).map_err(|_| admission::missing())?;
                let answer = self
                    .open(route, &mut route_state, connection, managed, input)
                    .await;
                drop(route_state);
                if answer.is_ok() {
                    self.notices_changed();
                }
                answer
            }
            "personal.closed" => {
                let id = native_id(&params)?;
                if !route_state.opened.contains_key(id) {
                    return Err(admission::missing());
                }
                if route.harness == "pi" {
                    let attached = route_state.attached.as_ref().expect("admitted app");
                    super::notices::db::window_closed(
                        &self.db,
                        &session(&attached.profile, id),
                        &route.process,
                    )?;
                }
                self.close_one(route, &mut route_state, id).await?;
                self.notices_changed();
                Ok(json!({}))
            }
            "personal.changed" => {
                let id = native_id(&params)?;
                let harness = route.harness.as_str();
                let (wrote, ended) = (&params["person_wrote"], &params["turn_ended"]);
                if *wrote == true || *ended == true {
                    let opened = route_state.opened.contains_key(id);
                    let attached = route_state.attached.as_ref().filter(|_| opened);
                    let attached = attached.ok_or_else(admission::missing)?;
                    let session = session(&attached.profile, id);
                    if *wrote == true {
                        self.runner.person_wrote(&session);
                    } else {
                        self.runner.person_message_taken(&session);
                        self.look(harness, &session);
                    }
                    drop(route_state);
                    self.notices_changed();
                    return Ok(json!({}));
                }
                let changed = self.change(&mut route_state, id, &params).await?;
                drop(route_state);
                self.notices_changed();
                if let Some(session) = changed {
                    self.look(harness, &session);
                    self.chat_changed(&session, id).await;
                }
                Ok(json!({}))
            }
            "personal.exchange" => {
                let path = params["path"].as_str().ok_or_else(admission::missing)?;
                let body = params["body"].clone();
                if path == "/own/tools" {
                    if !body.as_object().is_some_and(|body| body.is_empty()) {
                        return Err(admission::missing());
                    }
                    let attached = route_state.attached.as_ref().expect("admitted app");
                    let (folder, profile) = (attached.folder.clone(), attached.profile.clone());
                    let connection = connection.cloned();
                    drop(route_state);
                    let answer = match connection {
                        Some(connection) => {
                            let apps = self.clone();
                            // Finish the catalog lookup and close its scope even if the app stops waiting.
                            tokio::spawn(async move {
                                apps.tools.folder(&apps, connection, folder, &profile).await
                            })
                            .await
                            .unwrap_or_else(|_| Err(scopes::unavailable()))
                        }
                        None => Err(scopes::unavailable()),
                    };
                    if let Some(check) = check {
                        check.tools(&answer);
                    }
                    return answer;
                }
                let chat = {
                    let id = native_id(&body)?;
                    let opened = route_state.opened.get(id).ok_or_else(admission::missing)?;
                    let input = opened.request.clone();
                    self.open(route, &mut route_state, connection, managed, input)
                        .await?;
                    let attached = route_state
                        .attached
                        .as_ref()
                        .expect("an open chat has an attached app");
                    let session = session(&attached.profile, id);
                    if let Some(op) = super::tools::operation(path) {
                        let harness = attached.profile.app.harness();
                        let lane = self.tools.lane(harness, &session)?;
                        drop(route_state);
                        return lane.call(&self.catalogs, op, body).await;
                    }
                    super::exchange::Chat {
                        reference: crate::runner::route_session_ref(
                            attached.profile.app.harness(),
                            &session,
                        ),
                        session,
                    }
                };
                drop(route_state);
                if path == "/own/step" {
                    self.runner.person_message_taken(&chat.session);
                }
                self.notices_changed();
                super::exchange::answer(self, chat, path, body).await
            }
            _ => Err(Refusal::new(
                "invalid_request",
                "CortexKit does not know that operation.",
                None,
            )),
        }
    }

    async fn open(
        &self,
        route: &Arc<AppRoute>,
        route_state: &mut RouteState,
        connection: Option<&Arc<scopes::Connection>>,
        managed: &Runner,
        request: Open,
    ) -> Result<Value, Refusal> {
        let native = &request.session_id;
        if !admission::valid_id(native) {
            return Err(admission::missing());
        }
        let attached = route_state.attached.as_ref().expect("admitted app");
        let profile = &attached.profile;
        let harness = profile.app.harness();
        let session = session(profile, native);
        admission::check_managed(managed, profile.app, native)?;
        let mut state = self.state.lock().await;
        let existing = self.scope(&session)?;
        if let (Some(opened), Some(scope)) = (route_state.opened.get(native), &existing) {
            if opened.scope_epoch == scope.epoch {
                tasks::remember_chat(self, &profile.profile_id, scope)?;
                self.touch(&session, crate::now().0)?;
                return Ok(opened.answer.clone());
            }
        }
        profiles::app_store(&self.root, profile.app, &profile.store_path, false)
            .map_err(|_| admission::unsupported())?;
        let connection = connection.cloned().ok_or_else(scopes::unavailable)?;
        state.owner.connected(connection, &self.db).await?;
        let (file, ancestors, temporary) = match profile.app {
            App::Opencode2 => (
                None,
                admission::opencode_parents(profile, &request, managed)?,
                false,
            ),
            App::Pi => {
                let file = admission::pi_file(profile, &request)?;
                let temporary = file.is_none();
                (file, Vec::new(), temporary)
            }
        };
        let needs_catalog =
            existing.is_none() || self.runner.personal_plan_needs_catalog(harness, &session)?;
        let catalog = if needs_catalog {
            tokio::time::timeout(Duration::from_secs(2), self.catalogs.catalog())
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or(Value::Null)
        } else {
            Value::Null
        };
        let installed: Vec<String> = catalog["modules"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|module| {
                module["capabilities"]["provides"]
                    .as_array()
                    .is_some_and(|tokens| {
                        tokens.iter().any(|token| token == super::SCOPE_CAPABILITY)
                    })
            })
            .filter_map(|module| module["module_id"].as_str().map(str::to_owned))
            .collect();
        let mut upsert = Vec::new();
        let mut scope = if let Some(scope) = existing {
            scope
        } else {
            let folder = admission::folder(&attached.folder)?;
            let project_id = admission::project(&self.connection_file, &catalog, &folder).await?;
            let workdir = folder.to_str().ok_or_else(scopes::unavailable)?;
            let mut parent = None;
            for id in ancestors {
                let session = self::session(profile, &id);
                let scope = match self.scope(&session)? {
                    Some(scope) => scope,
                    None => Scope {
                        session,
                        epoch: self.epoch()?,
                        workdir: workdir.into(),
                        project_id: project_id.clone(),
                        parent: parent.clone(),
                        magic_context: false,
                        housekeeping: false,
                    },
                };
                if self.scope(&scope.session)?.is_none() {
                    upsert.push(scope.clone());
                }
                parent = Some(scope.parent());
            }
            Scope {
                session: session.clone(),
                epoch: self.epoch()?,
                workdir: workdir.into(),
                project_id,
                parent,
                magic_context: false,
                housekeeping: false,
            }
        };
        let new_scope = self.scope(&scope.session)?.is_none();
        let carries = scope.magic_context;
        scope.magic_context |= installed.iter().any(|id| id == plan::MAGIC_CONTEXT);
        if new_scope || carries != scope.magic_context {
            upsert.push(scope.clone());
        }
        let now = crate::now().0;
        if !upsert.is_empty() {
            state.owner.apply(&upsert, &[]).await?;
        }
        let setting = self
            .choices
            .guidance(&profile.profile_id, scope.project_id.as_deref());
        let order = plan::order();
        let chat = crate::runner::PersonalChat {
            harness,
            id: native,
            session: &session,
            folder: &scope.workdir,
            content: content(profile, native, file.as_deref()),
            head: scope.parent.is_none(),
            scope: scope.route_scope(),
            plan: plan::items(&installed, &setting, !temporary, scope.parent.is_some()),
            provider_order: &order,
        };
        let answer = match self.runner.admit_personal_chat(chat).await {
            Ok(answer) => answer,
            Err(refusal) => {
                tracing::warn!(target: "personal", app = harness, code = %refusal.code,
                    reason = %refusal.message, "a person's chat could not be admitted");
                if !upsert.is_empty() {
                    state.owner.needs_sync();
                    state.owner.retry_sync(&self.db).await;
                }
                return Err(scopes::unavailable());
            }
        };
        // Only finished admissions belong in the next control connection's full sync.
        // An interrupted open uses a higher epoch when the app tries it again.
        if !upsert.is_empty() {
            if let Err(error) = self.save_scopes(
                harness,
                &upsert,
                &scope,
                &request,
                file.as_ref(),
                temporary,
                now,
            ) {
                state.owner.needs_sync();
                return Err(error);
            }
        }
        tasks::remember_chat(self, &profile.profile_id, &scope)?;
        self.touch(&session, now)?;
        let routes = state.routes.entry(session).or_default();
        let weak = Arc::downgrade(route);
        routes.retain(|route| route.strong_count() > 0);
        if !routes.iter().any(|route| route.ptr_eq(&weak)) {
            routes.push(weak);
        }
        route_state.opened.insert(
            native.clone(),
            Opened {
                scope_epoch: scope.epoch,
                request,
                answer: answer.clone(),
            },
        );
        Ok(answer)
    }

    async fn close_one(
        &self,
        route: &Arc<AppRoute>,
        route_state: &mut RouteState,
        id: &str,
    ) -> Result<(), Refusal> {
        let Some(attached) = &route_state.attached else {
            return Ok(());
        };
        if route_state.opened.remove(id).is_none() {
            return Ok(());
        }
        let session = session(&attached.profile, id);
        let mut state = self.state.lock().await;
        let others = if let Some(routes) = state.routes.get_mut(&session) {
            routes.retain(|other| {
                other
                    .upgrade()
                    .is_some_and(|other| !Arc::ptr_eq(route, &other) && other.live())
            });
            !routes.is_empty()
        } else {
            false
        };
        if !others {
            state.routes.remove(&session);
            self.person.closed(&session);
            self.runner.person_message_taken(&session);
            // The runner sees a turn that nobody goes on with any more, and ends it.
            let (runner, harness) = (self.runner.clone(), attached.profile.app.harness());
            let reference = crate::runner::route_session_ref(harness, &session);
            let stopping = self
                .tools
                .close(harness, &session)
                .map(|tools| tools.cancel_personal_chat(reference.clone(), session.clone()));
            tokio::spawn(async move {
                if let Some(stopping) = stopping {
                    stopping.await;
                }
                runner.host_reported(&reference).await;
            });
            self.db
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "UPDATE personal_app_chat SET closing=1 WHERE session=?1",
                        [&session],
                    )
                })
                .map_err(|_| scopes::unavailable())?;
            self.closed.notify_one();
        }
        Ok(())
    }

    pub(crate) async fn close_route(&self, route: Arc<AppRoute>) {
        self.tasks.changed();
        let mut state = route.state.lock().await;
        let open: Vec<_> = state.opened.keys().cloned().collect();
        for id in open {
            let _ = self.close_one(&route, &mut state, &id).await;
        }
        self.notices_changed();
    }

    pub(super) async fn begin_catalog_scope(
        &self,
        connection: Arc<scopes::Connection>,
        folder: &Path,
        catalog: &Value,
        carries: bool,
    ) -> Result<Scope, Refusal> {
        let folder = admission::folder(folder)?;
        // Setup's check runs an app in CortexKit's own data folder, which is nobody's project.
        let ours = self
            .root
            .canonicalize()
            .is_ok_and(|root| folder.starts_with(root));
        let project_id = if ours {
            None
        } else {
            admission::project(&self.connection_file, catalog, &folder).await?
        };
        let workdir = folder.to_str().ok_or_else(scopes::unavailable)?.to_owned();
        let mut scope = Scope::catalog(self.epoch()?, workdir, project_id);
        scope.magic_context = carries;
        let mut state = self.state.lock().await;
        state.owner.connected(connection, &self.db).await?;
        state.owner.apply(std::slice::from_ref(&scope), &[]).await?;
        Ok(scope)
    }

    pub(super) async fn end_catalog_scope(&self, scope: &Scope) -> Result<(), Refusal> {
        let mut state = self.state.lock().await;
        let result = state.owner.apply(&[], std::slice::from_ref(scope)).await;
        if result.is_err() {
            state.owner.retry_sync(&self.db).await;
        }
        result
    }

    async fn change(
        &self,
        route_state: &mut RouteState,
        native: &str,
        change: &Value,
    ) -> Result<Option<String>, Refusal> {
        // Deletions include chats the app never opened in this window. A chat imported
        // directly into Magic Context can have no local runner record at all.
        if change["deleted"] != true && !route_state.opened.contains_key(native) {
            return Err(admission::missing());
        }
        let profile = &route_state.attached.as_ref().expect("admitted app").profile;
        let session = session(profile, native);
        let mut state = self.state.lock().await;
        if change["deleted"] == true {
            self.erase(&mut state, profile, native, &session, true)
                .await?;
            route_state.opened.remove(native);
            Ok(None)
        } else if let Some(id) = change["undone_to"]
            .as_str()
            .filter(|id| admission::valid_id(id))
        {
            let now = crate::now().0;
            let updated = self.db.with_conn_fenced(|tx| tx.execute("UPDATE personal_app_chat SET undone_to=?2,last_used_ms=?3 WHERE session=?1", params![session,id,sql_time(now)])).map_err(|_| scopes::unavailable())?;
            if updated == 0 {
                return Err(admission::missing());
            }
            Ok(Some(session))
        } else {
            Err(admission::missing())
        }
    }

    async fn erase(
        &self,
        state: &mut Chats,
        profile: &Profile,
        native: &str,
        session: &str,
        reported: bool,
    ) -> Result<(), Refusal> {
        views::remove(&self.root, profile, native).map_err(|_| scopes::unavailable())?;
        let harness = profile.app.harness();
        let reference = crate::runner::route_session_ref(harness, session);
        // A list cannot seal between the removal of its index and the deletion report.
        let _listing = self.runner.lock_personal_listing(&reference).await;
        if let Some(tools) = self.tools.close(harness, session) {
            tools
                .cancel_personal_chat(reference.clone(), session.to_owned())
                .await;
        }
        self.runner.erase_personal_chat(harness, session).await?;
        self.clear_chat_list_files(&reference);
        let scopes = self.branch(session)?;
        self.end_scopes(&scopes)?;
        self.db
            .with_conn_fenced(|tx| {
                tx.execute("DELETE FROM personal_app_chat WHERE session=?1", [session])?;
                tx.execute("DELETE FROM personal_app_fork WHERE session=?1", [session])?;
                tx.execute("DELETE FROM personal_app_side WHERE session=?1", [session])?;
                if reported {
                    tx.execute(
                        "INSERT INTO personal_app_absent(session,harness,store_id,first_missing_ms,reported)
                         VALUES(?1,?2,?3,?4,1) ON CONFLICT(session) DO UPDATE SET reported=1",
                        params![session, harness, profile.store_id, sql_time(crate::now().0)],
                    )?;
                }
                Ok(())
            })
            .map_err(|_| scopes::unavailable())?;
        if reported {
            self.housekeeping_wake(profile.app).notify_one();
        }
        self.tasks.erased(session);
        state.routes.remove(session);
        self.person.closed(session);
        if !scopes.is_empty() {
            state.owner.apply(&[], &scopes).await?;
        }
        Ok(())
    }

    /// The app stored something of a chat outside a request: the end of a turn, or an undo.
    fn look(&self, harness: &str, session: &str) {
        if let Some(live) = self.person.chat(session) {
            super::step::Asked {
                runner: self.runner.clone(),
                db: self.db.clone(),
                reference: crate::runner::route_session_ref(harness, session),
                live,
            }
            .look(None);
        }
    }

    /// Ask each live window that opened the chat; an offline app need not acknowledge.
    pub(crate) async fn chat_changed(&self, session: &str, native: &str) {
        let routes: Vec<_> = self
            .state
            .lock()
            .await
            .routes
            .get(session)
            .into_iter()
            .flatten()
            .filter_map(Weak::upgrade)
            .filter(|route| route.live())
            .collect();
        let _ = futures_util::future::join_all(
            routes.iter().map(|route| route.notice.chat_changed(native)),
        )
        .await;
    }

    fn epoch(&self) -> Result<u64, Refusal> {
        self.db
            .with_conn_fenced(|tx| {
                tx.query_row(
                    "UPDATE personal_app_epoch SET last_epoch=last_epoch+1 RETURNING last_epoch",
                    [],
                    |row| row.get::<_, i64>(0),
                )
            })
            .map_err(|_| scopes::unavailable())
            .and_then(|epoch| u64::try_from(epoch).map_err(|_| scopes::unavailable()))
    }

    fn scope(&self, session: &str) -> Result<Option<Scope>, Refusal> {
        let json = self
            .db
            .with_read(|db| {
                db.query_row(
                    "SELECT scope FROM personal_app_chat WHERE session=?1 AND scope IS NOT NULL",
                    [session],
                    |row| row.get::<_, String>(0),
                )
                .optional()
            })
            .map_err(|_| scopes::unavailable())?;
        json.as_deref()
            .map(serde_json::from_str::<Scope>)
            .transpose()
            .map_err(|_| scopes::unavailable())
    }

    #[allow(clippy::too_many_arguments)]
    fn save_scopes(
        &self,
        harness: &str,
        scopes: &[Scope],
        opened: &Scope,
        request: &Open,
        file: Option<&PathBuf>,
        temporary: bool,
        now: u64,
    ) -> Result<(), Refusal> {
        self.db.with_conn_fenced(|tx| {
            for scope in scopes {
                let record = serde_json::to_string(scope).expect("personal scopes are JSON");
                let is_chat = scope == opened;
                let file = file.filter(|_| is_chat).and_then(|path| path.to_str());
                let fork = request.parent_file.as_deref().filter(|_| is_chat).and_then(Path::to_str);
                tx.execute("INSERT INTO personal_app_chat(session,harness,scope,last_used_ms,file,fork_file,temporary,closing) VALUES(?1,?2,?3,?4,?5,?6,?7,?8) \
                    ON CONFLICT(session) DO UPDATE SET scope=excluded.scope,last_used_ms=excluded.last_used_ms, \
                    file=excluded.file,fork_file=excluded.fork_file,temporary=excluded.temporary,closing=excluded.closing",
                    params![scope.session,harness,record,sql_time(now),file,fork,is_chat && temporary,!is_chat])?;
            }
            Ok(())
        }).map_err(|_| scopes::unavailable())
    }

    fn end_scopes(&self, scopes: &[Scope]) -> Result<(), Refusal> {
        self.db
            .with_conn_fenced(|tx| {
                for scope in scopes {
                    tx.execute(
                        "UPDATE personal_app_chat SET scope=NULL,closing=0 WHERE session=?1",
                        [&scope.session],
                    )?;
                }
                Ok(())
            })
            .map_err(|_| scopes::unavailable())
    }

    fn touch(&self, session: &str, now: u64) -> Result<(), Refusal> {
        self.db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE personal_app_chat SET last_used_ms=?2,closing=0 WHERE session=?1",
                    params![session, sql_time(now)],
                )
            })
            .map(|_| ())
            .map_err(|_| scopes::unavailable())
    }

    fn live(&self) -> Result<Vec<Live>, Refusal> {
        let rows = self.db.with_read(|db| {
            let mut query = db.prepare("SELECT scope,harness,last_used_ms,closing,temporary FROM personal_app_chat WHERE scope IS NOT NULL")?;
            let rows = query.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get(1)?, row.get::<_, i64>(2)?, row.get(3)?, row.get(4)?)))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        }).map_err(|_| scopes::unavailable())?;
        rows.into_iter()
            .map(|(scope, harness, used, closing, temporary)| {
                let scope = serde_json::from_str(&scope).map_err(|_| scopes::unavailable())?;
                Ok(Live {
                    scope,
                    harness,
                    used: u64::try_from(used).map_err(|_| scopes::unavailable())?,
                    closing,
                    temporary,
                })
            })
            .collect()
    }

    fn branch(&self, session: &str) -> Result<Vec<Scope>, Refusal> {
        let live = self.live()?;
        let mut branch = BTreeSet::from([session]);
        loop {
            let size = branch.len();
            for live in &live {
                if live
                    .scope
                    .parent
                    .as_ref()
                    .is_some_and(|parent| branch.contains(parent.session.as_str()))
                {
                    branch.insert(&live.scope.session);
                }
            }
            if size == branch.len() {
                break;
            }
        }
        Ok(live
            .iter()
            .filter(|live| branch.contains(live.scope.session.as_str()))
            .map(|live| live.scope.clone())
            .collect())
    }

    /// The chats of `live` whose scopes are due to end: closed or idle for long, without a call
    /// that runs, and not the parent of one that stays. With `among`, only those chats.
    fn due<'a>(
        &self,
        live: &'a [Live],
        among: Option<&BTreeSet<String>>,
        now: u64,
    ) -> Result<BTreeSet<&'a str>, Refusal> {
        let mut candidates = BTreeSet::new();
        for chat in live {
            if !chat.closing && now.saturating_sub(chat.used) < IDLE_MS {
                continue;
            }
            if among.is_some_and(|among| !among.contains(&chat.scope.session)) {
                continue;
            }
            if self
                .runner
                .personal_chat_busy(&chat.harness, &chat.scope.session)
                .unwrap_or(true)
            {
                self.db
                    .with_conn_fenced(|tx| {
                        tx.execute(
                            "UPDATE personal_app_chat SET last_used_ms=?2 WHERE session=?1",
                            params![chat.scope.session, sql_time(now)],
                        )
                    })
                    .map_err(|_| scopes::unavailable())?;
                continue;
            }
            candidates.insert(chat.scope.session.as_str());
        }
        // A live child keeps its parent alive, including a parent without an app route.
        loop {
            let count = candidates.len();
            for chat in live {
                if !candidates.contains(chat.scope.session.as_str()) {
                    if let Some(parent) = &chat.scope.parent {
                        candidates.remove(parent.session.as_str());
                    }
                }
            }
            if count == candidates.len() {
                break;
            }
        }
        Ok(candidates)
    }

    /// The due chats without a command that runs on. Only these may end: a chat can come due
    /// after this look, when its last call ends, and nobody has asked for its commands yet.
    async fn finished(&self, waiting: &mut Waiting, now: u64) -> BTreeSet<String> {
        let mut finished = BTreeSet::new();
        let Ok(live) = self.live() else {
            return finished;
        };
        let Ok(due) = self.due(&live, None, now) else {
            return finished;
        };
        waiting.only(&due);
        for chat in live
            .iter()
            .filter(|chat| due.contains(chat.scope.session.as_str()))
        {
            let (session, at) = (&chat.scope.session, tokio::time::Instant::now());
            let waits = if waiting.asks(session, at) {
                let found = commands::of(&self.connection_file, &chat.harness, &chat.scope).await;
                waiting.heard(session, found, at)
            } else {
                true
            };
            if !waits {
                finished.insert(session.clone());
            }
        }
        finished
    }

    async fn expire(
        &self,
        state: &mut Chats,
        now: u64,
        finished: &BTreeSet<String>,
    ) -> Result<(), Refusal> {
        let live = self.live()?;
        let candidates = self.due(&live, Some(finished), now)?;
        if candidates.is_empty() {
            return Ok(());
        }
        let ended: Vec<_> = live
            .iter()
            .filter(|chat| candidates.contains(chat.scope.session.as_str()))
            .collect();
        for chat in &ended {
            if chat.temporary {
                let reference =
                    crate::runner::route_session_ref(&chat.harness, &chat.scope.session);
                let _listing = self.runner.lock_personal_listing(&reference).await;
                self.runner
                    .erase_personal_chat(&chat.harness, &chat.scope.session)
                    .await
                    .map_err(|_| scopes::unavailable())?;
            }
        }
        let scopes = ended
            .iter()
            .map(|chat| chat.scope.clone())
            .collect::<Vec<_>>();
        self.end_scopes(&scopes)?;
        self.db
            .with_conn_fenced(|tx| {
                for chat in &ended {
                    if chat.temporary {
                        tx.execute(
                            "DELETE FROM personal_app_chat WHERE session=?1",
                            [&chat.scope.session],
                        )?;
                    }
                }
                Ok(())
            })
            .map_err(|_| scopes::unavailable())?;
        for chat in ended.iter().filter(|chat| chat.temporary) {
            self.tasks.erased(&chat.scope.session);
        }
        state.owner.apply(&[], &scopes).await
    }

    pub(super) fn start_tasks(&self) -> Result<(), Refusal> {
        tasks::dispatch::startup(self)
    }

    pub(super) async fn serve_tasks(self: Arc<Self>) {
        tasks::dispatch::serve(self).await;
    }

    pub(super) async fn sweep(self: Arc<Self>) {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut waiting = Waiting::default();
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = self.closed.notified() => {}
            }
            // Agent Foundational Toolkit is asked without the lock: opening a chat needs it.
            let finished = self.finished(&mut waiting, crate::now().0).await;
            let mut state = self.state.lock().await;
            let _ = self.expire(&mut state, crate::now().0, &finished).await;
            state.owner.retry_sync(&self.db).await;
        }
    }
}

struct Live {
    scope: Scope,
    harness: String,
    used: u64,
    closing: bool,
    temporary: bool,
}

fn native_id(value: &Value) -> Result<&str, Refusal> {
    value["session_id"]
        .as_str()
        .filter(|id| admission::valid_id(id))
        .ok_or_else(admission::missing)
}

fn sql_time(ms: u64) -> i64 {
    i64::try_from(ms).unwrap_or(i64::MAX)
}

fn session(profile: &Profile, native: &str) -> String {
    format!("own-{}-{native}", profile.store_id)
}

#[cfg(test)]
mod tests;

/// Where the app keeps the messages of chat `native`.
fn content(profile: &Profile, native: &str, file: Option<&Path>) -> Option<ContentLocator> {
    match profile.app {
        App::Opencode2 => Some(ContentLocator::PersonOpencode2 {
            database: profile.store_path.clone(),
            // The same folder as OpenCode's own rule gives, unless its plugin named another.
            blobs: profile
                .data_path
                .as_deref()
                .or(profile.store_path.parent())
                .map(|data| data.join("blobs"))
                .unwrap_or_default(),
            session: native.to_owned(),
        }),
        App::Pi => file.map(|file| ContentLocator::Pi {
            file: file.to_owned(),
            session: native.to_owned(),
        }),
    }
}
