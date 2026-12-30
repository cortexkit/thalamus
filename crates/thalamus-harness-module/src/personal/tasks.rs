//! Background questions use the app's sign-in, never the managed runner's accounts.
use super::{scopes, AppRoute, Apps};
use crate::runner::{route_session_ref, Refusal};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard, Weak},
    time::Duration,
};
use tokio::sync::watch;

#[path = "tasks/db.rs"]
pub(crate) mod db;
#[path = "tasks/dispatch.rs"]
pub(super) mod dispatch;
#[path = "tasks/models.rs"]
mod models;

pub(crate) const CALLER: &str = "magic-context";
pub(crate) const MODEL: &str = "personal.task_model";
pub(crate) const RUN: &str = "personal.task_run";
pub(crate) const RESULT: &str = "personal.task_result";
pub(crate) const END: &str = "personal.task_end";
const NEED_TOOLS: &[&str] = &[
    "magic-context.dream.review-memories",
    "magic-context.dream.answer-primers",
    "magic-context.dream.maintain-docs",
];
const PLUGIN_BUDGET: Duration = Duration::from_secs(5);
const RESULT_WAIT: Duration = Duration::from_secs(25);
// Node's timers take a signed 32-bit millisecond delay.
const MAX_QUESTION_MS: u64 = i32::MAX as u64;

pub(crate) fn is_method(method: &str) -> bool {
    matches!(method, MODEL | RUN | RESULT | END)
}

fn refusal(code: &str, message: &str) -> Refusal {
    Refusal::new(code, message, None)
}

fn not_found() -> Refusal {
    refusal("not_found", "CortexKit doesn't have that chat.")
}

const CHAT_DELETED: &str = "The chat was deleted.";

fn chat_deleted() -> Refusal {
    refusal("chat_deleted", CHAT_DELETED)
}

fn unknown_task() -> Refusal {
    refusal("unknown_task", "no such task")
}

fn running(id: &str) -> Value {
    json!({"task_id":id,"state":"running"})
}

fn failure(id: &str, code: &str, started: &str) -> Value {
    // Error text from an app or a model can echo request text or a credential name.
    let message = match code {
        "model_unavailable_now" => "The app has another sign-in or model now.",
        "sign_in" => "The app needs you to sign in again.",
        "limit" => "The provider's usage limit was reached.",
        "too_long" => "The request is too long for the model.",
        "content_refused" => "The provider's content filter stopped the request.",
        "refused" => "The provider refused the request.",
        "offline" => "The app could not reach the provider.",
        "overloaded" => "The provider is overloaded.",
        "timed_out" => "The model took too long.",
        "app_closed" => "The app closed before the task began.",
        "interrupted" => "The app no longer has the task result.",
        "ended" => "The task was taken back.",
        "chat_deleted" => CHAT_DELETED,
        _ => "The task failed.",
    };
    let mut result =
        json!({"task_id":id,"state":"failed","started":started,"code":code,"message":message});
    if code == "chat_deleted" {
        result["retryable"] = json!(false);
    }
    result
}

fn parse<T: DeserializeOwned>(params: Value) -> Result<T, Refusal> {
    serde_json::from_value(params).map_err(|_| Refusal::invalid("params"))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    provider: String,
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    effort: Option<String>,
    sign_in: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Role {
    User,
    Assistant,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Message {
    role: Role,
    text: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Question {
    task_id: String,
    conversation: String,
    task: String,
    chat: String,
    entry: Entry,
    system: String,
    messages: Vec<Message>,
    max_output_tokens: u64,
    timeout_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Model {
    task: String,
    chat: String,
    tried: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResultRequest {
    task_id: String,
    #[serde(default)]
    wait_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EndRequest {
    conversation: String,
}

struct Context {
    harness: String,
    profile: String,
    project: Option<String>,
    chat: Chat,
}

struct Chat {
    session: String,
    native: String,
    folder: String,
}

impl Context {
    fn read(apps: &Apps, session: &str) -> Result<Self, Refusal> {
        let native = session
            .strip_prefix("own-")
            .and_then(|own| own.split_once('-'))
            .map(|(_, native)| native)
            .ok_or_else(not_found)?;
        let (harness, profile, folder, project) = db::chat(&apps.db, session)?;
        Ok(Self {
            harness,
            profile: profile.unwrap_or_default(),
            project,
            chat: Chat {
                session: session.into(),
                native: native.into(),
                folder: folder.unwrap_or_default(),
            },
        })
    }
}

#[derive(Clone)]
struct Window {
    route: Weak<AppRoute>,
    process: String,
    harness: String,
    profile: String,
    version: String,
    folder: std::path::PathBuf,
}

impl Window {
    fn live(&self) -> Option<Arc<AppRoute>> {
        self.route.upgrade().filter(|route| route.live())
    }
}

type EndSignal = watch::Sender<Option<Value>>;

#[derive(Default)]
struct State {
    windows: Vec<Window>,
    pending: VecDeque<dispatch::Work>,
    waiters: BTreeMap<i64, Weak<EndSignal>>,
}

#[derive(Default)]
pub(super) struct Tasks {
    state: Mutex<State>,
    changes: watch::Sender<()>,
}

impl Tasks {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    pub(super) fn changed(&self) {
        self.changes.send_replace(());
    }

    pub(super) fn erased(&self, session: &str) {
        self.state()
            .pending
            .retain(|work| work.chat.session != session);
        self.changed();
    }

    pub(super) fn attached(
        &self,
        route: &Arc<AppRoute>,
        attached: &super::Attached,
        version: String,
    ) {
        let mut state = self.state();
        state.windows.retain(|window| window.live().is_some());
        state.windows.push(Window {
            route: Arc::downgrade(route),
            process: route.process.clone(),
            harness: route.harness.clone(),
            profile: attached.profile.profile_id.clone(),
            version,
            folder: attached.folder.clone(),
        });
        self.changed();
    }

    async fn window(&self, apps: &Apps, context: &Context) -> Option<Window> {
        let prefer = apps
            .state
            .lock()
            .await
            .routes
            .get(&context.chat.session)
            .cloned()
            .unwrap_or_default();
        self.state()
            .windows
            .iter()
            .rev()
            .filter(|window| {
                window.profile == context.profile
                    && window.harness == context.harness
                    && window.live().is_some()
            })
            .max_by_key(|window| {
                (
                    prefer.iter().any(|route| route.ptr_eq(&window.route)),
                    window.folder == std::path::Path::new(&context.chat.folder),
                )
            })
            .cloned()
    }
}

pub(super) fn remember_chat(
    apps: &Apps,
    profile: &str,
    scope: &super::Scope,
) -> Result<(), Refusal> {
    db::remember_chat(
        &apps.db,
        &scope.session,
        profile,
        &scope.workdir,
        scope.project_id.as_deref(),
    )
}

pub(crate) async fn request(
    apps: &Arc<Apps>,
    control: Option<&Arc<scopes::Connection>>,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    match method {
        MODEL => apps.tasks.model(apps, control, parse(params)?).await,
        RUN => apps.tasks.run(apps, parse(params)?).await,
        RESULT => apps.tasks.result(apps, parse(params)?).await,
        END => apps.tasks.end(apps, parse(params)?).await,
        _ => Err(Refusal::invalid("method")),
    }
}

fn check_task(name: &str) -> Result<(), Refusal> {
    if NEED_TOOLS.contains(&name) {
        return Err(refusal(
            "tools_unsupported",
            "This app can't run a task with tools.",
        ));
    }
    if name.is_empty() {
        return Err(Refusal::invalid("task"));
    }
    Ok(())
}

impl Tasks {
    async fn run(&self, apps: &Apps, question: Question) -> Result<Value, Refusal> {
        let context = Context::read(apps, &question.chat)?;
        let digest = models::question_digest(&apps.db, &question)?;
        if let Some(old) = db::lookup(&apps.db, &question.task_id)? {
            return old.repeat(&digest);
        }
        check_task(&question.task)?;
        if question.task_id.is_empty()
            || question.conversation.is_empty()
            || question.timeout_ms == 0
            || question.timeout_ms > MAX_QUESTION_MS
            || question.max_output_tokens == 0
            || !matches!(
                question.messages.last().map(|message| &message.role),
                Some(Role::User)
            )
        {
            return Err(Refusal::invalid("task"));
        }
        let window = self.window(apps, &context).await;
        let mut state = self.state();
        let now = dispatch::now();
        let receipt = match db::accept(
            &apps.db,
            &question,
            &context,
            window.as_ref().map(|window| window.process.as_str()),
            &digest,
            now,
        )? {
            db::Accepted::Already(old) => return old.repeat(&digest),
            db::Accepted::New(receipt) => receipt,
            db::Accepted::Erased => return Err(chat_deleted()),
            db::Accepted::Missing => return Err(not_found()),
            db::Accepted::Busy => {
                return Err(refusal(
                    "conversation_busy",
                    "the conversation's last question isn't answered yet",
                ))
            }
        };
        let answer = match window {
            Some(window) => {
                let answer = running(&question.task_id);
                state.pending.push_back(dispatch::Work {
                    receipt,
                    window,
                    question,
                    chat: context.chat,
                });
                answer
            }
            None => {
                let answer = failure(&question.task_id, "app_closed", "no");
                db::finish(&apps.db, receipt, &answer, now)?;
                answer
            }
        };
        self.changed();
        Ok(answer)
    }

    async fn result(&self, apps: &Apps, input: ResultRequest) -> Result<Value, Refusal> {
        let mut changes = self.changes.subscribe();
        let (receipt, ended) = {
            let mut state = self.state();
            let row = db::lookup(&apps.db, &input.task_id)?.ok_or_else(unknown_task)?;
            if row.terminal() || input.wait_ms == 0 {
                return row.answer();
            }
            state.waiters.retain(|_, signal| signal.strong_count() > 0);
            let signal = state.waiters.entry(row.receipt).or_default();
            let ended = signal.upgrade().unwrap_or_else(|| {
                let tx = Arc::new(watch::Sender::new(None));
                *signal = Arc::downgrade(&tx);
                tx
            });
            (row.receipt, ended)
        };
        let deadline =
            tokio::time::Instant::now() + RESULT_WAIT.min(Duration::from_millis(input.wait_ms));
        loop {
            if let Some(result) = ended.borrow().clone() {
                return Ok(result);
            }
            let row = db::lookup(&apps.db, &input.task_id)?;
            let Some(row) = row.filter(|row| row.receipt == receipt) else {
                // An end removes the receipt and signals its existing waiters under this lock.
                let _state = self.state();
                return ended.borrow().clone().ok_or_else(unknown_task);
            };
            if row.terminal() || tokio::time::Instant::now() >= deadline {
                return row.answer();
            }
            let _ = tokio::time::timeout_at(deadline, changes.changed()).await;
        }
    }

    async fn end(&self, apps: &Apps, input: EndRequest) -> Result<Value, Refusal> {
        let routes = {
            let mut state = self.state();
            let rows = db::end(&apps.db, &input.conversation)?;
            state
                .pending
                .retain(|work| work.question.conversation != input.conversation);
            let mut routes = BTreeMap::new();
            for row in rows {
                if let Some(ended) = state
                    .waiters
                    .remove(&row.receipt)
                    .and_then(|tx| tx.upgrade())
                {
                    ended.send_replace(Some(failure(
                        &row.id,
                        "ended",
                        if row.handed { "maybe" } else { "no" },
                    )));
                }
                if row.handed {
                    if let Some(window) = state
                        .windows
                        .iter()
                        .rev()
                        .find(|window| window.matches(&row))
                    {
                        if let Some(route) = window.live() {
                            routes.insert(window.process.clone(), route);
                        }
                    }
                }
            }
            routes
        };
        self.changed();
        futures_util::future::join_all(routes.values().map(|route| {
            route.notice.request(
                "personal_app/task_ended",
                json!({"conversation":input.conversation}),
                PLUGIN_BUDGET,
                None,
            )
        }))
        .await;
        Ok(json!({"ended":true}))
    }
}

impl Window {
    fn matches(&self, row: &db::Stored) -> bool {
        row.process.as_deref() == Some(&self.process)
            && row.profile == self.profile
            && row.harness == self.harness
    }
}
