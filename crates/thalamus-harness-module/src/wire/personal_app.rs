//! Keep personal app requests out of every managed dispatch path.
use super::{error, reader, Error, Frame, RouteBinding};
use crate::personal::{self, tasks, AppRequestError, AppRoute, BeforeSend, Notice};
use serde_json::{json, Value};
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use subc_protocol::FrameType;
use tokio::sync::{mpsc, oneshot, watch};

const ATTACH: &str = "personal.attach";
const ENSURE_PROFILE: &str = "personal.ensure_profile";
const CHAT_LIST: &str = "personal.chat_list";
const CHAT_LIST_DROP: &str = "personal.chat_list_drop";
const LIST_PAGE: &str = crate::runner::harness_move::LIST_PAGE;
const APPS: &str = "personal.apps";
const CHECK_APP: &str = "personal.check_app";

/// Each operation with its title and its description, as the apps show them.
const OPERATIONS: [(&str, &str, &str); 16] = [
    (
        ATTACH,
        "Connect a person's own app",
        "Connect a person's own OpenCode or Pi.",
    ),
    (
        "personal.open",
        "Open a chat of a person's own app",
        "Open a chat in the connected app.",
    ),
    (
        "personal.closed",
        "Close a chat of a person's own app",
        "Close a chat in the connected app.",
    ),
    (
        "personal.changed",
        "Take in a changed chat",
        "Report an undo or deletion from the connected app.",
    ),
    (
        ENSURE_PROFILE,
        "Find or create an app's profile",
        "Find or create the profile of a person's own app.",
    ),
    (
        CHAT_LIST,
        "List a chat for its move",
        "Number a person's chat for a Magic Context move.",
    ),
    (
        CHAT_LIST_DROP,
        "Drop lists of moved chats",
        "Drop lists of chats their apps haven't opened.",
    ),
    (
        tasks::MODEL,
        "Choose a background model",
        "Choose a model for background work in the person's own app.",
    ),
    (
        tasks::RUN,
        "Ask a background question",
        "Ask a model in the person's own app a background question.",
    ),
    (
        tasks::RESULT,
        "Read a background answer",
        "Read or wait for the result of a background question.",
    ),
    (
        tasks::END,
        "End a background conversation",
        "End a background conversation and forget its results.",
    ),
    (
        APPS,
        "Find installed apps",
        "Find the person's OpenCode and Pi installations.",
    ),
    (
        CHECK_APP,
        "Check an app's plugin",
        "Check that an app loads its CortexKit plugin and tools.",
    ),
    (
        personal::window::STATUS,
        "Show a chat's status",
        "Show how a chat of the connected app stands.",
    ),
    (
        personal::window::PREVIEW,
        "Preview a chat command",
        "Say what a command would do in a chat of the connected app.",
    ),
    (
        personal::window::RUN,
        "Run a chat command",
        "Run a command that the person gave in the connected app.",
    ),
];

pub(super) fn operations() -> impl Iterator<Item = subc_protocol::manifest::ManagementOperation> {
    use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};
    OPERATIONS
        .into_iter()
        .map(|(name, _, description)| ManagementOperation {
            name: name.into(),
            description: Some(description.into()),
            kind: if matches!(
                name,
                APPS | personal::window::STATUS | personal::window::PREVIEW
            ) {
                ManagementOperationKind::Query
            } else {
                ManagementOperationKind::Mutate
            },
        })
}

pub(super) fn titles() -> impl Iterator<Item = (&'static str, &'static str)> {
    OPERATIONS.into_iter().map(|(name, title, _)| (name, title))
}

pub(super) enum Operation {
    Refusal(&'static str, &'static str),
    App(String),
    MagicContext(&'static str),
    EnsureProfile,
    DiscoverApps,
    CheckApp,
    Task(String),
}

/// A command that a Fonso runs could connect as if it were the person's app. So an app counts
/// only when the service says that it runs outside a sandbox. When it can't say, the plugin
/// asks again later, because the service may just have been too busy to look.
fn sandboxed(confined: Option<reader::Confined>, pi: bool) -> Operation {
    let (code, opencode, pi_sentence) = if matches!(confined, Some(reader::Confined::Yes)) {
        (
            "personal_app_confined",
            "CortexKit is off here, because this OpenCode was started inside a sandbox. Start OpenCode from an ordinary terminal.",
            "CortexKit is off here, because this Pi was started inside a sandbox. Start Pi from an ordinary terminal.",
        )
    } else {
        (
            "personal_app_unclear",
            "CortexKit is off here, because it can't tell whether this OpenCode runs inside a sandbox. This happens in containers that were started with no-new-privileges.",
            "CortexKit is off here, because it can't tell whether this Pi runs inside a sandbox. This happens in containers that were started with no-new-privileges.",
        )
    };
    Operation::Refusal(code, if pi { pi_sentence } else { opencode })
}

pub(super) fn intercept(
    frame: &Frame,
    reader: Option<&reader::Reader>,
    binding: Option<&RouteBinding>,
) -> Option<Operation> {
    let app = reader.is_some_and(|reader| reader.app);
    #[derive(serde::Deserialize)]
    struct Method<'a> {
        #[serde(borrow)]
        method: Cow<'a, str>,
        #[serde(borrow)]
        params: Option<&'a serde_json::value::RawValue>,
    }
    #[derive(serde::Deserialize)]
    struct ListId<'a> {
        #[serde(borrow)]
        list_id: Option<Cow<'a, str>>,
    }
    let body = serde_json::from_slice::<Method<'_>>(&frame.body).ok();
    let method = body.as_ref().map(|body| body.method.as_ref());
    let listing = match method {
        Some(CHAT_LIST) => Some(CHAT_LIST),
        Some(CHAT_LIST_DROP) => Some(CHAT_LIST_DROP),
        Some(LIST_PAGE)
            if body
                .as_ref()
                .and_then(|body| body.params)
                .and_then(|params| serde_json::from_str::<ListId<'_>>(params.get()).ok())
                .and_then(|params| params.list_id)
                .is_some_and(|id| id.starts_with("own_")) =>
        {
            Some(LIST_PAGE)
        }
        _ => None,
    };
    if let Some(method) = listing {
        let allowed = !app
            && reader.is_some_and(|reader| !reader.has_scope)
            && matches!(binding, Some((Some(subc_protocol::Principal::Reserved { module_id }), subc_protocol::RouteTarget::ManagementSurface { .. }, None, _)) if module_id == "magic-context");
        return Some(if allowed {
            Operation::MagicContext(method)
        } else {
            Operation::Refusal(
                "caller_forbidden",
                "This connection cannot use that operation.",
            )
        });
    }
    if !app && !method.is_some_and(|method| method.starts_with("personal.")) {
        return None;
    }
    if let Some(method) = method.filter(|method| tasks::is_method(method)) {
        let allowed = !app
            && reader.is_some_and(|reader| !reader.has_scope)
            && matches!(binding,
                Some((Some(subc_protocol::Principal::Reserved { module_id }), subc_protocol::RouteTarget::ManagementSurface { .. }, ..))
                    if module_id == tasks::CALLER
            );
        return Some(if allowed {
            Operation::Task(method.to_owned())
        } else {
            Operation::Refusal(
                "caller_forbidden",
                "This connection cannot use that operation.",
            )
        });
    }
    let setup = matches!(method, Some(ENSURE_PROFILE | APPS | CHECK_APP));
    let installer = setup
        && !app
        && reader.is_some_and(|reader| !reader.has_scope)
        && matches!(
            binding,
            Some((
                Some(subc_protocol::Principal::Direct),
                subc_protocol::RouteTarget::ManagementSurface { .. },
                ..
            ))
        );
    if (app && !method.is_some_and(|method| method.starts_with("personal.")))
        || (!app && !installer)
        || (app && setup)
    {
        return Some(Operation::Refusal(
            "caller_forbidden",
            "This connection cannot use that operation.",
        ));
    }
    if method == Some(ATTACH) {
        let confined = reader.and_then(|reader| reader.confined);
        if !matches!(confined, Some(reader::Confined::No)) {
            let pi = matches!(binding, Some((.., Some(id))) if id.harness == "pi");
            tracing::warn!(target: "personal", ?confined, "a person's app was refused: the service doesn't say that it runs outside a sandbox");
            return Some(sandboxed(confined, pi));
        }
    }
    Some(if installer {
        match method? {
            ENSURE_PROFILE => Operation::EnsureProfile,
            APPS => Operation::DiscoverApps,
            CHECK_APP => Operation::CheckApp,
            _ => unreachable!("only setup operations reach this branch"),
        }
    } else {
        Operation::App(method?.to_owned())
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn enqueue(
    frame: Frame,
    operation: Operation,
    route: Option<Arc<AppRoute>>,
    access: &personal::Access,
    control: Option<&Arc<personal::scopes::Connection>>,
    serving: &tokio::sync::watch::Receiver<super::Serving>,
    tx: &mpsc::Sender<Frame>,
    jobs: &mut tokio::task::JoinSet<()>,
) -> Result<(), Error> {
    if let Operation::Refusal(code, message) = operation {
        return super::send(tx, error(&frame, code, message)?).await;
    }
    // Setup's calls are small. The others carry whole messages, tool arguments or the system
    // text of a summary, as a runner's operations do.
    let small = matches!(
        operation,
        Operation::EnsureProfile | Operation::DiscoverApps | Operation::CheckApp
    );
    let limit = if small {
        super::MAX_REQUEST_BYTES
    } else {
        super::RUNNER_FRAME_LIMIT - subc_protocol::HEADER_LEN
    };
    if frame.body.len() > limit {
        return super::send(
            tx,
            error(&frame, "invalid_request", "The request is too large.")?,
        )
        .await;
    }
    while jobs.try_join_next().is_some() {}
    if jobs.len() >= super::QUEUE_CAPACITY {
        return super::send(
            tx,
            error(&frame, "busy", "CortexKit is busy with other chats.")?,
        )
        .await;
    }
    let (access, control, serving, tx) = (
        access.clone(),
        control.cloned(),
        serving.clone(),
        tx.clone(),
    );
    jobs.spawn(async move {
        let bare = matches!(operation, Operation::MagicContext(LIST_PAGE));
        let result = async {
            let mut body: Value = serde_json::from_slice(&frame.body).unwrap_or_default();
            let params = body["params"].take();
            if matches!(operation, Operation::DiscoverApps) {
                return access.describe_apps(params).await;
            }
            let not_attached = || {
                crate::runner::Refusal::new(
                    "personal_not_attached",
                    "Connect your app to CortexKit first.",
                    None,
                )
            };
            if let Operation::App(method) = &operation {
                if method != ATTACH
                    && !match &route {
                        Some(route) => route.attached().await,
                        None => false,
                    }
                {
                    return Err(not_attached());
                }
            }
            // A request from an app or its installer opens the personal chats if nobody has used
            // them yet. One about a chat that has to exist already doesn't.
            let opened = match &operation {
                Operation::Task(_) | Operation::MagicContext(CHAT_LIST_DROP | LIST_PAGE) => {
                    access.apps().await
                }
                _ => access.wanted().await,
            };
            let apps = opened.map_err(|refusal| {
                if refusal.code == "personal_chats_off" {
                    refusal
                } else {
                    tracing::warn!(target: "personal", code = %refusal.code, message = %refusal.message,
                        "people's own chats aren't served");
                    crate::runner::Refusal::new(
                        "personal_chat_unavailable",
                        "CortexKit could not open this chat yet.",
                        None,
                    )
                }
            })?;
            if let Operation::Task(method) = &operation {
                return tasks::request(&apps, control.as_ref(), method, params).await;
            }
            match operation {
                Operation::MagicContext(method) => match method {
                    CHAT_LIST => apps.chat_list(params).await,
                    CHAT_LIST_DROP => apps.chat_list_drop(params).await,
                    LIST_PAGE => apps.chat_list_page(params).await,
                    _ => unreachable!("unknown list operation"),
                },
                Operation::EnsureProfile => apps.ensure_profile(params),
                Operation::CheckApp => apps.check_app(params).await,
                Operation::App(method) => {
                    let (managed, ..) =
                        super::served_once_started(serving).await.map_err(|_| {
                            tracing::warn!(target: "personal", "a person's chat was asked for before the module had started");
                            crate::runner::Refusal::new(
                                "personal_chat_unavailable",
                                "CortexKit could not open this chat yet.",
                                None,
                            )
                        })?;
                    let route = route.ok_or_else(not_attached)?;
                    route
                        .answer_once(frame.header.corr, async {
                            if method == ATTACH {
                                apps.attach(&route, control.as_ref(), params).await
                            } else {
                                apps.request(&route, control.as_ref(), &managed, &method, params)
                                    .await
                            }
                        })
                        .await
                }
                Operation::Refusal(..) | Operation::DiscoverApps | Operation::Task(_) => {
                    unreachable!("handled before accessing the personal store")
                }
            }
        }
        .await;
        let answer = match result {
            Ok(result) if bare => super::bare_reply(&frame, &result.to_string()),
            Ok(result) => super::runner_reply(&frame, &result.to_string()),
            Err(error) => super::refusal_frame(&frame, &error),
        };
        if let Ok(answer) = answer {
            let _ = super::send(&tx, answer).await;
        }
    });
    Ok(())
}

type Pending = HashMap<(u16, u32, u64), oneshot::Sender<Result<Value, AppRequestError>>>;
static CORRELATION: AtomicU64 = AtomicU64::new(1 << 61);

#[derive(Default)]
pub(super) struct Notices(Mutex<Pending>);

impl Notices {
    pub(super) fn receive(&self, frame: &Frame) -> bool {
        if !matches!(frame.header.ty, FrameType::Response | FrameType::Error) {
            return false;
        }
        let key = (frame.header.channel, frame.header.epoch, frame.header.corr);
        let waiter = self
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&key);
        if let Some(waiter) = waiter {
            let result = serde_json::from_slice(&frame.body)
                .map_err(|_| AppRequestError::Invalid)
                .and_then(|value| match frame.header.ty {
                    FrameType::Error => Err(AppRequestError::Remote(value)),
                    _ => Ok(value),
                });
            let _ = waiter.send(result);
            true
        } else {
            false
        }
    }

    pub(super) fn closed(&self, route: (u16, u32)) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|&(channel, epoch, _), _| (channel, epoch) != route);
    }
}

pub(super) struct Reverse {
    tx: mpsc::Sender<Frame>,
    notices: Arc<Notices>,
    channel: u16,
    epoch: u32,
    closed: watch::Sender<bool>,
}

#[derive(Default)]
pub(super) struct Routes(BTreeMap<(u16, u32), Arc<AppRoute>>);

impl std::ops::Deref for Routes {
    type Target = BTreeMap<(u16, u32), Arc<AppRoute>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for Routes {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Drop for Routes {
    fn drop(&mut self) {
        // The writer can fail and cancel the reader before it receives a route close frame.
        for route in self.0.values() {
            route.closed();
        }
    }
}

impl Reverse {
    pub(super) fn new(
        tx: mpsc::Sender<Frame>,
        notices: Arc<Notices>,
        channel: u16,
        epoch: u32,
    ) -> Self {
        Self {
            tx,
            notices,
            channel,
            epoch,
            closed: watch::Sender::new(false),
        }
    }
}

pub(super) fn close_route(
    access: &personal::Access,
    routes: &mut BTreeMap<(u16, u32), Arc<AppRoute>>,
    notices: &Notices,
    jobs: &mut tokio::task::JoinSet<()>,
    key: (u16, u32),
) {
    notices.closed(key);
    if let Some(route) = routes.remove(&key) {
        route.closed();
        let access = access.clone();
        while jobs.try_join_next().is_some() {}
        jobs.spawn(async move {
            if let Ok(apps) = access.apps().await {
                apps.close_route(route).await;
            }
        });
    }
}

struct ReversePending<'a> {
    notices: &'a Notices,
    key: (u16, u32, u64),
}

impl Drop for ReversePending<'_> {
    fn drop(&mut self) {
        self.notices
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.key);
    }
}

#[async_trait::async_trait]
impl Notice for Reverse {
    async fn request(
        &self,
        method: &str,
        params: Value,
        limit: Duration,
        before_send: Option<BeforeSend>,
    ) -> Result<Value, AppRequestError> {
        let corr = CORRELATION.fetch_add(1, Ordering::Relaxed);
        let frame = Frame::build(
            FrameType::Request,
            super::flags(),
            self.channel,
            self.epoch,
            corr,
            json!({"method":method,"params":params})
                .to_string()
                .into_bytes(),
        )
        .map_err(|_| AppRequestError::Invalid)?;
        drop(params);
        let key = (self.channel, self.epoch, corr);
        let (sender, reply) = oneshot::channel();
        self.notices
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key, sender);
        let _pending = ReversePending {
            notices: &self.notices,
            key,
        };
        let mut closed = self.closed.subscribe();
        tokio::time::timeout(limit, async {
            let permit = tokio::select! {
                biased;
                _ = closed.wait_for(|closed| *closed) => return Err(AppRequestError::Closed),
                permit = self.tx.reserve() => permit.map_err(|_| AppRequestError::Closed)?,
            };
            let after_send = before_send.map(|before| before()).transpose()?;
            permit.send(frame);
            if let Some(after_send) = after_send {
                after_send();
            }
            tokio::select! {
                biased;
                reply = reply => reply.map_err(|_| AppRequestError::Closed)?,
                _ = closed.wait_for(|closed| *closed) => Err(AppRequestError::Closed),
            }
        })
        .await
        .map_err(|_| AppRequestError::TimedOut)?
    }

    fn closed(&self) {
        self.closed.send_replace(true);
    }
}
