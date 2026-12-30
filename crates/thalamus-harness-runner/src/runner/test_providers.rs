//! A scripted provider for tests: a step-transform provider's declaration and hooks,
//! and a compaction provider's answers, recorded with the route each call came on.
use super::*;
use crate::compaction::client::{Client, Error as ClientError, ModuleRoutes, Transport};
use crate::neutral::provider::{CallError, Route};
use crate::neutral::route::SessionRoutes;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;

type ResultHook = Arc<dyn Fn(&Value) -> Option<Value> + Send + Sync>;

/// A `pre_user` hook's answer, made from the module it is and its request.
type MessageHook = Arc<dyn Fn(&str, &Value) -> Option<Value> + Send + Sync>;

pub(crate) type NoticeGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[derive(Default)]
pub struct Mc {
    /// Every call in order: `{method, params, harness, session}`, the last two naming the
    /// session the route was bound to (empty on a module-level route). A hook call also names
    /// the `provider` it went to.
    pub calls: Mutex<Vec<Value>>,
    /// The wire bytes of Setup calls, for tests that pin the provider request.
    pub setup_bodies: Mutex<Vec<Vec<u8>>>,
    /// The answer to `transform.declare`.
    pub declaration: Mutex<Option<Value>>,
    /// The answer to every `transform.hook`.
    pub hook_answer: Mutex<Option<Value>>,
    /// The answer to a `pre_tool` hook, by its phase, in place of `hook_answer`.
    pub phase_answers: Mutex<BTreeMap<String, Value>>,
    /// The answer to a `post_tool` hook, made from its request; none fails the hook.
    pub result_hook: Mutex<Option<ResultHook>>,
    /// The answer to a `pre_user` hook, in place of `hook_answer`; none fails the hook.
    pub message_hook: Mutex<Option<MessageHook>>,
    /// Hold the next hook's answer after the provider received the request.
    pub hook_gate: Mutex<Option<NoticeGate>>,
    /// Lose the next hook's reply after the test closes its daemon route.
    pub hook_cut: Mutex<Option<NoticeGate>>,
    /// While set, every call fails.
    pub down: AtomicBool,
    /// Per-method errors returned by the route instead of invoking the scripted
    /// provider. Unopened-route tests can count only requests the provider received.
    pub failures: Mutex<std::collections::HashMap<String, CallError>>,
    /// The view every `compaction.ride` answers; `nothing` when unset.
    pub ride_view: Mutex<Option<Value>>,
    /// While set, calls are answered but not kept in `calls`, so a long measurement's
    /// memory counts the runner, not this log.
    pub unrecorded: AtomicBool,
    /// The capabilities the daemon's catalog lists for this provider, which the runner
    /// reads at each Setup (`compaction-entry-speaks-for/v1`, say).
    pub provides: Mutex<Vec<String>>,
    /// While set, the catalog can't be read.
    pub catalog_down: AtomicBool,
    /// Hold the next notice before the provider receives it.
    pub notice_gate: Mutex<Option<NoticeGate>>,
    /// The answer to `compaction.setup`; `ready` when unset.
    pub setup_answer: Mutex<Option<Value>>,
    /// Hold the answer to the next Setup after the provider received it.
    pub setup_gate: Mutex<Option<NoticeGate>>,
}

impl Mc {
    fn answer(
        &self,
        body: &[u8],
        provider: &str,
        harness: &str,
        session: &str,
    ) -> Result<Vec<u8>, ()> {
        let call: Value = serde_json::from_slice(body).map_err(|_| ())?;
        if !self.unrecorded.load(Ordering::Relaxed) {
            if call["method"] == "compaction.setup" {
                self.setup_bodies.lock().unwrap().push(body.to_vec());
            }
            let mut entry = json!({"method": call["method"], "params": call["params"],
                "harness": harness, "session": session});
            if call["method"] == "transform.hook" {
                entry["provider"] = json!(provider);
            }
            self.calls.lock().unwrap().push(entry);
        }
        if self.down.load(Ordering::SeqCst) {
            return Err(());
        }
        let answer = match call["method"].as_str() {
            Some("transform.declare") => self.declaration.lock().unwrap().clone(),
            Some("transform.hook") if call["params"]["hook"] == "post_tool" => {
                let hook = self.result_hook.lock().unwrap().clone();
                hook.and_then(|hook| hook(&call["params"]))
            }
            Some("transform.hook")
                if call["params"]["hook"] == "pre_user"
                    && self.message_hook.lock().unwrap().is_some() =>
            {
                let hook = self.message_hook.lock().unwrap().clone();
                hook.and_then(|hook| hook(provider, &call["params"]))
            }
            Some("transform.hook") => {
                let phase = call["params"]["phase"].as_str().unwrap_or_default();
                let by_phase = self.phase_answers.lock().unwrap().get(phase).cloned();
                by_phase.or_else(|| self.hook_answer.lock().unwrap().clone())
            }
            Some("compaction.setup") => {
                let answer = self.setup_answer.lock().unwrap().clone();
                Some(answer.unwrap_or_else(|| json!({"answer": "ready"})))
            }
            Some("compaction.notice") => Some(json!({"answer": "received"})),
            Some("compaction.ride") => Some(match self.ride_view.lock().unwrap().clone() {
                Some(view) => json!({"answer": "view", "view": view}),
                None => json!({"answer": "nothing"}),
            }),
            _ => None,
        };
        answer
            .map(|answer| answer.to_string().into_bytes())
            .ok_or(())
    }

    /// The calls to `method`, in order.
    pub fn calls_to(&self, method: &str) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == method)
            .cloned()
            .collect()
    }
}

struct ModuleRoute(Arc<Mc>);
#[async_trait::async_trait]
impl Transport for ModuleRoute {
    async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, ClientError> {
        self.0
            .answer(&body, "", "", "")
            .map_err(|_| ClientError::Unavailable)
    }
}

struct SessionRoute {
    mc: Arc<Mc>,
    provider: String,
    harness: String,
    session: String,
}
#[async_trait::async_trait]
impl Route for SessionRoute {
    async fn hook_attempt(
        &self,
        body: Vec<u8>,
        budget: Duration,
    ) -> Result<Vec<u8>, subc_client_rs::CallError> {
        let reply = self.call(body, budget).await.map_err(|error| {
            subc_client_rs::CallError::Module(subc_protocol::ErrorBody::new(
                "hook_unavailable",
                format!("{error:?}"),
            ))
        });
        let cut = self.mc.hook_cut.lock().unwrap().take();
        if let Some((entered, release)) = cut {
            let _ = entered.send(());
            let _ = release.await;
            return Err(subc_client_rs::CallError::OutcomeUnknown(
                std::io::Error::other("hook route closed").into(),
            ));
        }
        reply
    }

    async fn call(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        let gate = match call["method"].as_str() {
            Some("compaction.notice") => self.mc.notice_gate.lock().unwrap().take(),
            Some("compaction.setup") => self.mc.setup_gate.lock().unwrap().take(),
            _ => None,
        };
        if let Some((entered, release)) = gate {
            let _ = entered.send(());
            let _ = release.await;
        }
        if let Some(error) = self
            .mc
            .failures
            .lock()
            .unwrap()
            .get(call["method"].as_str().unwrap())
            .cloned()
        {
            return Err(error);
        }
        let answer = self
            .mc
            .answer(&body, &self.provider, &self.harness, &self.session)
            .map_err(|_| CallError::Failed("scripted provider unavailable".into()));
        if call["method"] == "transform.hook" {
            let gate = self.mc.hook_gate.lock().unwrap().take();
            if let Some((entered, release)) = gate {
                let _ = entered.send(());
                let _ = release.await;
            }
        }
        answer
    }

    async fn provides(&self, capability: &str) -> Result<bool, String> {
        if self.mc.catalog_down.load(Ordering::SeqCst) {
            return Err("the scripted catalog can't be read".into());
        }
        Ok(self
            .mc
            .provides
            .lock()
            .unwrap()
            .iter()
            .any(|provided| provided == capability))
    }
}

struct McRoutes(Arc<Mc>);
impl ModuleRoutes for McRoutes {
    fn client(&self, _: &str, _: Option<&crate::management::SessionScope>) -> Client {
        Client::new(Arc::new(ModuleRoute(self.0.clone())))
    }
}
impl SessionRoutes for McRoutes {
    fn compaction(
        &self,
        provider: &str,
        harness: &str,
        session: &str,
        _: crate::management::SessionScope,
    ) -> Box<dyn Route> {
        Box::new(SessionRoute {
            mc: self.0.clone(),
            provider: provider.into(),
            harness: harness.into(),
            session: session.into(),
        })
    }
    fn hooks(
        &self,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> Box<dyn Route> {
        self.compaction(provider, harness, session, scope)
    }
}

/// Give `runner` compaction state in `store` and route every provider call to `mc`.
pub fn attach_to_runner(
    runner: &Arc<Runner>,
    store: &Arc<cortexkit_store::SqliteStore>,
    mc: &Arc<Mc>,
) {
    attach_with_moved_views(runner, store, mc, None);
}

/// Set up the provider once, before a test changes any already indexed messages.
pub async fn manage_transcript(
    runner: &Arc<Runner>,
    store: &Arc<cortexkit_store::SqliteStore>,
    session_ref: &str,
) -> Arc<Mc> {
    let mc = Arc::new(Mc::default());
    attach_to_runner(runner, store, &mc);
    let mut session = runner.session(session_ref).unwrap().unwrap();
    session
        .launch
        .scope
        .get_or_insert_with(|| crate::management::SessionScope {
            owner: subc_protocol::Principal::Reserved {
                module_id: "prefrontal-core".into(),
            },
            scope_ref: "agent-scope".into(),
            epoch: 1,
            project_id: None,
        });
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    runner
        .store
        .write(session_ref, |tx| tx.put_session(&session, 1))
        .unwrap();
    runner
        .compaction_step(
            session_ref,
            "surface",
            Some(("system", &json!([]))),
            None,
            None,
        )
        .await
        .unwrap()
        .expect("compaction is enabled");
    assert_eq!(mc.calls_to("compaction.setup").len(), 1);
    mc
}

pub fn transcript_changes(mc: &Mc) -> Vec<Value> {
    mc.calls_to("compaction.notice")
        .iter()
        .filter_map(|call| call["params"]["events"].as_array())
        .flatten()
        .filter(|event| event["event"] == "transcript_changed")
        .cloned()
        .collect()
}

/// [`attach_to_runner`], with moved sessions' first views waiting in the `moved_views`
/// folder, one `<session id>.json` each, as the module's `install-moved-view` command
/// writes them there for the runner to install at the session's next model step.
pub fn attach_with_moved_views(
    runner: &Arc<Runner>,
    store: &Arc<cortexkit_store::SqliteStore>,
    mc: &Arc<Mc>,
    moved_views: Option<std::path::PathBuf>,
) {
    let routes = Arc::new(McRoutes(mc.clone()));
    runner.set_compaction(Arc::new(Compacting {
        sessions: crate::neutral::session::Compaction::new(
            crate::neutral::store::CompactionStore::open(store.clone()).unwrap(),
        ),
        routes: routes.clone(),
        modules: routes,
        last_requests: Default::default(),
        notices: Default::default(),
        moved_views,
    }));
}
