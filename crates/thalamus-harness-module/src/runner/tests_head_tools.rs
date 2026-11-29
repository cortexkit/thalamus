//! Provider routes open on demand; recorded sessions alone never need them.
use super::stand_in::{owner, FakeProvider, Fixture, ProviderHandle, StandInHost};
use super::*;
use crate::head_tools::{HeadTools, ToolOp};
use crate::native_tools::{OpenedRoute, Outcome, Provider};
use crate::sqlite_integer::read_usize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// One bound provider route opened on demand by a tool call.
struct Opened {
    module: String,
    bind: subc_protocol::BindIdentity,
    scope: crate::management::SessionScope,
}

/// Records every route attempt, including discovery and daemon-ended scopes.
struct Notifying {
    inner: ProviderHandle,
    route_opens: Mutex<Vec<String>>,
    ended_scopes: Mutex<std::collections::HashSet<String>>,
    opened: Mutex<Vec<Opened>>,
    // The scope of every catalog read, in order.
    catalog_scopes: Mutex<Vec<crate::management::SessionScope>>,
}

#[async_trait::async_trait]
impl Provider for Notifying {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        self.inner.modules().await
    }
    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        self.inner.system_text_default_modules().await
    }
    async fn modules_providing(&self, capability: &str) -> Result<Vec<String>, Outcome> {
        if capability == "session-notices/v1" {
            return Ok(vec!["aft".into()]);
        }
        self.inner.modules_providing(capability).await
    }
    async fn execution_modes(
        &self,
    ) -> Result<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>, Outcome> {
        self.inner.execution_modes().await
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        self.record_attempt(module_id, scope)?;
        let (Some(bind), Some(scope)) = (bind, scope) else {
            return self.inner.open(module_id, bind, scope).await;
        };
        let opened = self.inner.open(module_id, Some(bind), Some(scope)).await?;
        self.opened.lock().unwrap().push(Opened {
            module: module_id.into(),
            bind: bind.clone(),
            scope: scope.clone(),
        });
        Ok(opened)
    }

    async fn open_catalog(
        &self,
        module_id: &str,
        bind: &subc_protocol::BindIdentity,
        scope: &crate::management::SessionScope,
    ) -> Result<OpenedRoute, crate::native_tools::RouteOpenError> {
        self.record_attempt(module_id, Some(scope))?;
        self.catalog_scopes.lock().unwrap().push(scope.clone());
        self.inner.open_catalog(module_id, bind, scope).await
    }
}

impl Notifying {
    fn record_attempt(
        &self,
        module_id: &str,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<(), Outcome> {
        self.route_opens.lock().unwrap().push(module_id.into());
        if scope.is_some_and(|scope| self.ended_scopes.lock().unwrap().contains(&scope.scope_ref)) {
            return Err(Outcome::ProviderError {
                code: "scope_ended".into(),
                message: "the daemon ended this scope".into(),
                detail: Value::Null,
            });
        }
        Ok(())
    }

    /// How many routes to `module` were opened for bound session `session`.
    fn routes(&self, module: &str, session: &str) -> usize {
        let opened = self.opened.lock().unwrap();
        opened
            .iter()
            .filter(|route| route.module == module && route.bind.session == session)
            .count()
    }
}

/// A runner whose tool provider is [`Notifying`], over one stand-in OpenCode 2 host.
fn notifying_fixture() -> (Fixture, Arc<Notifying>) {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
    let host = StandInHost::new(ledger.clone(), Some(provider.clone()));
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let notifying = Arc::new(Notifying {
        inner: ProviderHandle(provider.clone()),
        route_opens: Mutex::default(),
        ended_scopes: Mutex::default(),
        opened: Mutex::default(),
        catalog_scopes: Mutex::default(),
    });
    let tick = clock.clone();
    let runner = Runner::with_hosts_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        BTreeMap::from([(
            crate::opencode2::HARNESS.to_owned(),
            host.clone() as Arc<dyn host::Host>,
        )]),
        Some(notifying.clone() as Arc<dyn Provider>),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    super::test_providers::attach_to_runner(
        &runner,
        &store,
        &Arc::new(super::test_providers::Mc::default()),
    );
    host.serve(&runner);
    let f = Fixture {
        _dir: dir,
        runner,
        host,
        provider,
        clock,
        store,
        ledger,
    };
    (f, notifying)
}

/// The fixture's session once its first turn ended, under the worker plan fixture
/// (`broca-worker.json`, whose `bash` tool `aft` serves) naming `aft` as a sender that may
/// start a run. Answers the session's reference and the session id its routes bind, which
/// AFT echoes in a push.
async fn idle_session(f: &Fixture) -> (String, String) {
    let mut plan = super::tests::worker_plan();
    plan["senders"] = json!([{"module": "aft", "idle_start": true}]);
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "first", "send_id": "a", "plan": plan}),
    )
    .await
    .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "done");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    assert!(!f.host.session(|s| s.busy), "the first turn still runs");
    let bound = f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .session_bind()
        .identity
        .session;
    (reference, bound)
}

/// The module's plan tool calls for the fixture's host, as the module starts them.
fn module_tools(f: &Fixture) -> Arc<HeadTools> {
    let transport = Arc::new(crate::bridge::shim_v4::Transport::default());
    transport.set_ingest(f.runner.clone());
    HeadTools::new(
        f.runner.clone(),
        transport,
        f.ledger.clone(),
        Some(f.host.clone() as Arc<dyn host::Host>),
    )
}

/// Recorded sessions alone do not open provider routes at startup. Daemon-ended scopes
/// may still belong to locally live session records.
#[tokio::test(start_paused = true)]
async fn module_start_with_many_recorded_sessions_opens_no_provider_routes_until_use() {
    let (f, provider) = notifying_fixture();
    let (reference, bound) = idle_session(&f).await;
    // The turn that created the fixture queues catalog discovery when it ends. Let that
    // work finish before measuring routes opened by startup alone.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let ready = f
                .runner
                .store
                .snapshot(&reference, |tx| tx.ready_catalog_evaluation())
                .unwrap();
            if ready.is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the setup run's catalog discovery must finish");
    let original = f.runner.session(&reference).unwrap().unwrap();
    for index in 1..32 {
        let mut record = original.clone();
        record.session = format!("recorded-{index}");
        record.host.as_mut().unwrap().native_id.0 = format!("native-{index}");
        let scope = record.launch.scope.as_mut().unwrap();
        scope.scope_ref = format!("scope-{index}");
        if index % 2 == 0 {
            provider
                .ended_scopes
                .lock()
                .unwrap()
                .insert(scope.scope_ref.clone());
        }
        f.runner
            .store
            .write(&format!("recorded-{index}"), |tx| {
                tx.put_session(&record, 1)
            })
            .unwrap();
    }
    assert_eq!(f.runner.store.session_refs().unwrap().len(), 32);
    provider.route_opens.lock().unwrap().clear();
    let tools = module_tools(&f);
    // Include several retry intervals so startup work cannot merely hide behind a timer.
    for _ in 0..64 {
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    assert_eq!(
        provider.route_opens.lock().unwrap().len(),
        0,
        "module start opened provider routes for idle recorded sessions"
    );
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    let answer = tools
        .call(
            tools.notice_target(&reference),
            &reference,
            &original.host.as_ref().unwrap().native_id.0,
            ToolOp::Execute,
            &json!({"call_id": "first-use", "tool": "bash", "args": {"command": "true"}}),
        )
        .await
        .unwrap();
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(provider.routes("aft", &bound), 1);
    let opened = provider.opened.lock().unwrap();
    assert_eq!(opened[0].bind, original.session_bind().identity);
    assert_eq!(Some(&opened[0].scope), original.launch.scope.as_ref());
    assert!(!provider.route_opens.lock().unwrap().is_empty());
}

/// Retention clears compatibility receipt rows only for the removed session.
#[tokio::test]
async fn provider_notice_keys_are_scoped_and_erased_with_runner_content_at_retention() {
    let (f, _) = notifying_fixture();
    let (reference, _) = idle_session(&f).await;
    for session in [&reference, "another-session"] {
        f.store.with_conn_fenced(|connection| {
            connection.execute("INSERT INTO harness_runner_provider_notice_key(session_ref,provider,notice_key) VALUES (?1,'aft','shared-task'),(?1,'other-provider','shared-task')", [session])?;
            Ok(())
        }).unwrap();
    }
    f.runner
        .store
        .write(&reference, |tx| tx.erase_content())
        .unwrap();
    for provider in ["aft", "other-provider"] {
        for (session, expected) in [(reference.as_str(), 0), ("another-session", 1)] {
            let count = f.store.with_read(|connection| {
                connection.query_row("SELECT count(*) FROM harness_runner_provider_notice_key WHERE session_ref=?1 AND provider=?2", [session, provider], |row| read_usize(row, 0))
            }).unwrap();
            assert_eq!(count, expected, "{session}: {provider}");
        }
    }
}

/// A send that moves the session's scope (here a newer epoch; a change of the owner's name
/// moves it the same way) makes the next tool call open its route under the new scope,
/// not the scope the session's lane was first frozen with.
#[tokio::test]
async fn a_send_that_moves_the_scope_reopens_tool_routes_under_it() {
    let (f, provider) = notifying_fixture();
    let (reference, _) = idle_session(&f).await;
    let native = f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let tools = module_tools(&f);
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    for (call, moved) in [("before", false), ("after", true)] {
        if moved {
            let mut binding = owner();
            binding.stamp.as_mut().unwrap().scope_epoch += 1;
            f.call(
                &binding,
                "session.send",
                json!({"prompt": "again", "send_id": "b"}),
            )
            .await
            .unwrap();
        }
        let answer = tools
            .call(
                tools.notice_target(&reference),
                &reference,
                &native,
                ToolOp::Execute,
                &json!({"call_id": call, "tool": "bash", "args": {"command": "true"}}),
            )
            .await
            .unwrap();
        assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    }
    let opened = provider.opened.lock().unwrap();
    let epochs: Vec<u64> = opened
        .iter()
        .filter(|route| route.module == "aft")
        .map(|route| route.scope.epoch)
        .collect();
    let recorded = f.runner.session(&reference).unwrap().unwrap().launch.scope;
    assert_eq!(epochs.len(), 2, "{epochs:?}");
    assert_eq!(epochs[1], epochs[0] + 1, "{epochs:?}");
    assert_eq!(Some(&opened.last().unwrap().scope), recorded.as_ref());
}

#[tokio::test]
async fn a_lane_frozen_across_a_scope_move_cannot_win_publication() {
    let (f, provider) = notifying_fixture();
    let (reference, _) = idle_session(&f).await;
    let native = f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let tools = module_tools(&f);
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *f.provider.catalog_gate.lock().unwrap() = Some(gate.clone());
    let execute = |id| {
        let request = json!({"call_id": id, "tool": "bash", "args": {"command": "true"}});
        let tools = &tools;
        let reference = &reference;
        let native = &native;
        async move {
            tools
                .call(
                    tools.notice_target(reference),
                    reference,
                    native,
                    ToolOp::Execute,
                    &request,
                )
                .await
        }
    };
    let old = execute("old");
    tokio::pin!(old);
    assert!(futures_util::poll!(&mut old).is_pending());
    let mut binding = owner();
    binding.stamp.as_mut().unwrap().scope_epoch += 1;
    f.call(
        &binding,
        "session.send",
        json!({"prompt": "again", "send_id": "b"}),
    )
    .await
    .unwrap();
    let new = execute("new");
    tokio::pin!(new);
    assert!(futures_util::poll!(&mut new).is_pending());
    *f.provider.catalog_gate.lock().unwrap() = None;
    gate.add_permits(1);
    old.await.unwrap();
    new.await.unwrap();
    assert_eq!(
        execute("later").await.unwrap()["result"]["outcome"],
        "completed"
    );
    let expected = f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .launch
        .scope
        .unwrap();
    let opened = provider.opened.lock().unwrap();
    assert_eq!(
        opened.last().unwrap().scope.epoch,
        expected.epoch,
        "the published lane kept the old epoch"
    );
}

/// A plan change on the owner's newer epoch of the session's scope (a head whose scope
/// was registered again after the old epoch ended, say) fetches the plan's catalogs under
/// that epoch, as a send would, and the session keeps it. Under the ended epoch the
/// daemon refuses every route, so the change could never apply.
#[tokio::test]
async fn a_refresh_on_a_newer_epoch_fetches_under_it_and_keeps_it() {
    let (f, provider) = notifying_fixture();
    let (reference, _) = idle_session(&f).await;
    let before = f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .launch
        .scope
        .unwrap()
        .epoch;
    provider.catalog_scopes.lock().unwrap().clear();
    let mut binding = owner();
    binding.stamp.as_mut().unwrap().scope_epoch = before + 1;
    let mut plan = super::tests::worker_plan();
    plan["senders"] = json!([{"module": "aft"}]);
    f.call(
        &binding,
        "session.refresh",
        json!({"plan": plan, "policy": "immediately", "generation": 2}),
    )
    .await
    .unwrap();
    let fetched: Vec<u64> = provider
        .catalog_scopes
        .lock()
        .unwrap()
        .iter()
        .map(|scope| scope.epoch)
        .collect();
    assert!(!fetched.is_empty(), "the change fetched no catalog");
    assert!(
        fetched.iter().all(|&epoch| epoch == before + 1),
        "{fetched:?}"
    );
    let recorded = f.runner.session(&reference).unwrap().unwrap().launch.scope;
    assert_eq!(recorded.map(|scope| scope.epoch), Some(before + 1));
}
