use super::*;
use crate::{
    management::SessionScope,
    runner::{
        daemon_upgrade::Upgrade,
        route_session_ref,
        store::tool_call_records::{CallState, ToolCallRecord},
        test_fakes::{FakeProvider, ProviderHandle},
        PersonalChat, RunnerMode,
    },
    runner_assembly::UpgradeAssembly,
};
use cortexkit_role_tool_provider::late_results::LateEntry;
use std::time::Duration;
use subc_protocol::Principal;

#[tokio::test(start_paused = true)]
async fn personal_folder_catalog_marks_an_installed_provider_that_never_answers() {
    let root = crate::tests::module_data_dir();
    let (store, ledger, high_water) = crate::personal::open_store_for_test(root.path()).unwrap();
    let provider = Arc::new(FakeProvider::default());
    provider.modules.lock().unwrap().insert("aft".into());
    *provider.catalog_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Semaphore::new(0)));
    let runner = Runner::with_upgrade(
        store,
        high_water.clone(),
        ledger,
        BTreeMap::new(),
        Some(Arc::new(ProviderHandle(provider.clone()))),
        Arc::new(Upgrade::default()),
        RunnerMode::Personal,
    )
    .unwrap();
    let scope = SessionScope {
        owner: Principal::Reserved {
            module_id: crate::MODULE_ID.into(),
        },
        scope_ref: "own-catalog-only".into(),
        epoch: 1,
        project_id: None,
    };
    let catalog = runner
        .personal_catalog_tools(
            json!({"tool_items":[{"provider":"aft","preset":"head","optional":true}]}),
            &["aft".into()],
            "pi",
            &scope,
        )
        .await;
    assert!(catalog.tools.is_empty());
    assert_eq!(catalog.missing, ["aft"]);
    assert!(provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(id, request)| id == "aft" && request["name"] == "tool.catalog"));
    assert!(runner
        .session(&route_session_ref("pi", &scope.scope_ref))
        .unwrap()
        .is_none());
    high_water.close().unwrap();
}

#[tokio::test]
async fn personal_tool_recovery_and_cancel_reuse_the_providers_persisted_name() {
    let root = crate::tests::module_data_dir();
    let (store, ledger, high_water) = crate::personal::open_store_for_test(root.path()).unwrap();
    let provider = Arc::new(FakeProvider::default());
    provider.modules.lock().unwrap().insert("aft".into());
    provider.late_results.lock().unwrap().insert("aft".into());
    let runner = Runner::with_upgrade(
        store,
        high_water.clone(),
        ledger.clone(),
        BTreeMap::new(),
        Some(Arc::new(ProviderHandle(provider.clone()))),
        Arc::new(Upgrade::default()),
        RunnerMode::Personal,
    )
    .unwrap();
    let session = "own-internal-session";
    let reference = route_session_ref("opencode2", session);
    let scope = SessionScope {
        owner: Principal::Reserved {
            module_id: crate::MODULE_ID.into(),
        },
        scope_ref: session.into(),
        epoch: 1,
        project_id: None,
    };
    runner
        .admit_personal_chat(PersonalChat {
            harness: "opencode2",
            id: "native-chat-id",
            session,
            folder: root.path().to_str().unwrap(),
            content: None,
            head: true,
            scope: scope.clone(),
            plan: json!({"tool_items":[],"system_text_items":[]}),
            provider_order: &[],
            renew: false,
        })
        .await
        .unwrap();
    for (key, provider_key) in [
        ("late", "provider-late"),
        ("stop", "provider-stop"),
        ("write", "provider-write"),
    ] {
        let mode = if key == "write" { "mutating" } else { "pure" };
        let record = ToolCallRecord {
            call_key: key.into(),
            tool_call_id: key.into(),
            incarnation: "earlier-module".into(),
            provider: "aft".into(),
            tool: "read".into(),
            schema_pin: "previous".into(),
            args_digest: "args".into(),
            args: None,
            execution_mode: Some(mode.into()),
            scope: serde_json::to_string(&scope).unwrap(),
            deadline_at: crate::now().0 + 60_000,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: provider_key.into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
            tool_route: None,
        };
        assert!(runner.record_tool_call(&reference, &record).unwrap());
    }
    let content =
        json!({"content":[{"type":"text","text":"kept after reconnect"}],"isError":false});
    provider.late.lock().unwrap().push(json!(LateEntry::new(
        "result",
        format!("reserved:{}", crate::MODULE_ID),
        session,
        scope.epoch,
        format!("reserved:{}", crate::MODULE_ID),
        "provider-late",
        "late-result",
        1,
    )
    .with_result(content.clone())));
    provider
        .withdraw_replies
        .lock()
        .unwrap()
        .insert("aft".into(), [Ok(json!({"answer":"withdrawn"}))].into());
    let transport = Arc::new(Transport::default());
    transport.set_ingest(runner.clone());
    let tools = HeadTools::new(runner.clone(), transport, ledger, None);

    // The app hears of a lost call whether the tool that ran had effects.
    let marked = |key, outcome| {
        let mut reply = json!({"result": {"outcome": outcome}});
        super::mark_harmless(&runner, &reference, key, &mut reply);
        reply["pure"] == true
    };
    assert!(marked("late", "outcome_unknown"));
    assert!(!marked("late", "completed"));
    assert!(!marked("write", "outcome_unknown"));
    assert!(!marked("nobody's", "outcome_unknown"));

    // Only the app knows that the person stopped the turn.
    use crate::native_tools::Stop;
    let stop = |value| tools.who_stops(&reference, &value);
    assert_eq!(stop(json!({"reason": "person_stopped"})), Stop::Person);
    assert_eq!(stop(json!({})), Stop::Other);

    let key = |id| json!({"call_id":id,"call_key":id});
    assert_eq!(
        tools
            .call(
                tools.notice_target(&reference),
                &reference,
                session,
                ToolOp::Cancel,
                &key("stop")
            )
            .await
            .unwrap(),
        json!({"accepted":true})
    );
    let answer = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let reply = tools
                .call(
                    tools.notice_target(&reference),
                    &reference,
                    session,
                    ToolOp::Wait,
                    &key("late"),
                )
                .await
                .unwrap();
            if reply["pending"] != true {
                break reply;
            }
        }
    })
    .await
    .expect("the inherited call never found its provider's late result");
    assert_eq!(answer["result"]["outcome"], "completed");
    assert_eq!(answer["result"]["result"]["content"], content["content"]);
    let session_binds = provider
        .opened
        .lock()
        .unwrap()
        .iter()
        .filter_map(|(provider, session, _)| {
            session
                .as_ref()
                .map(|session| (provider.clone(), session.clone()))
        })
        .collect::<Vec<_>>();
    assert!(session_binds.len() >= 2);
    assert!(
        session_binds
            .iter()
            .all(|(provider, session)| provider == "aft" && session == "native-chat-id"),
        "{session_binds:?}"
    );
    let requests = provider.requests.lock().unwrap();
    assert!(requests
        .iter()
        .any(|(_, request)| request["name"] == "tool.withdraw"
            && request["arguments"]["call_key"] == "provider-stop"));
    assert!(requests
        .iter()
        .any(|(_, request)| request["name"] == "late_results"));
    assert!(
        !requests
            .iter()
            .any(|(_, request)| request["name"] == "read"),
        "an inherited call must not ask again"
    );
    high_water.close().unwrap();
}

/// A route that only records what its provider is asked.
#[derive(Default)]
struct Asked(std::sync::Mutex<Vec<Value>>);

#[async_trait::async_trait]
impl crate::native_tools::Route for Asked {
    async fn request(
        &self,
        body: Value,
        _: Duration,
    ) -> Result<Value, crate::native_tools::Outcome> {
        self.0.lock().unwrap().push(body);
        Ok(json!({"answer":"accepted"}))
    }
    async fn close(&self) {}
}

#[tokio::test]
async fn what_the_person_types_ends_waiting_calls_until_a_request_takes_it_along() {
    let root = crate::tests::module_data_dir();
    let (store, ledger, high_water) = crate::personal::open_store_for_test(root.path()).unwrap();
    let fake = Arc::new(FakeProvider::default());
    fake.modules.lock().unwrap().insert("aft".into());
    fake.call_yield.lock().unwrap().insert("aft".into());
    let runner = Runner::with_upgrade(
        store,
        high_water.clone(),
        ledger,
        BTreeMap::new(),
        Some(Arc::new(ProviderHandle(fake))),
        Arc::new(Upgrade::default()),
        RunnerMode::Personal,
    )
    .unwrap();
    let provider = runner.plan_provider().unwrap();
    let route = Arc::new(Asked::default());
    let waits = |chat: &str, call: &str| {
        crate::native_tools::list_waiting_for_test(&provider, chat, "aft", call, route.clone())
    };
    let asked = async |calls: &[&str]| {
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            while route.0.lock().unwrap().len() < calls.len() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let asked: Vec<_> = calls
            .iter()
            .map(|call| {
                json!({"name":"tool.yield",
                    "arguments":{"call_key":call,"reason":"person_message"}})
            })
            .collect();
        assert_eq!(*route.0.lock().unwrap(), asked);
    };
    let _waiting = waits("own-chat", "running");
    let _elsewhere = waits("own-other", "elsewhere");
    asked(&[]).await;
    runner.person_wrote("own-chat");
    asked(&["running"]).await;
    // The reply was still being written, and starts one more.
    let _late = waits("own-chat", "late");
    asked(&["running", "late"]).await;
    runner.person_message_taken("own-chat");
    let _next = waits("own-chat", "next-step");
    asked(&["running", "late"]).await;
    high_water.close().unwrap();
}
