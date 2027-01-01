use super::*;

#[cfg(windows)]
mod windows_real;

#[tokio::test]
async fn personal_scope_keeps_a_chat_with_an_open_call_after_thirty_idle_minutes() {
    let root = crate::tests::module_data_dir();
    let opened = crate::personal::Opened::open(
        root.path(),
        root.path().join("connection.json"),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let apps = &opened.apps;
    let session = "own-store-call";
    let reference = crate::runner::route_session_ref("pi", session);
    let epoch = apps.epoch().unwrap();
    let scope = Scope {
        session: session.into(),
        epoch,
        workdir: root.path().to_str().unwrap().into(),
        project_id: None,
        parent: None,
        magic_context: false,
        housekeeping: false,
    };
    apps.runner
        .admit_personal_chat(crate::runner::PersonalChat {
            harness: "pi",
            id: "call",
            session,
            folder: &scope.workdir,
            content: None,
            head: true,
            scope: scope.route_scope(),
            plan: json!({"tool_items":[],"system_text_items":[]}),
            provider_order: &[],
            renew: false,
        })
        .await
        .unwrap();
    let request = Open {
        session_id: "call".into(),
        file: None,
        parent_file: None,
        parent: None,
        compacts: None,
        first: false,
    };
    apps.save_scopes(
        "pi",
        std::slice::from_ref(&scope),
        &scope,
        &request,
        None,
        false,
        1,
    )
    .unwrap();
    apps.db.with_conn_fenced(|tx| tx.execute(
        "INSERT INTO harness_runner_tool_call
        (session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,
         scope,deadline_at,state,provider_key,dispatches,changed_at)
        VALUES(?1,'call','tool-call','incarnation','aft','read','schema','args','{}',1,'held','tool-call',1,1)",
        [&reference],
    )).unwrap();

    let finished = BTreeSet::from([session.to_owned()]);
    apps.expire(IDLE_MS + 2, &finished).await.unwrap();
    assert_eq!(apps.scope(session).unwrap(), Some(scope));
    apps.db
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_tool_call SET state='done' WHERE session_ref=?1",
                [&reference],
            )
        })
        .unwrap();
    // The test has no control wire. It can still observe the durable end that a
    // following connection will sync, without waiting thirty minutes of wall time.
    let later = 2 * IDLE_MS + 3;
    apps.expire(later, &BTreeSet::new()).await.unwrap();
    assert!(
        apps.scope(session).unwrap().is_some(),
        "nobody has asked for its commands since the call ended"
    );
    let _ = apps.expire(later, &finished).await;
    assert_eq!(apps.scope(session).unwrap(), None);
    opened.high_water.close().unwrap();
}

pub(super) struct NoNotices;

#[async_trait::async_trait]
impl Notice for NoNotices {
    async fn chat_changed(&self, _: &str) {}

    async fn request(
        &self,
        _: &str,
        _: serde_json::Value,
        _: Duration,
        _: Option<BeforeSend>,
    ) -> Result<serde_json::Value, AppRequestError> {
        Err(AppRequestError::Closed)
    }
}

#[tokio::test]
async fn personal_tools_require_an_open_chat_and_refuse_tools_outside_its_plan() {
    let root = crate::tests::module_data_dir();
    let opened = crate::personal::Opened::open(
        root.path(),
        root.path().join("connection.json"),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let apps = &opened.apps;
    apps.tools.start(&opened.runner, &opened.ledger);
    let route = Arc::new(AppRoute::new(
        "pi".into(),
        "app".into(),
        Arc::new(NoNotices),
    ));
    let profile = Profile {
        app: App::Pi,
        profile_id: "profile".into(),
        store_id: "store".into(),
        store_path: root.path().into(),
        data_path: None,
        created: false,
    };
    let own = session(&profile, "open-chat");
    let scope = Scope {
        session: own.clone(),
        epoch: apps.epoch().unwrap(),
        workdir: root.path().to_str().unwrap().into(),
        project_id: None,
        parent: None,
        magic_context: false,
        housekeeping: false,
    };
    apps.runner
        .admit_personal_chat(crate::runner::PersonalChat {
            harness: "pi",
            id: "open-chat",
            session: &own,
            folder: &scope.workdir,
            content: None,
            head: true,
            scope: scope.route_scope(),
            plan: json!({"tool_items":[],"system_text_items":[]}),
            provider_order: &[],
            renew: false,
        })
        .await
        .unwrap();
    let request = Open {
        session_id: "open-chat".into(),
        file: None,
        parent_file: None,
        parent: None,
        compacts: None,
        first: false,
    };
    apps.save_scopes(
        "pi",
        std::slice::from_ref(&scope),
        &scope,
        &request,
        None,
        false,
        1,
    )
    .unwrap();
    {
        let mut state = route.state.lock().await;
        state.attached = Some(Attached {
            folder: root.path().into(),
            profile,
            answer: json!({}),
            check: None,
        });
        state.opened.insert(
            "open-chat".into(),
            Opened {
                request,
                scope_epoch: scope.epoch,
                answer: json!({}),
            },
        );
    }
    let execute = |id| json!({"path":"/own/tools/execute","body":{"session_id":id,"call_id":"model-call","call_key":"durable-key","tool":"read","args":{}}});
    let refused = apps
        .request(
            &route,
            None,
            &opened.runner,
            "personal.exchange",
            execute("other-chat"),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, admission::missing().code);
    let answer = apps
        .request(
            &route,
            None,
            &opened.runner,
            "personal.exchange",
            execute("open-chat"),
        )
        .await
        .unwrap();
    assert_eq!(answer["result"]["code"], "tool_not_selected");
    let reference = crate::runner::route_session_ref("pi", &own);
    assert!(opened
        .runner
        .tool_call_record(&reference, "durable-key")
        .unwrap()
        .is_none());
    opened.high_water.close().unwrap();
}

#[tokio::test]
async fn setups_check_hears_what_became_of_the_apps_request_for_tools() {
    let root = crate::tests::module_data_dir();
    let opened = crate::personal::Opened::open(
        root.path(),
        root.path().join("connection.json"),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let route = Arc::new(AppRoute::new(
        "pi".into(),
        "app".into(),
        Arc::new(NoNotices),
    ));
    let profile = Profile {
        app: App::Pi,
        profile_id: "profile".into(),
        store_id: "store".into(),
        store_path: root.path().into(),
        data_path: None,
        created: false,
    };
    let (check, ended_without_tools) = super::super::installed::Check::attached(profile.clone());
    route.state.lock().await.attached = Some(Attached {
        folder: root.path().into(),
        profile,
        answer: json!({}),
        check: Some(Arc::new(check)),
    });
    let ask = |body| {
        let request = json!({"path":"/own/tools","body":body});
        opened
            .apps
            .request(&route, None, &opened.runner, "personal.exchange", request)
    };
    // The word of a check opens nothing but the tools.
    ask(json!({"session_id":"chat"})).await.unwrap_err();
    assert!(!ended_without_tools());
    // The service is away. The check ends now, not when its time is up.
    assert_eq!(
        ask(json!({})).await.unwrap_err().code,
        scopes::unavailable().code
    );
    assert!(ended_without_tools());
    opened.high_water.close().unwrap();
}
