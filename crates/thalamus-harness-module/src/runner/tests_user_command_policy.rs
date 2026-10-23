use super::*;

fn marker(f: &Fixture) -> Option<String> {
    use rusqlite::OptionalExtension;
    f.store.with_conn(|conn|conn.query_row("SELECT record FROM harness_runner_user_command WHERE session_ref=?1 AND invocation_id=''",[owner().session_ref().unwrap()],|row|row.get(0)).optional()).unwrap()
}

#[tokio::test]
#[ignore = "pending S6: shim resync batch becomes a lineage change"]
async fn user_command_policy_is_plan_derived_and_survives_recovery_and_lineage_replacement() {
    for (interactive, expected) in [
        (None, "true"),
        (Some(json!(true)), "true"),
        (Some(json!(false)), "false"),
    ] {
        let mut f = fixture();
        install(&f);
        admit(&f, plan(&["magic-context"], interactive))
            .await
            .unwrap();
        assert_eq!(marker(&f).as_deref(), Some(expected));
        f.host.answer(&f.host.only(), "done", None);
        let key = owner().session_ref().unwrap();
        f.observe(&key).await;
        let before = marker(&f);
        let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
        {
            let mut sessions = f.host.sessions.lock().unwrap();
            let session = sessions.values_mut().next().unwrap();
            let mut message: Value = serde_json::from_str(&session.rows[0]).unwrap();
            message["parts"][0]["text"] = json!("a real native edit starts another lineage");
            session.rows[0] = message.to_string();
        }
        f.observe(&key).await;
        assert_ne!(f.runner.session(&key).unwrap().unwrap().lineage, lineage);
        assert_eq!(
            marker(&f),
            before,
            "lineage replacement changed the authorization marker"
        );
        f.restart();
        f.runner.recover().await.unwrap();
        assert_eq!(
            marker(&f),
            before,
            "restart recovery changed the authorization marker"
        );
        let answer = f
            .call(&owner(), ops::SESSION_USER_COMMAND, invoke("policy"))
            .await;
        if expected == "false" {
            assert_eq!(answer.unwrap_err().code, errors::NO_PERSON);
        } else {
            assert_eq!(answer.unwrap()["reply"]["state"], "done");
        }
    }
    assert!(!GROUPS.contains(&groups::ADOPT));
}

#[tokio::test]
async fn user_command_missing_policy_refuses_before_and_after_recovery_without_writing_invocations()
{
    let mut f = fixture();
    install(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    f.host.answer(&f.host.only(), "done", None);
    f.observe(&owner().session_ref().unwrap()).await;
    f.store
        .with_conn(|conn| {
            conn.execute(
                "DELETE FROM harness_runner_user_command WHERE invocation_id=''",
                [],
            )
        })
        .unwrap();
    for restart in [false, true] {
        if restart {
            f.restart();
            f.runner.recover().await.unwrap();
        }
        for (method, request) in [
            (ops::SESSION_USER_COMMAND, invoke("no-policy")),
            (ops::SESSION_USER_COMMAND_STATUS, status(&json!("no-key"))),
        ] {
            let error = f.call(&owner(), method, request).await.unwrap_err();
            assert_eq!(error.code, "user_command_state_missing");
        }
        assert!(marker(&f).is_none());
        assert!(invocations(&f).is_empty());
        let rows: Vec<Value> = f
            .runner
            .store
            .snapshot(&owner().session_ref().unwrap(), |tx| tx.user_commands())
            .unwrap();
        assert!(rows.is_empty());
    }
}

#[tokio::test]
async fn user_command_fresh_admission_after_delete_writes_the_new_plan_policy() {
    let f = fixture();
    install(&f);
    admit(&f, plan(&["magic-context"], Some(json!(false))))
        .await
        .unwrap();
    assert_eq!(marker(&f).as_deref(), Some("false"));
    f.call(&owner(), DELETE_EXTENSION, json!({})).await.unwrap();
    assert!(marker(&f).is_none());
    let mut next = send("new lifetime", "new-admission");
    next["plan"] = plan(&["magic-context"], Some(json!(true)));
    f.call(&owner(), ops::SESSION_SEND, next).await.unwrap();
    assert_eq!(marker(&f).as_deref(), Some("true"));
    assert_eq!(
        f.call(&owner(), ops::SESSION_USER_COMMAND, invoke("new-policy"))
            .await
            .unwrap()["reply"]["state"],
        "done"
    );
}

#[test]
fn user_command_namespace_refuses_a_newer_schema() {
    let f = fixture();
    let migrations = [
        cortexkit_store::Migration {
            version: 1,
            statements: store::user_commands::MIGRATIONS[0].statements,
        },
        cortexkit_store::Migration {
            version: 2,
            statements: "SELECT 1;",
        },
    ];
    f.store
        .migrate(store::user_commands::NAMESPACE, &migrations)
        .unwrap();
    let error = match store::Store::open(f.store.clone()) {
        Ok(_) => panic!("a newer user-command namespace must refuse"),
        Err(error) => error,
    };
    assert!(error
        .to_string()
        .contains("runner user command schema ahead"));
}
