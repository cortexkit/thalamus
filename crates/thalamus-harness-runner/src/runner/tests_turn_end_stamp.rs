use super::{
    stand_in::{fixture, owner, Fixture},
    tests::{send, worker_plan},
    tests_reply_method::wire,
    *,
};

pub(super) fn sample(name: &str, body: &Value) {
    let Some(dir) = std::env::var_os("THALAMUS_TURN_END_STAMP_SAMPLES") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join(name),
        format!("{}\n", serde_json::to_string_pretty(body).unwrap()),
    )
    .unwrap();
}

async fn served(f: &Fixture, method: &str, params: Value) -> Value {
    serde_json::from_str(&wire(f, &owner(), method, params).await).unwrap()
}

async fn replay(f: &Fixture) -> Vec<Value> {
    let mut sub = f
        .runner
        .subscribe(&owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    f.runner.poll(&mut sub).unwrap()
}

#[tokio::test]
async fn turn_end_stamp_write_off_and_serve_after_restart() {
    for (name, plan, expected) in [
        ("word", Some(json!("sent")), Some(json!("sent"))),
        ("null", Some(Value::Null), Some(Value::Null)),
        ("absent", None, None),
    ] {
        let mut f = fixture();
        f.host
            .in_place
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        let mut params = send("Please send it.", "start");
        if let Some(word) = plan {
            let mut plan = worker_plan();
            plan["reply_method"] = json!("say");
            if !word.is_null() {
                plan["turn_end_word"] = word;
            }
            params["plan"] = plan;
        }
        let describe = wire(&f, &binding, "role.describe", json!({})).await;
        f.call(&binding, "session.send", params).await.unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        f.host.answer(&f.host.only(), "It's ready.\nsent");
        f.observe(&reference).await;

        let plain = wire(&f, &binding, "session.read", json!({})).await;
        let display = json!({"form":"display"});
        let head = served(&f, "session.head", json!({})).await;
        assert!(head.get("plan_reply").is_none());
        let off = served(&f, "session.history", display.clone()).await;
        assert!(!off.to_string().contains("turn_end_word"));
        let refusal = f
            .call(
                &binding,
                "session.read",
                json!({"include_turn_end_word":true}),
            )
            .await
            .unwrap_err();
        assert_eq!(
            refusal.detail,
            Some(json!({"field":"include_turn_end_word"}))
        );
        assert!(replay(&f)
            .await
            .iter()
            .all(|frame| frame["event"].get("turn_end_word").is_none()));

        f.restart();
        f.runner.set_turn_end_stamps(true);
        assert_eq!(
            wire(&f, &binding, "role.describe", json!({})).await,
            describe
        );
        assert_eq!(wire(&f, &binding, "session.read", json!({})).await, plain);
        let opt_in = json!({"include_turn_end_word":true});
        let page = served(&f, "session.read", opt_in.clone()).await;
        let rows = page["messages"].as_array().unwrap();
        assert_eq!(rows.len(), 2, "{page}");
        assert!(rows[0].get("turn_end_word").is_none());
        assert_eq!(rows[1].get("turn_end_word"), expected.as_ref());
        let shown = served(&f, "session.history", display).await;
        assert_eq!(
            shown["messages"][1]["row"].get("turn_end_word"),
            expected.as_ref()
        );
        let head = served(&f, "session.head", json!({})).await;
        assert_eq!(head["plan_reply"].get("turn_end_word"), expected.as_ref());
        assert_eq!(head.get("plan_reply").is_some(), expected.is_some());
        let frames = replay(&f).await;
        let start = &frames
            .iter()
            .find(|frame| frame["event"]["type"] == "run_started")
            .unwrap()["event"];
        assert_eq!(start.get("turn_end_word"), expected.as_ref());
        cortexkit_role_llm_runner::live::LiveEvent::decode_strict(start).unwrap();
        sample(
            &format!("{name}.json"),
            &json!({
                "read": {"request":opt_in,"answer":page},
                "display": shown, "head": head, "run_started": start,
                "read_without_opt_in": serde_json::from_str::<Value>(&plain).unwrap(),
            }),
        );
    }
}

#[tokio::test]
async fn turn_end_stamp_older_replies_never_borrow_todays_plan() {
    let f = fixture();
    f.runner.set_turn_end_stamps(true);
    f.host
        .in_place
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let mut params = send("Please send it.", "start");
    params["plan"] = worker_plan();
    params["plan"]["turn_end_word"] = json!("sent");
    f.call(&binding, "session.send", params).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "Done.");
    f.observe(&reference).await;

    for stamp in [None, Some(json!({"start":" leading space"}))] {
        f.runner.store.write(&reference, |tx| {
            tx.tx.execute("UPDATE harness_runner_run SET summary=json_remove(summary,'$.turn_end_stamp') WHERE session_ref=?1", [&reference])?;
            if let Some(stamp) = &stamp {
                tx.tx.execute("UPDATE harness_runner_run SET summary=json_set(summary,'$.turn_end_stamp',json(?2)) WHERE session_ref=?1", rusqlite::params![reference, stamp.to_string()])?;
            }
            Ok(())
        }).unwrap();
        let head = served(&f, "session.head", json!({})).await;
        assert_eq!(head["plan_reply"]["turn_end_word"], "sent");
        let page = served(&f, "session.read", json!({"include_turn_end_word":true})).await;
        assert!(page["messages"][1].is_object(), "{page}");
        assert!(page["messages"][1].get("turn_end_word").is_none(), "{page}");
    }
}
