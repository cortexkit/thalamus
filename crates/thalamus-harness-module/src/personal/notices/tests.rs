use super::*;
use std::{fs, path::Path};

fn incoming(key: &str, deadline: Option<i64>) -> Incoming {
    let mut body = json!({"send_id":key,"notice":true,"prompt":"Command finished.","delivery":["steer","idle_start"],"dedupe_key":"command"});
    if let Some(deadline) = deadline {
        body["expires_at_ms"] = json!(deadline);
    }
    send_params(body).unwrap()
}

#[test]
fn personal_notice_waits_without_a_window_and_expires_before_handover() {
    let root = crate::tests::module_data_dir();
    let (store, _, high_water) = crate::personal::open_store_for_test(root.path()).unwrap();
    let at = now();
    let body = incoming("new", Some(at + 10));
    let missing = db::accept(&store, "chat", "aft", body, at).err().unwrap();
    assert_eq!(missing.code, "personal_chat_not_found");
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO personal_app_chat(session,harness,last_used_ms,temporary)
        VALUES('chat','opencode2',1,0)",
                [],
            )
        })
        .unwrap();
    let first = db::accept(&store, "chat", "aft", incoming("new", Some(at + 10)), at)
        .unwrap()
        .row;
    assert_eq!(first.answer(at)["state"], "pending");
    assert_eq!(
        db::chats(&store, at).unwrap(),
        [("chat".into(), "opencode2".into())]
    );
    assert!(db::chats(&store, at + 10).unwrap().is_empty());
    assert_eq!(
        db::status(&store, "chat", "aft", "new").unwrap().unwrap(),
        json!({"state":"not_delivered","reason":"expired"})
    );
    assert!(!db::hand(&store, first.receipt, "window", None, None).unwrap());
    high_water.close().unwrap();
}

#[test]
fn personal_notice_dedupe_retract_and_retention_only_retire_their_own_records() {
    let root = crate::tests::module_data_dir();
    let (store, _, high_water) = crate::personal::open_store_for_test(root.path()).unwrap();
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO personal_app_chat(session,harness,last_used_ms,temporary)
        VALUES('chat','opencode2',1,0)",
                [],
            )
        })
        .unwrap();
    let at = now();
    let accept = |key| {
        db::accept(&store, "chat", "aft", incoming(key, None), at)
            .unwrap()
            .row
    };
    let status = |key| db::status(&store, "chat", "aft", key).unwrap().unwrap();
    let first = accept("first");
    let second = accept("second");
    assert_eq!(status("first"), json!({"state":"superseded"}));
    assert_ne!(first.message_id, second.message_id);
    assert!(db::hand(&store, second.receipt, "window", None, None).unwrap());
    let third = accept("third");
    assert_eq!(status("second")["state"], "pending");
    assert_eq!(
        db::retract(&store, "chat", "other", &third.message_id).unwrap(),
        None
    );
    assert_eq!(
        db::retract(&store, "chat", "aft", &third.message_id).unwrap(),
        Some("retracted")
    );
    assert_eq!(
        status("third"),
        json!({"state":"not_delivered","reason":"retracted"})
    );
    db::delivered(&store, second.receipt, &second.message_id).unwrap();
    db::accept(&store, "chat", "aft", incoming("expired", Some(0)), at).unwrap();
    assert_eq!(status("expired")["reason"], "expired");
    store
        .with_conn_fenced(|tx| tx.execute("UPDATE personal_notice SET ended_at_ms=0", []))
        .unwrap();
    let delivered = json!({"state":"delivered","delivered":{"as":"step","ref":second.message_id}});
    assert_eq!(status("second"), delivered);
    db::chats(&store, now()).unwrap();
    for ended in ["first", "third", "expired"] {
        assert!(
            db::status(&store, "chat", "aft", ended).unwrap().is_none(),
            "{ended} was not pruned"
        );
    }
    assert_eq!(accept("second").answer(now()), delivered);
    assert_eq!(accept("waiting").answer(now())["state"], "pending");
    store
        .with_conn_fenced(|tx| tx.execute("DELETE FROM personal_app_chat WHERE session='chat'", []))
        .unwrap();
    assert!(db::status(&store, "chat", "aft", "second")
        .unwrap()
        .is_none());
    assert_eq!(
        status("waiting"),
        json!({"state":"not_delivered","reason":"gone"})
    );
    high_water.close().unwrap();
}

#[test]
fn personal_notice_pi_only_the_handed_window_can_report_its_close() {
    let root = crate::tests::module_data_dir();
    let (store, _, high_water) = crate::personal::open_store_for_test(root.path()).unwrap();
    store.with_conn_fenced(|tx| tx.execute(
        "INSERT INTO personal_app_chat(session,harness,last_used_ms,temporary) VALUES('chat','pi',1,0)", [],
    )).unwrap();
    let at = now();
    let row = db::accept(&store, "chat", "aft", incoming("two", None), at)
        .unwrap()
        .row;
    assert!(db::hand(&store, row.receipt, "first", Some(17), None).unwrap());
    assert!(!db::hand(&store, row.receipt, "next", Some(34), None).unwrap());
    db::window_closed(&store, "chat", "next").unwrap();
    assert!(!db::waiting(&store, "chat").unwrap()[0].window_closed);
    db::window_closed(&store, "chat", "first").unwrap();
    assert!(db::waiting(&store, "chat").unwrap()[0].window_closed);
    assert_eq!(
        db::retract(&store, "chat", "aft", &row.message_id).unwrap(),
        Some("already_started")
    );
    db::pi_observed(&store, "chat", &row.message_id, "pi-entry").unwrap();
    assert_eq!(
        db::status(&store, "chat", "aft", "two").unwrap().unwrap()["delivered"]["ref"],
        "pi-entry"
    );
    high_water.close().unwrap();
}

#[test]
fn personal_notice_replays_the_pinned_app_messages() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/own-notices-v1");
    for line in fs::read_to_string(dir.join("SHA256SUMS")).unwrap().lines() {
        let (expected, path) = line.split_once("  ").unwrap();
        let bytes = fs::read(dir.join(path)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{path}");
    }
    let load =
        |name: &str| serde_json::from_slice::<Value>(&fs::read(dir.join(name)).unwrap()).unwrap();
    let handover = Handover {
        session_id: "ses_example",
        message_id: "msg_3e990ad24de64cddba8560408941b960",
        text: "The command finished.\n",
        label: Some("Notice from Code Tools"),
        source: "aft",
        start: true,
    };
    assert_eq!(
        json!({"method":HANDOVER,"params":handover}),
        load("notice.request.json")
    );
    for (name, answer) in [
        ("in", Answer::In),
        ("handed", Answer::Handed),
        ("later", Answer::Later),
        ("gone", Answer::Gone),
    ] {
        let body = load(&format!("{name}.reply.json"));
        assert_eq!(
            serde_json::from_value::<Answer>(body.clone()).unwrap(),
            answer
        );
        assert_eq!(json!(answer), body);
    }
}
