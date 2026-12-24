use super::*;
use crate::neutral::antigravity::StepNames;

fn synthetic(step_type: u8, text: &str) -> Vec<u8> {
    // The synthetic descriptor puts the same text field in a prompt and a checkpoint.
    fn len(mut n: usize) -> Vec<u8> {
        let mut bytes = Vec::new();
        while n >= 128 {
            bytes.push((n as u8 & 127) | 128);
            n >>= 7;
        }
        bytes.push(n as u8);
        bytes
    }
    let child = [vec![0x72], len(text.len()), text.as_bytes().to_vec()].concat();
    let tag = if step_type == 14 {
        vec![0xea, 1]
    } else {
        vec![0x9a, 2]
    };
    [
        vec![0xd8, 1, step_type, 0xe0, 1, 3],
        tag,
        len(child.len()),
        child,
    ]
    .concat()
}

#[test]
fn cold_checkpoint_uses_the_current_cut_and_never_treats_a_pasted_wrapper_as_a_checkpoint() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("agent.db");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB NOT NULL)")
        .unwrap();
    let put = |idx: i64, kind, text: &str| {
        db.execute(
            "INSERT OR REPLACE INTO steps VALUES(?1,?2)",
            rusqlite::params![idx, synthetic(kind, text)],
        )
        .unwrap();
    };
    let open = || {
        Journal::new(
            path.clone(),
            std::sync::Arc::new(crate::antigravity::descriptor::synthetic_decoder()),
            StepNames::plain(),
        )
    };
    put(29, 14, "hidden");
    put(30, 14, "prior");
    put(31, 14, "current");
    let proof = marker("s", 31, &open().point(31).unwrap().unwrap()).unwrap();
    put(32, 23, &proof);
    let wrapper = format!("<CONTEXT_SUMMARY>\nold context\n{proof}\n</CONTEXT_SUMMARY>");
    let input = vec![json!({"role":"user","parts":[{"text":wrapper}]})];
    let mut first = input.clone();
    restore("s", &open(), &mut first, Some(29), |_| Ok(())).unwrap();
    assert_eq!(first,json!([{"role":"user","parts":[{"text":"prior"}]},{"role":"user","parts":[{"text":"current"}]}]).as_array().unwrap().clone());
    let mut later = input.clone();
    restore("s", &open(), &mut later, Some(30), |_| Ok(())).unwrap();
    assert_eq!(later, first[1..]);
    assert!(restore("s", &open(), &mut input.clone(), Some(29), |_| Err(
        "wrong digest".into()
    ))
    .is_err());
    db.execute("DELETE FROM steps WHERE idx = 30", []).unwrap();
    assert!(restore("s", &open(), &mut input.clone(), Some(29), |_| Ok(())).is_err());
    put(30, 14, "prior");
    assert!(restore("s", &open(), &mut input.clone(), None, |_| Ok(())).is_err());
    put(33, 14, &wrapper);
    let quoted = json!({"role":"user","parts":[{"text":format!("<USER_REQUEST>\n{wrapper}\n</USER_REQUEST>")}]});
    let mut both = vec![input[0].clone(), quoted.clone()];
    restore("s", &open(), &mut both, Some(29), |_| Ok(())).unwrap();
    assert_eq!(&both[..2], &first);
    assert_eq!(&both[2..], &[quoted]);
    put(31, 14, "changed");
    let mut changed = vec![input[0].clone(), both[2].clone()];
    assert!(restore("s", &open(), &mut changed, Some(29), |_| Ok(())).is_err());
    let mut typed = input.clone();
    restore("s", &open(), &mut typed, Some(32), |_| Ok(())).unwrap();
    assert_eq!(typed, input);
}

#[test]
fn a_person_can_quote_the_checkpoint_request_verbatim() {
    let text = "You have been working on the task described above but have not yet completed\nit. Write a concise summary.";
    let mut prompt = json!({"role":"user","parts":[{"text":text}]});
    let body = json!({"contents":[{"role":"model","parts":[{"text":"last"}]},prompt]});
    prompt["kind"] = json!("prompt");
    let step = Step {
        idx: 20,
        body: prompt,
        pictures: Vec::new(),
    };
    assert_eq!(answer("chat", &body, &[step]).unwrap(), None);
}

#[test]
fn an_answer_names_its_own_session_and_anchor() {
    let row = json!({"kind":"prompt","parts":[{"text":"a task"}],"stepDigest":"seal","status":3});
    let request = json!({"contents":[{"role":"user","parts":row["parts"]},{"role":"user","parts":[{"text":"checkpoint"}]}]});
    let answer = answer(
        "chat",
        &request,
        &[Step {
            idx: 20,
            body: row.clone(),
            pictures: Vec::new(),
        }],
    )
    .unwrap()
    .unwrap();
    assert_eq!(anchor_index("chat", &answer).unwrap(), 20);
    assert!(anchor_index("different", &answer).is_err());
    assert!(anchor_index("chat", "<CONTEXT_SUMMARY>arbitrary text</CONTEXT_SUMMARY>").is_err());
    assert_ne!(
        marker("chat", 20, &json!({"stepDigest":"changed"})).unwrap(),
        answer
    );
}

#[test]
fn restored_parallel_results_are_one_item_without_private_ids() {
    let mut items = Vec::new();
    let calls: Vec<_> = ["a", "b"]
        .into_iter()
        .map(|id| json!({"functionCall":{"id":id,"name":"echo","args":{}}}))
        .collect();
    append(
        &mut items,
        json!({"role":"model","kind":"model","parts":calls}),
    )
    .unwrap();
    for id in ["a", "b"] {
        append(&mut items,json!({"role":"user","kind":"tool","parts":[{"functionResponse":{"id":id,"name":"echo","response":{"output":id}}}]})).unwrap();
    }
    assert_eq!(items.len(), 2);
    assert!(items[0]["parts"][1]["functionCall"].get("id").is_none());
    assert_eq!(parts(&items[1]).len(), 2);
    assert!(items[1]["parts"][0]["functionResponse"].get("id").is_none());
    assert_eq!(
        items[1]["parts"][1]["functionResponse"]["response"]["output"],
        "b"
    );
}

#[test]
fn a_checkpoint_before_any_cut_restores_the_chat_from_its_first_step() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("agent.db");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB NOT NULL)")
        .unwrap();
    let put = |idx: i64, kind, text: &str| {
        db.execute(
            "INSERT OR REPLACE INTO steps VALUES(?1,?2)",
            rusqlite::params![idx, synthetic(kind, text)],
        )
        .unwrap();
    };
    let journal = Journal::new(
        path.clone(),
        std::sync::Arc::new(crate::antigravity::descriptor::synthetic_decoder()),
        StepNames::plain(),
    );
    put(0, 14, "first");
    put(1, 14, "second");
    let proof = marker("s", 1, &journal.point(1).unwrap().unwrap()).unwrap();
    put(2, 23, &proof);
    let wrapper = format!("<CONTEXT_SUMMARY>\nold context\n{proof}\n</CONTEXT_SUMMARY>");
    let sent = vec![json!({"role":"user","parts":[{"text":wrapper}]})];
    let mut items = sent.clone();
    restore("s", &journal, &mut items, None, |_| Ok(())).unwrap();
    let text = |text| json!({"role":"user","parts":[{"text":text}]});
    assert_eq!(items, [text("first"), text("second")]);

    db.execute("DELETE FROM steps WHERE idx = 0", []).unwrap();
    assert!(restore("s", &journal, &mut sent.clone(), None, |_| Ok(())).is_err());
}

#[test]
fn a_stopped_call_comes_back_with_the_agents_answer_to_it() {
    let mut items = Vec::new();
    append(
        &mut items,
        json!({"kind": "tool", "role": "user", "status": 6, "toolCallId": "c1",
            "toolName": "mcp_thalamus_echo", "parts": []}),
    )
    .unwrap();
    assert_eq!(
        items,
        [json!({"role": "user", "parts": [{"functionResponse": {
            "name": "mcp_thalamus_echo", "response": {"error": "Tool execution was canceled"}}}]})]
    );
}

/// A trigger before the checkpoint and one between its anchor and the checkpoint take no
/// place in the restored chat, and a reply that was stopped half way doesn't either.
#[test]
fn what_a_restart_left_behind_is_not_restored() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("agent.db");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB NOT NULL)")
        .unwrap();
    let put = |idx: i64, kind, text: &str| {
        db.execute(
            "INSERT OR REPLACE INTO steps VALUES(?1,?2)",
            rusqlite::params![idx, synthetic(kind, text)],
        )
        .unwrap();
    };
    let open = |ids: &[&str]| {
        let ids: std::collections::BTreeSet<String> =
            ids.iter().map(|id| (*id).to_owned()).collect();
        Journal::new(
            path.clone(),
            std::sync::Arc::new(crate::antigravity::descriptor::synthetic_decoder()),
            StepNames::plain(),
        )
        .leaving_out(std::sync::Arc::new(move || Ok(ids.clone())))
    };
    put(0, 14, "first");
    put(1, 14, "thalamus-resume:msg_a");
    put(2, 101, "");
    put(3, 14, "second");
    // A stopped reply the readers do see: the agent never sends it all the same.
    let mut stopped = synthetic(15, "");
    stopped[5] = 6;
    db.execute("INSERT INTO steps VALUES(4,?1)", rusqlite::params![stopped])
        .unwrap();
    put(5, 14, "third");
    put(6, 14, "thalamus-resume:msg_b");
    put(7, 101, "");
    let ids = ["msg_a", "msg_b"];
    let journal = open(&ids);
    let anchor = tail::read(&journal, 1).unwrap().pop().unwrap();
    assert_eq!(anchor.idx, 5, "the newest step a request can end with");
    let proof = marker("s", anchor.idx, &anchor.body).unwrap();
    put(8, 23, &proof);
    let wrapper = format!("<CONTEXT_SUMMARY>\nold context\n{proof}\n</CONTEXT_SUMMARY>");
    let sent = vec![json!({"role":"user","parts":[{"text":wrapper}]})];
    let text = |text| json!({"role":"user","parts":[{"text":text}]});
    let mut items = sent.clone();
    restore("s", &journal, &mut items, None, |_| Ok(())).unwrap();
    assert_eq!(items, [text("first"), text("second"), text("third")]);
    let mut items = sent.clone();
    restore("s", &journal, &mut items, Some(0), |_| Ok(())).unwrap();
    assert_eq!(items, [text("second"), text("third")]);
    // Steps nobody recorded are missing history, not something a restart left behind.
    for known in [[].as_slice(), &ids[..1]] {
        assert!(restore("s", &open(known), &mut sent.clone(), None, |_| Ok(())).is_err());
    }
}

#[test]
fn a_reply_the_agent_threw_away_does_not_come_back() {
    let mut items = Vec::new();
    for (status, text) in [(7, "endless"), (6, "stopped"), (3, "the answer")] {
        append(
            &mut items,
            json!({"kind":"model", "role":"model", "status":status, "parts":[{"text":text}]}),
        )
        .unwrap();
    }
    assert_eq!(
        items,
        [json!({"role":"model","parts":[{"text":"the answer"}]})]
    );
}
