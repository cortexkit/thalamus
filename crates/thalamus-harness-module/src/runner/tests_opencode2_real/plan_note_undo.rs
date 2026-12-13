use super::*;
use crate::runner::Binding;

const ORIGINAL: &str = "Display tags when you mention a project.";
const DROP: &str = "Display tags no longer applies.";
const RESTORE: &str = "Display tags applies again.";
const REMOVAL_PROMPT: &str = "First request after generation 310.";
const CORRECTION_PROMPT: &str = "First request after generation 311.";
pub(super) const LABEL: &str = "plan-note-undo";

async fn refresh(rig: &Rig, binding: &Binding, case: &str, params: Value) -> Value {
    recorded(
        rig,
        binding,
        "session.refresh",
        &format!("{case}.refresh"),
        params,
    )
    .await
}

/// Calls `method` and, when `THALAMUS_STEP_RECORDS_DIR` is set, writes its params and
/// reply body as `{file}.params.json` and `{file}.reply.json`, so readers of these
/// replies can be checked against real bytes.
async fn recorded(rig: &Rig, binding: &Binding, method: &str, file: &str, params: Value) -> Value {
    let params = params.to_string();
    let body = format!(r#"{{"method":"{method}","params":{params}}}"#);
    let reply = rig.runner.dispatch(binding, body.as_bytes()).await.unwrap();
    if let Some(out) = std::env::var_os("THALAMUS_STEP_RECORDS_DIR") {
        let out = std::path::Path::new(&out).join(LABEL);
        std::fs::create_dir_all(&out).unwrap();
        std::fs::write(out.join(format!("{file}.params.json")), &params).unwrap();
        std::fs::write(
            out.join(format!("{file}.reply.json")),
            crate::runner::runner_reply_body(&reply).unwrap(),
        )
        .unwrap();
    }
    serde_json::from_str(&reply).unwrap()
}

/// The bytes through the last history message, before the array's closing bracket.
/// JSON framing and fields after the messages cannot be a literal append prefix.
fn history_prefix(body: &str) -> &str {
    #[derive(serde::Deserialize)]
    struct Request<'a> {
        #[serde(borrow)]
        messages: &'a serde_json::value::RawValue,
    }
    let messages = serde_json::from_str::<Request<'_>>(body)
        .unwrap()
        .messages
        .get();
    let start = messages.as_ptr() as usize - body.as_ptr() as usize;
    assert!(messages.starts_with('[') && messages.ends_with(']'));
    &body[..start + messages.len() - 1]
}

/// OpenCode moves a breakpoint to the latest message on every request. Ignore just
/// that metadata without reserializing any of the prompt bytes on either side.
fn without_cache_control(mut body: &str) -> String {
    let marker = r#","cache_control":"#;
    let mut kept = String::new();
    while let Some(at) = body.find(marker) {
        kept.push_str(&body[..at]);
        let mut value = serde_json::Deserializer::from_str(&body[at + marker.len()..])
            .into_iter::<&serde_json::value::RawValue>();
        let _ = value.next().unwrap().unwrap();
        body = &body[at + marker.len() + value.byte_offset()..];
    }
    kept.push_str(body);
    kept
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plan_note_undo_preserves_the_request_prefix() {
    let rig = Rig::start_claude(LABEL).await;
    let binding = rig.binding("ses_plan_note_undo");
    let plan = plan(&["aft", "prefrontal-core"]);
    let set_system = |text: &str| {
        rig.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), text.into());
    };
    set_system(ORIGINAL);
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "Initial request.", "send_id": "initial",
        "model": {"provider": "claude", "model": "claude-opus-5-5"}, "plan": plan}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");

    set_system("Use the ordinary project name.");
    let changed = without_tool(plan.clone(), "bash");
    let reply = refresh(
        &rig,
        &binding,
        "plain",
        json!({"generation": 310,
        "policy": "notes_until_rebuild", "plan": changed, "system_note": DROP}),
    )
    .await;
    assert_eq!(reply["accepted_generation"], 310, "{reply}");
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    let after_drop = rig
        .turn(
            &binding,
            json!({"prompt": REMOVAL_PROMPT, "send_id": "drop"}),
        )
        .await;
    assert_eq!(after_drop["state"], "completed", "{after_drop}");

    set_system(ORIGINAL);
    let reply = refresh(
        &rig,
        &binding,
        "superseded",
        json!({"generation": 311,
        "policy": "notes_until_rebuild", "plan": plan, "system_note": RESTORE}),
    )
    .await;
    assert_eq!(reply["accepted_generation"], 311, "{reply}");
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    let after_restore = rig
        .turn(
            &binding,
            json!({"prompt": CORRECTION_PROMPT, "send_id": "restore"}),
        )
        .await;
    assert_eq!(after_restore["state"], "completed", "{after_restore}");

    let requests = claude_requests(&rig);
    let [initial, removed, restored] = requests.as_slice() else {
        panic!("expected one request per run: {requests:?}")
    };
    assert_eq!(
        holding(removed, DROP),
        [holding(removed, REMOVAL_PROMPT)[0] + 1]
    );
    assert_eq!(holding(restored, DROP), holding(removed, DROP));
    assert_eq!(
        holding(restored, RESTORE),
        [holding(restored, CORRECTION_PROMPT)[0] + 1]
    );
    assert_eq!(
        restored["messages"][holding(restored, RESTORE)[0]]["role"],
        "system"
    );
    assert!(restored
        .to_string()
        .contains("Tool \\\"bash\\\" is now available."));
    assert_eq!(restored["system"], initial["system"]);
    assert_eq!(restored["tools"], initial["tools"]);
    let raw: Vec<String> = rig
        .captures()
        .into_iter()
        .filter(|capture| capture["path"].as_str().unwrap().ends_with("/messages"))
        .map(|capture| without_cache_control(capture["raw_body"].as_str().unwrap()))
        .collect();
    let prefix = history_prefix(&raw[1]);
    if !raw[2].starts_with(prefix) {
        let index = prefix
            .bytes()
            .zip(raw[2].bytes())
            .take_while(|(a, b)| a == b)
            .count();
        let excerpt = |body: &str| {
            String::from_utf8_lossy(
                &body.as_bytes()[index.saturating_sub(24)..body.len().min(index + 90)],
            )
            .into_owned()
        };
        panic!("the correction changed the previous request's raw prefix at byte {index}: before {:?}, after {:?}", excerpt(prefix), excerpt(&raw[2]));
    }

    // Notes are runner records, never stored messages: the history holds the prompts
    // and replies only, with no note between them.
    let history = recorded(
        &rig,
        &binding,
        "session.read",
        "superseded.read",
        json!({"from_ordinal": 0}),
    )
    .await;
    assert!(!history.to_string().contains(DROP), "{history}");
    assert!(!history.to_string().contains(RESTORE), "{history}");
    let baseline = recorded(
        &rig,
        &binding,
        "session.baseline",
        "superseded.baseline",
        json!({}),
    )
    .await;
    assert_eq!(baseline["baseline"]["applied_generation"], 0, "{baseline}");
    assert_eq!(
        baseline["baseline"]["pending"]["generation"], 311,
        "{baseline}"
    );
    rig.call(
        &binding,
        "session.flush_prefix",
        json!({"send_id": "reconcile"}),
    )
    .await;
    let flushed = rig
        .turn(
            &binding,
            json!({"prompt": "After reconciliation.", "send_id": "flushed"}),
        )
        .await;
    assert_eq!(flushed["state"], "completed", "{flushed}");
    let requests = claude_requests(&rig);
    let last = requests.last().unwrap();
    assert!(holding(last, DROP).is_empty());
    assert!(holding(last, RESTORE).is_empty());
    let baseline = recorded(
        &rig,
        &binding,
        "session.baseline",
        "reconciled.baseline",
        json!({}),
    )
    .await;
    assert_eq!(
        baseline["baseline"]["applied_generation"], 311,
        "{baseline}"
    );
    rig.running.shutdown().await;
}
