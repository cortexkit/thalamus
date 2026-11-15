use super::{plan, Rig, PNG};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use serde_json::{json, Value};
use std::sync::Arc;

const ORIGINAL: &str = "SCREENSHOT_ORIGINAL_TEXT";
const SUMMARY: &str = "SCREENSHOT_SUMMARIZED_TEXT";
// A 1x1 GIF, distinct from the PNG so keeping the wrong attachment is observable.
const GIF: &str = "R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7";

#[derive(Clone, Copy)]
enum Replacement {
    OutputAndNoImages,
    NoImages,
    Output,
    OutputAndOneImage,
}

fn result_in(request: &Value, call_id: &str) -> Value {
    let results: Vec<_> = request["body"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .filter(|item| item["type"] == "tool_result" && item["tool_use_id"] == call_id)
        .cloned()
        .collect();
    assert_eq!(results.len(), 1, "tool result for {call_id}: {request}");
    assert_ne!(results[0]["is_error"], true, "{results:?}");
    results[0]["content"].clone()
}

fn latest_request(rig: &Rig, prompt: &str) -> Value {
    rig.captures()
        .into_iter()
        .rfind(|request| request["body"]["messages"].to_string().contains(prompt))
        .unwrap_or_else(|| panic!("the model received no request for {prompt}"))
}

fn image(mime: &str, data: &str) -> Value {
    json!({"type": "image", "source": {"type": "base64", "media_type": mime, "data": data}})
}

async fn check_view(label: &str, replacement: Replacement, below_marker: bool) {
    let mc = Arc::new(super::super::test_providers::Mc::default());
    // The Anthropic Messages stand-in keeps a tool's text and images in the same
    // tool_result block, so assertions can name the call instead of searching all media.
    let rig = Rig::start_full(label, Some(mc), Default::default(), true, None).await;
    let binding = rig.binding("ses_toolresultview");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let model = json!({"provider": "claude", "model": "gpt-5.5"});
    if below_marker {
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "First turn before the screenshot.", "send_id": "view-0",
                    "model": model, "plan": managed}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let two_images = matches!(replacement, Replacement::OutputAndOneImage);
    let mut content = vec![
        json!({"type": "text", "text": ORIGINAL}),
        json!({"type": "image", "data": PNG, "mimeType": "image/png"}),
    ];
    if two_images {
        content.push(json!({"type": "image", "data": GIF, "mimeType": "image/gif"}));
    }
    rig.provider
        .tool_replies
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), json!({"content": content}));
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "CALL_TOOL:bash, then answer about the screenshot.", "send_id": "view-1",
                "model": model, "plan": managed}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let page = rig
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let entries = page["entries"].as_array().unwrap();
    let (entry, part) = entries
        .iter()
        .find_map(|entry| {
            let part = entry["parts"]
                .as_array()?
                .iter()
                .find(|part| part["output"] == ORIGINAL)?;
            Some((entry, part))
        })
        .unwrap_or_else(|| panic!("no screenshot tool part: {page}"));
    let tag = part["tag"].as_u64().unwrap();
    let numbered = |text: &str| format!("\u{a7}{tag}\u{a7} {text}");
    let attachments = part["attachments"].as_array().unwrap();
    // The entry codec numbers media by its original content-item index, including
    // the text item at index 0; attachment ids are not a separate zero-based sequence.
    let ids: Vec<_> = attachments
        .iter()
        .map(|attachment| attachment["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        if two_images {
            vec!["1", "2"]
        } else {
            vec!["1"]
        }
    );
    let mut original = vec![
        json!({"type": "text", "text": numbered(ORIGINAL)}),
        image("image/png", PNG),
    ];
    if two_images {
        original.push(image("image/gif", GIF));
    }
    let request = latest_request(&rig, "CALL_TOOL:bash, then answer about the screenshot.");
    let calls: Vec<_> = request["body"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .filter(|item| item["type"] == "tool_use" && item["name"] == "bash")
        .collect();
    assert_eq!(calls.len(), 1, "expected one screenshot call: {request}");
    let call_id = calls[0]["id"].as_str().unwrap();
    assert_eq!(
        result_in(&request, call_id),
        json!(original),
        "the unedited tool result must really carry text and media"
    );

    let replace = |field: &str, value: Value| EditOp::Replace {
        mid: entry["mid"].as_str().unwrap().into(),
        part: part["id"].as_str().unwrap().into(),
        field: field.into(),
        value,
        expect: part["digest"].as_str().unwrap().into(),
    };
    // Replaced output is final text: the provider writes the part's own number
    // into the replacement value, and the runner must send those bytes verbatim.
    let replacement_value = numbered(SUMMARY);
    let mut ops = Vec::new();
    if !matches!(replacement, Replacement::NoImages) {
        ops.push(replace("output", json!(replacement_value)));
    }
    if !matches!(replacement, Replacement::Output) {
        let keep = if two_images { vec![ids[1]] } else { vec![] };
        ops.push(replace("attachments", json!(keep)));
    }
    let through = if below_marker {
        assert!(entry["ordinal"].as_u64().unwrap() > 2, "{entry}");
        let through = entries.iter().find(|entry| entry["ordinal"] == 2).unwrap()["mid"]
            .as_str()
            .unwrap()
            .to_owned();
        ops.push(EditOp::Insert {
            at: InsertAt::Start,
            message: InsertedMessage::new(
                "head",
                Role::User,
                vec!["SUMMARY_MARKER of the first turn.".into()],
            ),
        });
        ops.push(EditOp::Cut {
            through: through.clone(),
        });
        Some(through)
    } else {
        None
    };
    let view = View::seal(1, ops.into_iter().map(|op| Edit::new(1, op)).collect());
    let applied = rig
        .call(&provider, "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(applied["answer"], "accepted", "{applied}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "VIEW_BEFORE_MARKER: answer with the edited screenshot.",
                "send_id": "view-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let expected = match replacement {
        Replacement::NoImages => json!([{"type": "text", "text": numbered(ORIGINAL)}]),
        Replacement::OutputAndOneImage => json!([
            {"type": "text", "text": replacement_value},
            image("image/gif", GIF)
        ]),
        Replacement::OutputAndNoImages => json!(replacement_value),
        Replacement::Output => json!([
            {"type": "text", "text": replacement_value},
            image("image/png", PNG)
        ]),
    };
    assert_eq!(
        result_in(&latest_request(&rig, "VIEW_BEFORE_MARKER"), call_id),
        expected
    );

    if let Some(through) = through {
        let reference = binding.session_ref().unwrap();
        let session = rig.runner.session(&reference).unwrap().unwrap();
        let host = rig.runner.host_for(&session).unwrap().clone();
        let handle = session.host.clone().unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let rows = host.transcript(&session.key, &handle.id).await.unwrap();
            if let Some(at) = rows
                .iter()
                .rposition(|row| row["type"] == "compaction" && row["status"] == "completed")
            {
                assert_eq!(
                    rows[at]["metadata"]["cortexkit_checkpoint"]["through"],
                    through
                );
                assert!(
                    rows[..at].iter().any(|row| row["id"] == entry["mid"]),
                    "the kept tool row is not below the marker: {rows:?}"
                );
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no completed compaction marker: {rows:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
        // OpenCode now loads only the marker and newer rows, so the request no longer
        // holds the tool result. The plugin puts it back from the copy the module keeps
        // of each row below the marker, and must apply both edits to that copy too.
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "VIEW_AFTER_MARKER: answer with the restored screenshot.",
                    "send_id": "view-3"}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        assert_eq!(
            result_in(&latest_request(&rig, "VIEW_AFTER_MARKER"), call_id),
            expected
        );
    }
    rig.running.shutdown().await;
}

/// A view can summarize a screenshot's text and leave its image out. The output
/// replacement must not make the following attachments replacement stale.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_result_view_replaces_output_then_removes_attachments() {
    check_view(
        "real-oc2-view-output-images",
        Replacement::OutputAndNoImages,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_result_view_removes_attachments_only() {
    check_view("real-oc2-view-images", Replacement::NoImages, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_result_view_replaces_output_only() {
    // A newly applied view replaces only text: the stored image must stay.
    check_view("real-oc2-view-output", Replacement::Output, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_result_view_replaces_output_then_keeps_one_attachment() {
    check_view(
        "real-oc2-view-keep-image",
        Replacement::OutputAndOneImage,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_result_view_restores_both_edits_below_a_marker() {
    check_view("real-oc2-view-marker", Replacement::OutputAndNoImages, true).await;
}
