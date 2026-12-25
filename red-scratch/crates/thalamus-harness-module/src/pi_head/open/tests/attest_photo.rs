use super::*;
use crate::runner::test_providers::{attach_to_runner, Mc};
use base64::{engine::general_purpose::STANDARD, Engine};

const WORDS: &str = "Here is a photo of the blue horizon.";
const APP_MESSAGE_ID: &str = "app-photo-attest-1";
const CITE: &str = "TOOL_TURN cite the photo message.";

fn wide_png() -> Vec<u8> {
    // The fixture already needs Python for its model server. Generate the PNG with
    // its standard library, so neither the test nor the recording needs a real photo.
    let image = Command::new("python3")
        .args([
            "-c",
            r#"
import struct
import sys
import zlib

def chunk(kind, data):
    return struct.pack('>I', len(data)) + kind + data + struct.pack('>I', zlib.crc32(kind + data))

width, height = 2400, 10
rows = b''.join(b'\0' + bytes((32, 96 + y * 8, 192)) * width for y in range(height))
sys.stdout.buffer.write(b'\x89PNG\r\n\x1a\n'
    + chunk(b'IHDR', struct.pack('>IIBBBBB', width, height, 8, 2, 0, 0, 0))
    + chunk(b'IDAT', zlib.compress(rows)) + chunk(b'IEND', b''))
"#,
        ])
        .output()
        .unwrap();
    assert!(image.status.success(), "PNG generation failed: {image:?}");
    image.stdout
}

async fn app_upload(runner: &crate::runner::Runner, app: &crate::runner::Binding) -> String {
    let bytes = wide_png();
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes);
    let begun = call_as(
        runner,
        app,
        "session.upload_begin",
        json!({"mime":"image/png", "bytes":bytes.len(), "sha256":sha256}),
    )
    .await
    .unwrap();
    let id = begun["upload_id"].as_str().expect("the upload id");
    call_as(
        runner,
        app,
        "session.upload_append",
        json!({"upload_id":id,"offset":0,"data":STANDARD.encode(bytes)}),
    )
    .await
    .unwrap();
    call_as(
        runner,
        app,
        "session.upload_commit",
        json!({"upload_id":id}),
    )
    .await
    .unwrap();
    id.to_owned()
}

fn record_replies(replies: &[(&str, &Value)]) {
    if let Some(out) = std::env::var_os("THALAMUS_PI_ATTEST_PHOTO_OUT") {
        std::fs::create_dir_all(&out).unwrap();
        for (name, reply) in replies {
            std::fs::write(
                Path::new(&out).join(format!("{name}.json")),
                format!("{}\n", serde_json::to_string_pretty(reply).unwrap()),
            )
            .unwrap();
        }
    }
}

/// Record a tag read of an app user's photo message using the number shown to the
/// model when it made a tool call. Pi's journal has a resize note; the read does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_tag_read_answers_an_app_photo_message() {
    let f = fixture();
    f.source.senders.store(true, Ordering::SeqCst);
    f.source.person.store(true, Ordering::SeqCst);
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let mut pi = start_real_pi(&f).await;
    let runner = &f.endpoint.runner;
    let core = head_binding(&pi.session, "prefrontal-core");
    let app = head_binding(&pi.session, PHONE_SENDER);
    let plan = with_person_sender(head_plan(true, false, true));
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap();
    core_turn(runner, &core, &mut pi, "first", "FIRST_TURN").await;

    let upload = app_upload(runner, &app).await;
    let mark = pi.events.len();
    let sent = went_out(
        runner,
        &app,
        &json!({"send_id": "attest-photo", "prompt": WORDS, "client_message_id": APP_MESSAGE_ID,
            "delivery": ["idle_start"], "content": [{"type": "upload", "upload_id": upload}]}),
    )
    .await;
    let status = run_end(runner, &core, &sent["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    wait(
        &mut pi.events,
        &pi.rx,
        |event| event["type"] == "agent_settled",
        "the app's photo turn",
        mark,
    );
    let journal = std::fs::read_to_string(session_file(pi.root.path())).unwrap();
    let entry = journal
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|entry| {
            entry["message"]["role"] == "user"
                && entry["message"]["content"][0]["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with(WORDS))
        })
        .expect("Pi journaled the app's photo message");
    let text = entry["message"]["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("[Image: original ") && text.contains(", displayed at "),
        "the journaled text has no Pi resize note: {text:?}"
    );
    let image_index = entry["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .position(|block| block["type"] == "image")
        .expect("Pi journaled the app's image");
    let mid = &entry["id"];

    core_turn(runner, &core, &mut pi, "cite", CITE).await;
    let reference = core.session_ref().unwrap();
    let call_key: String = f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT call_key FROM harness_runner_tool_call WHERE session_ref=?1",
                [&reference],
                |row| row.get(0),
            )
        })
        .expect("the model's citing tool call");

    let mut provider = head_binding(&pi.session, "magic-context");
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".into(),
        "v1".into(),
    )]));
    let numbered = call_as(
        runner,
        &provider,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await
    .unwrap();
    let numbered_entry = numbered["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == *mid)
        .expect("the photo entry was numbered");
    let parts = numbered_entry["parts"].as_array().unwrap();
    let tag_for = |part: &str| {
        parts
            .iter()
            .find(|block| block["id"] == part)
            .and_then(|block| block["tag"].as_u64())
    };
    let tag = tag_for("0").expect("the photo message's text has a tag");
    let citing = captures(pi.port)
        .into_iter()
        .map(|request| request["body"]["messages"].to_string())
        .find(|messages| messages.contains(CITE))
        .expect("the citing request reached the model");
    assert!(citing.contains(&format!("\u{a7}{tag}\u{a7}")), "{citing}");

    let tag_read = call_as(
        runner,
        &core,
        "session.read",
        json!({"tag": tag, "call_key": call_key}),
    )
    .await
    .unwrap();
    assert_eq!(&tag_read["entry"]["mid"], mid, "{tag_read}");
    let photo_tag_read = if let Some(photo_tag) = tag_for(&image_index.to_string()) {
        Some(
            call_as(
                runner,
                &core,
                "session.read",
                json!({"tag": photo_tag, "call_key": call_key}),
            )
            .await
            .unwrap(),
        )
    } else {
        None
    };

    // Read just the photo row so the recording omits local paths in Pi's system entry.
    let ordinal = &tag_read["entry"]["ordinal"];
    let page = call_as(
        runner,
        &core,
        "session.read",
        json!({"from_ordinal": ordinal, "limit": 1}),
    )
    .await
    .unwrap();
    let page_refs = call_as(
        runner,
        &core,
        "session.read",
        json!({"from_ordinal": ordinal, "limit": 1, "media": "media_refs"}),
    )
    .await
    .unwrap();
    let role = call_as(runner, &core, "role.describe", json!({}))
        .await
        .unwrap();
    let mut replies = vec![
        ("read-tag-text", &tag_read),
        ("read-default", &page),
        ("read-media-refs", &page_refs),
        ("role-describe", &role),
    ];
    if let Some(photo) = &photo_tag_read {
        replies.push(("read-tag-photo", photo));
    }
    record_replies(&replies);

    assert_eq!(tag_read["part"], 0, "{tag_read}");
    assert_eq!(tag_read["entry"]["client_message_id"], APP_MESSAGE_ID);
    assert_eq!(tag_read["entry"]["sender"], PHONE_SENDER);
    assert_eq!(
        tag_read["entry"]["message"]["message"]["content"][0]["text"], WORDS,
        "the tag read did not return the person's typed text: {tag_read}"
    );
    for page in [page, page_refs] {
        assert_eq!(&page["messages"][0]["mid"], mid, "{page}");
    }
}
