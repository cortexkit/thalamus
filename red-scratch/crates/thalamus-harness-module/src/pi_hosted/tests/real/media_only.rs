//! Photos sent without words (llm-runner `media_only_send`) on real Pi.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};

const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

/// The stand-in service's models, able to see images.
pub(super) fn seeing_models(port: u16) -> Value {
    let mut models = probe_models(port);
    for model in models["providers"]["probe"]["models"]
        .as_array_mut()
        .unwrap()
    {
        model["input"] = json!(["text", "image"]);
    }
    models
}

/// Uploads `photo` to the session of `owner`. Answers the upload's id.
pub(super) async fn upload(
    runner: &crate::runner::Runner,
    owner: &crate::runner::Binding,
    photo: &[u8],
) -> String {
    let call = async |method: &str, params: Value| {
        open_tests::call_as(runner, owner, method, params)
            .await
            .unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"))
    };
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(photo);
    let begun = call(
        "session.upload_begin",
        json!({"mime":"image/png", "bytes":photo.len(), "sha256":sha256}),
    )
    .await;
    let id = begun["upload_id"].as_str().unwrap().to_owned();
    call(
        "session.upload_append",
        json!({"upload_id":id, "offset":0, "data":STANDARD.encode(photo)}),
    )
    .await;
    call("session.upload_commit", json!({"upload_id":id})).await;
    id
}

pub(super) fn small_photo() -> Vec<u8> {
    STANDARD.decode(PNG).unwrap()
}

/// A photo too wide for Pi, which makes it smaller and notes that for the model.
fn wide_photo() -> Vec<u8> {
    let script = r#"
import struct, sys, zlib
def chunk(kind, data):
    return struct.pack('>I', len(data)) + kind + data + struct.pack('>I', zlib.crc32(kind + data))
width, height = 2400, 10
rows = b''.join(b'\0' + bytes((32, 96 + y * 8, 192)) * width for y in range(height))
sys.stdout.buffer.write(b'\x89PNG\r\n\x1a\n'
    + chunk(b'IHDR', struct.pack('>IIBBBBB', width, height, 8, 2, 0, 0, 0))
    + chunk(b'IDAT', zlib.compress(rows)) + chunk(b'IEND', b''))
"#;
    let made = std::process::Command::new("python3")
        .args(["-c", script])
        .output()
        .unwrap();
    assert!(made.status.success(), "{made:?}");
    made.stdout
}

/// The newest user message of a read of the whole chat in mode `media`.
async fn newest_user(
    runner: &crate::runner::Runner,
    owner: &crate::runner::Binding,
    media: &str,
) -> Value {
    let page = open_tests::call_as(runner, owner, "session.read", json!({"media":media}))
        .await
        .unwrap();
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|row| row["role"] == "user")
        .unwrap_or_else(|| panic!("no user message: {page}"))
        .clone()
}

/// A photo sent without words is the whole message: its delivery lands on the message Pi
/// stored, the model gets the photo and no text, and every read shows the photo alone. The
/// same holds for a photo that joins a running turn, and for one so large that Pi makes it
/// smaller and tells the model so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_takes_a_photo_without_words_idle_and_as_a_steer() {
    for listed in [true, false] {
        let rig = rig_with_commit("012345678".into()).await;
        let runner = open_tests::runner(&rig.f);
        let models = seeing_models(rig.mock.1);
        let (hosted, owner) = if listed {
            std::fs::write(
                agent_folder(&rig.data, "demo").join("models.json"),
                models.to_string(),
            )
            .unwrap();
            let hosted = rig.start().await;
            rig.adopt(&runner, false).await;
            (hosted, rig.core())
        } else {
            super::on_demand::start_sessions_with_models(&rig, models)
        };
        let mut first = json!({"send_id":"words", "prompt":"WORDS_FIRST"});
        if !listed {
            first["model"] = json!({"provider":"probe", "model":"probe"});
            first["plan"] = open_tests::head_plan(false, false, false);
        }
        let sent = open_tests::went_out(&runner, &owner, &first).await;
        assert_eq!(
            ended(&runner, &owner, &sent["run_id"], 60).await["state"],
            "completed"
        );

        // Idle: the photo starts a turn of its own.
        let id = upload(&runner, &owner, &small_photo()).await;
        let photo = |send: &str, id: &str| json!({"send_id":send, "content":[{"type":"upload", "upload_id":id}]});
        let before = open_tests::captures(rig.mock.1).len();
        let sent = open_tests::went_out(&runner, &owner, &photo("idle", &id)).await;
        let end = ended(&runner, &owner, &sent["run_id"], 60).await;
        assert_eq!(end["state"], "completed", "{end}");
        landed_alone(&rig, &runner, &owner, "idle", "turn", before).await;

        // As a steer: the photo joins the turn that is running.
        let held = json!({"send_id":"held", "prompt":"HOLD_TURN while a photo comes"});
        let turn = open_tests::went_out(&runner, &owner, &held).await;
        rig.requested("HOLD_TURN while a photo comes").await;
        let id = upload(&runner, &owner, &small_photo()).await;
        let mut steer = photo("steer", &id);
        steer["delivery"] = json!("steer");
        let before = open_tests::captures(rig.mock.1).len();
        open_tests::call_as(&runner, &owner, "session.send", steer)
            .await
            .unwrap();
        let pipe = runner.session(&owner.session_ref().unwrap()).unwrap();
        let pipe = open_tests::host(&rig.f).rpc_of(&pipe.unwrap().key).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while pipe.get_state().await.unwrap()["pendingMessageCount"] != 1 {
            assert!(Instant::now() < deadline, "Pi was never given the steer");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        open_tests::release_held_reply(rig.mock.1);
        let end = ended(&runner, &owner, &turn["run_id"], 60).await;
        assert_eq!(end["state"], "completed", "{end}");
        landed_alone(&rig, &runner, &owner, "steer", "step", before).await;
        assert_eq!(pipe.get_state().await.unwrap()["pendingMessageCount"], 0);

        // Pi's own note about a smaller photo is for the model, not the sender's words.
        let id = upload(&runner, &owner, &wide_photo()).await;
        let mut wide = photo("wide", &id);
        wide["prompt"] = json!("");
        let sent = open_tests::went_out(&runner, &owner, &wide).await;
        let end = ended(&runner, &owner, &sent["run_id"], 60).await;
        assert_eq!(end["state"], "completed", "{end}");
        let stored = newest_user(&runner, &owner, "blocks").await;
        assert!(
            stored["message"]["message"]["content"][0]["text"]
                .as_str()
                .is_some_and(|text| text.starts_with("\n\n[Image")),
            "Pi no longer notes a photo it made smaller: {stored}"
        );
        shows_only_a_photo(&runner, &owner).await;
        let later = json!({"send_id":"later", "prompt":"WORDS_AGAIN"});
        let sent = open_tests::went_out(&runner, &owner, &later).await;
        assert_eq!(
            ended(&runner, &owner, &sent["run_id"], 60).await["state"],
            "completed"
        );
        hosted.shutdown().await;
    }
}

/// The send `send` landed on a message Pi stored as its photo alone, went to the model so
/// in a request after the first `before`, and reads so.
async fn landed_alone(
    rig: &Rig,
    runner: &crate::runner::Runner,
    owner: &crate::runner::Binding,
    send: &str,
    delivered: &str,
    before: usize,
) {
    // Pi stored the photo as it was sent, so every read below is from Pi's journal.
    runner
        .uploads_left_for_test(&owner.session_ref().unwrap())
        .await;
    let status = open_tests::call_as(
        runner,
        owner,
        "session.send_status",
        json!({"send_id":send}),
    )
    .await
    .unwrap();
    assert_eq!(status["delivered"]["as"], delivered, "{status}");
    let stored = newest_user(runner, owner, "blocks").await;
    assert_eq!(
        stored["message"]["message"]["content"],
        json!([{"type":"image", "data":PNG, "mimeType":"image/png"}]),
        "{stored}"
    );
    let reference = owner.session_ref().unwrap();
    let wrote = open_tests::message_sent_as(&rig.f, &reference, stored["mid"].as_str().unwrap());
    assert_eq!(
        wrote.as_deref(),
        Some(send),
        "the receipt names another message"
    );
    shows_only_a_photo(runner, owner).await;

    let requests = open_tests::captures(rig.mock.1).split_off(before);
    let shown = requests
        .iter()
        .filter_map(|request| request["body"]["messages"].as_array())
        .filter_map(|messages| {
            messages
                .iter()
                .rev()
                .find(|message| message["role"] == "user")
        })
        .find(|message| message.to_string().contains(PNG))
        .unwrap_or_else(|| panic!("no request carried the photo: {requests:?}"));
    let parts = shown["content"].as_array().unwrap();
    assert_eq!(parts.len(), 1, "the model got more than the photo: {shown}");
}

/// The newest user message reads as a photo and nothing else, in each form an app reads.
async fn shows_only_a_photo(runner: &crate::runner::Runner, owner: &crate::runner::Binding) {
    let inline = newest_user(runner, owner, "inline").await;
    let parts = inline["message"]["message"]["content"].as_array().unwrap();
    assert_eq!(parts.len(), 1, "{inline}");
    assert!(
        parts[0]["text"]
            .as_str()
            .is_some_and(|text| text.starts_with("[media not shown: kind=image")),
        "{inline}"
    );
    let refs = newest_user(runner, owner, "media_refs").await;
    let parts = refs["message"]["message"]["content"].as_array().unwrap();
    assert_eq!(parts.len(), 1, "{refs}");
    assert_eq!(parts[0]["type"], "image", "{refs}");
    assert_eq!(parts[0]["data"]["type"], "media_ref", "{refs}");
    let history = open_tests::call_as(
        runner,
        owner,
        "session.history",
        json!({"limit":50, "form":"display"}),
    )
    .await
    .unwrap();
    let mut rows = Vec::new();
    user_rows(&history, &mut rows);
    let row = rows.last().unwrap_or_else(|| panic!("{history}"));
    let kinds: Vec<_> = row["parts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|part| &part["type"])
        .collect();
    assert_eq!(kinds, ["file"], "{row}");
    assert_eq!(row["text"], "", "{row}");
}

/// The display rows of the person's messages anywhere in `value`, in order.
fn user_rows<'a>(value: &'a Value, found: &mut Vec<&'a Value>) {
    match value {
        Value::Object(members) => {
            if value["role"] == "user" && value["parts"].is_array() {
                found.push(value);
                return;
            }
            members.values().for_each(|value| user_rows(value, found));
        }
        Value::Array(items) => items.iter().for_each(|value| user_rows(value, found)),
        _ => {}
    }
}
