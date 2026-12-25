//! The runner drops its bytes of a sent file once Claude Code stored the same ones with the
//! message, and every reader goes on getting them. The test plays the Claude Code process and
//! writes the session file.
use super::live::played;
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::content_digest::sha256_hex;
use rusqlite::params;
use thalamus_harness::contract::DeliveryId;

const SAME: &[u8] = b"a small photo that Claude Code stores as it is";
const LARGE: &[u8] = b"a large photo that Claude Code makes smaller before it stores it";
const SMALLER: &[u8] = b"the same photo, smaller";

/// A chat with one turn that sent two photos. Claude Code stored `same` as it was and made
/// `large` smaller.
pub(super) struct Chat {
    pub rig: Rig,
    delivery: DeliveryId,
    run: Value,
    same: Value,
    large: Value,
}

async fn upload(rig: &Rig, bytes: &[u8]) -> Value {
    let begin = json!({"mime":"image/png", "bytes":bytes.len(), "sha256":sha256_hex(bytes)});
    let id = rig.call("session.upload_begin", begin).await["upload_id"].clone();
    let append = json!({"upload_id":id, "offset":0, "data":STANDARD.encode(bytes)});
    rig.call("session.upload_append", append).await;
    rig.call("session.upload_commit", json!({"upload_id":id}))
        .await;
    id
}

fn naming(text: &str, uploads: &[&Value]) -> Value {
    let part = |id: &&Value| json!({"type":"upload", "upload_id":id});
    let parts: Vec<Value> = uploads.iter().map(part).collect();
    json!({"send_id":text, "prompt":text, "content":parts})
}

/// The delivery that carried the send `text`.
fn delivery(rig: &Rig, text: &str) -> DeliveryId {
    let ledger = rig._f.ledger.lock().unwrap();
    let receipts = ledger.session_receipts(&rig.handle).unwrap();
    let sent = receipts.into_iter().find(|sent| sent.request.text == text);
    sent.expect("the send was delivered").request.delivery_id
}

fn image(bytes: &[u8]) -> Value {
    json!({"type":"image", "source":{"type":"base64", "media_type":"image/png",
        "data":STANDARD.encode(bytes)}})
}

impl Chat {
    /// The turn runs, and Claude Code stored its question.
    async fn asked(name: &str) -> Self {
        let rig = played(name).await;
        let mut session = rig.runner.session(&rig.reference()).unwrap().unwrap();
        session.session = rig.binding.identity.session.clone();
        rig.runner
            .store
            .write(&rig.reference(), |tx| tx.put_session(&session, 1_000_000))
            .unwrap();
        let (same, large) = (upload(&rig, SAME).await, upload(&rig, LARGE).await);
        rig.call("session.send", naming("Look.", &[&same, &large]))
            .await;
        rig.handover_finished().await;
        let delivery = delivery(&rig, "Look.");
        let stored = json!({"role":"user", "content":
            [{"type":"text", "text":"Look."}, image(SAME), image(SMALLER)]});
        let uuid = crate::claude_code::host::delivery_uuid(&delivery);
        rig.took(&uuid, &stored, "photos");
        rig.catch_up().await;
        rig.runner.observe(&rig.reference()).await;
        let status = rig
            .call("session.send_status", json!({"send_id":"Look."}))
            .await;
        assert_eq!(status["delivered"]["as"], "turn", "{status}");
        Self {
            run: status["run_id"].clone(),
            rig,
            delivery,
            same,
            large,
        }
    }

    pub async fn answered(name: &str) -> Self {
        let chat = Self::asked(name).await;
        let said = json!([{"type":"text", "text":"Seen."}]);
        let answer = facts_row("msg_photos", said, 1, "end_turn", 10, 2);
        let mut answer: Value = serde_json::from_str(&answer).unwrap();
        answer["requestRef"] = json!("photos");
        chat.rig.append(&[answer.to_string()]);
        chat.rig
            .stdout(json!({"type":"result", "subtype":"success", "is_error":false}));
        let ended = async {
            loop {
                chat.rig.catch_up().await;
                chat.rig.runner.observe(&chat.rig.reference()).await;
                let run = json!({"run_id":chat.run});
                if chat.rig.call("run.status", run).await["state"] == "completed" {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(20), ended)
            .await
            .expect("the turn ended");
        chat
    }

    /// The uploads whose bytes the runner holds.
    fn held(&self) -> Vec<Value> {
        self.rig
            ._f
            .store
            .with_conn(|conn| {
                let mut ids = conn.prepare(
                    "SELECT DISTINCT upload_id FROM harness_runner_upload_chunk WHERE session_ref=?1
                     ORDER BY upload_id",
                )?;
                let ids = ids.query_map([self.rig.reference()], |row| row.get::<_, String>(0))?;
                ids.map(|id| id.map(Value::from)).collect()
            })
            .unwrap()
    }

    async fn swept(&self) {
        for _ in 0..3 {
            self.rig.runner.sweep().await;
        }
    }

    /// What every reader of the photos gets.
    async fn read(&self) -> Vec<Value> {
        let rig = &self.rig;
        let mut answers = Vec::new();
        for bytes in [SAME, LARGE, SMALLER] {
            let whole = json!({"sha256":sha256_hex(bytes), "offset":0, "length":bytes.len()});
            let answer = rig.call("session.media_read", whole).await;
            assert_eq!(answer["data"], STANDARD.encode(bytes));
            answers.push(answer);
            let part = json!({"sha256":sha256_hex(bytes), "offset":5, "length":7});
            answers.push(rig.call("session.media_read", part).await);
        }
        for media in ["inline", "blocks", "descriptors", "media_refs"] {
            let read = json!({"from_ordinal":1, "limit":50, "media":media});
            answers.push(rig.call("session.read", read).await["messages"].clone());
        }
        let display = json!({"limit":50, "form":"display"});
        answers.push(rig.call("session.history", display).await["messages"].clone());
        for id in [&self.same, &self.large] {
            answers.push(
                rig.call("session.upload_status", json!({"upload_id":id}))
                    .await,
            );
        }
        // What leaves with the chat to another computer.
        let package = rig
            .runner
            .store
            .read(&rig.reference(), |tx| {
                Ok(crate::runner_snapshot::snapshot(tx.tx, &rig.reference()))
            })
            .unwrap()
            .unwrap();
        let package: Value = serde_json::from_slice(&package).unwrap();
        for table in ["harness_runner_imported_media", "harness_runner_media"] {
            assert!(package["tables"][table].is_object(), "{table}: {package}");
            answers.push(package["tables"][table].clone());
        }
        answers
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_photo_the_harness_stored_unchanged_is_kept_once_and_read_as_before() {
    let mut chat = Chat::answered("claude-uploads-kept-once").await;
    let mut both = vec![chat.same.clone(), chat.large.clone()];
    both.sort_by_key(ToString::to_string);
    assert_eq!(chat.held(), both);
    let before = chat.read().await;
    chat.swept().await;
    assert_eq!(chat.held(), std::slice::from_ref(&chat.large));
    assert_eq!(chat.read().await, before);
    chat.rig.restart().await;
    chat.swept().await;
    assert_eq!(chat.held(), std::slice::from_ref(&chat.large));
    assert_eq!(chat.read().await, before, "after a restart");
}

/// The running turn's process may still ask for the files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_turns_photos_stay() {
    let chat = Chat::asked("claude-uploads-running").await;
    chat.swept().await;
    assert_eq!(chat.held().len(), 2);
    let types = chat.rig.runner.delivery_upload_types(&chat.delivery.0);
    assert_eq!(types.unwrap(), ["image/png", "image/png"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_photo_sent_again_goes_out_with_the_bytes_the_harness_kept() {
    let chat = Chat::answered("claude-uploads-again").await;
    chat.swept().await;
    let rig = &chat.rig;
    let again = naming("Look again.", &[&chat.same, &chat.large]);
    rig.call("session.send", again).await;
    rig.handover_finished().await;
    let files = rig
        .runner
        .delivery_uploads(&delivery(rig, "Look again.").0)
        .unwrap();
    let png = |bytes: &[u8]| ("image/png".to_owned(), bytes.to_vec());
    assert_eq!(files, [png(SAME), png(LARGE)]);
}

/// Once Claude Code's copy is gone or another one, a message that names the photo again is
/// refused with the reason, and nothing goes out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_photo_the_harness_lost_is_refused_when_it_is_sent_again() {
    for lost in [true, false] {
        let chat = Chat::answered(&format!("claude-uploads-lost-{lost}")).await;
        chat.swept().await;
        let rig = &chat.rig;
        if lost {
            std::fs::remove_file(&rig.file).unwrap();
        } else {
            let file = std::fs::read_to_string(&rig.file).unwrap();
            let changed = file.replace(&STANDARD.encode(SAME), &STANDARD.encode(b"another"));
            assert_ne!(changed, file);
            std::fs::write(&rig.file, changed).unwrap();
        }
        rig.runner.forget_cached_bodies(&rig.reference());
        let deliveries = || {
            let ledger = rig._f.ledger.lock().unwrap();
            ledger.session_receipts(&rig.handle).unwrap().len()
        };
        let before = deliveries();
        let refusal = rig
            .runner
            .send(&rig.binding, naming("Look again.", &[&chat.same]))
            .await
            .unwrap_err();
        if refusal.code != "upload_gone" {
            // A chat whose whole file is gone can't take any message.
            assert!(lost, "{refusal:?}");
        } else {
            assert!(refusal.message.contains("Upload it again"), "{refusal:?}");
        }
        assert_eq!(deliveries(), before);
        assert_eq!(chat.held(), std::slice::from_ref(&chat.large));
    }
}

/// The build before this one knows an upload's `gone` only as true or false. These are its
/// statements: it takes the new number for true, so it refuses such an upload by name and
/// finds no file to hand over, and never an empty one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_build_before_takes_an_upload_only_the_harness_has_for_gone() {
    let chat = Chat::answered("claude-uploads-older-build").await;
    chat.swept().await;
    let (reference, id) = (chat.rig.reference(), chat.same.as_str().unwrap());
    let (gone, handed_over) = chat
        .rig
        ._f
        .store
        .with_conn(|conn| {
            let gone: bool = conn.query_row(
                "SELECT mime,size,sha256,committed_at,received,digest_state,gone
                 FROM harness_runner_upload WHERE session_ref=?1 AND upload_id=?2",
                params![reference, id],
                |row| row.get(6),
            )?;
            let handed_over = conn.query_row(
                "SELECT mime,size FROM harness_runner_upload
                 WHERE session_ref=?1 AND upload_id=?2 AND committed_at IS NOT NULL AND gone=0",
                params![reference, id],
                |row| row.get::<_, String>(0),
            );
            Ok((gone, handed_over.err()))
        })
        .unwrap();
    assert!(gone);
    assert_eq!(handed_over, Some(rusqlite::Error::QueryReturnedNoRows));
}
