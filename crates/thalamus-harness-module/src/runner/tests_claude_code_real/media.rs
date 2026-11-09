//! Real Claude Code 2.1.318 tests of photos and files on a Claude Code session (llm-runner
//! `attachments`, `media_only_send` and `media_refs`): a send's uploads reach the model as
//! image and document blocks of its stdin prompt with their bytes as uploaded, a send of
//! files alone lands where Claude Code first sent them, reads serve each file as a marker or
//! a `media_ref`, and `session.media_read` reads the bytes from Claude Code's session file,
//! also after a module restart, and refuses them as every read is refused once the file is
//! gone. A file of a type Claude Code isn't sent is refused before anything is sent. They
//! use the parent module's rig.
use super::groups::reply_as;
use super::*;
use base64::Engine as _;

/// A 2x2 PNG, JPEG and WebP (lossless), as base64.
pub(super) const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGM8ISfHwMDAxAAGAA0EAQijE05aAAAAAElFTkSuQmCC";
const JPEG: &str = "/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDABALDA4MChAODQ4SERATGCgaGBYWGDEjJR0oOjM9PDkzODdASFxOQERXRTc4UG1RV19iZ2hnPk1xeXBkeFxlZ2P/2wBDARESEhgVGC8aGi9jQjhCY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2P/wAARCAACAAIDASIAAhEBAxEB/8QAHwAAAQUBAQEBAQEAAAAAAAAAAAECAwQFBgcICQoL/8QAtRAAAgEDAwIEAwUFBAQAAAF9AQIDAAQRBRIhMUEGE1FhByJxFDKBkaEII0KxwRVS0fAkM2JyggkKFhcYGRolJicoKSo0NTY3ODk6Q0RFRkdISUpTVFVWV1hZWmNkZWZnaGlqc3R1dnd4eXqDhIWGh4iJipKTlJWWl5iZmqKjpKWmp6ipqrKztLW2t7i5usLDxMXGx8jJytLT1NXW19jZ2uHi4+Tl5ufo6erx8vP09fb3+Pn6/8QAHwEAAwEBAQEBAQEBAQAAAAAAAAECAwQFBgcICQoL/8QAtREAAgECBAQDBAcFBAQAAQJ3AAECAxEEBSExBhJBUQdhcRMiMoEIFEKRobHBCSMzUvAVYnLRChYkNOEl8RcYGRomJygpKjU2Nzg5OkNERUZHSElKU1RVVldYWVpjZGVmZ2hpanN0dXZ3eHl6goOEhYaHiImKkpOUlZaXmJmaoqOkpaanqKmqsrO0tba3uLm6wsPExcbHyMnK0tPU1dbX2Nna4uPk5ebn6Onq8vP09fb3+Pn6/9oADAMBAAIRAxEAPwDHooorhPqD/9k=";
const WEBP: &str = "UklGRh4AAABXRUJQVlA4TBEAAAAvAUAAAAdQjyLXo/+BiOh/AAA=";
/// A one-page PDF. Claude Code checks no document's bytes, so its content only has to be
/// a PDF's.
pub(super) const PDF: &[u8] = b"%PDF-1.4\n1 0 obj<</Type/Catalog/Pages 2 0 R>>endobj\n2 0 obj<</Type/Pages/Kids[3 0 R]/Count 1>>endobj\n3 0 obj<</Type/Page/MediaBox[0 0 3 3]/Parent 2 0 R>>endobj\ntrailer<</Root 1 0 R>>\n%%EOF\n";

pub(super) fn decoded(base64: &str) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(base64)
        .unwrap()
}

pub(super) fn encoded(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

pub(super) fn sha256(bytes: &[u8]) -> String {
    cortexkit_role_llm_runner::content_digest::sha256_hex(bytes)
}

/// The block a file goes into a model request in, written out here rather than by the
/// host's own builder: `kind` (`image` or `document`) with its type and bytes as base64.
fn block(kind: &str, mime: &str, bytes: &[u8]) -> Value {
    json!({"type": kind, "source": {"type": "base64", "media_type": mime, "data": encoded(bytes)}})
}

/// Upload `bytes` of type `mime` on `binding`'s session as Occipital does before a send:
/// begin, append and commit, the commit answering `committed` with the upload's digest,
/// type and size. Returns the upload's id.
pub(super) async fn upload(
    rig: &Rig,
    binding: &super::super::Binding,
    mime: &str,
    bytes: &[u8],
) -> String {
    let digest = sha256(bytes);
    let begun = rig
        .call(
            binding,
            "session.upload_begin",
            json!({"mime": mime, "bytes": bytes.len(), "sha256": digest}),
        )
        .await;
    let id = begun["upload_id"]
        .as_str()
        .unwrap_or_else(|| panic!("no upload id: {begun}"))
        .to_owned();
    let appended = rig
        .call(
            binding,
            "session.upload_append",
            json!({"upload_id": id, "offset": 0, "data": encoded(bytes)}),
        )
        .await;
    assert_eq!(appended["received"], bytes.len(), "{appended}");
    let open = rig
        .call(binding, "session.upload_status", json!({"upload_id": id}))
        .await;
    assert_eq!(open["state"], "open", "{open}");
    let committed = rig
        .call(binding, "session.upload_commit", json!({"upload_id": id}))
        .await;
    assert_eq!(
        committed,
        json!({"state": "committed", "sha256": digest, "mime": mime, "bytes": bytes.len()}),
        "{committed}"
    );
    let status = rig
        .call(binding, "session.upload_status", json!({"upload_id": id}))
        .await;
    assert_eq!(status["state"], "committed", "{status}");
    id
}

/// A send's `content`, naming each of `ids` as an upload.
pub(super) fn content(ids: &[String]) -> Value {
    json!(ids
        .iter()
        .map(|id| json!({"type": "upload", "upload_id": id}))
        .collect::<Vec<_>>())
}

/// The image and document blocks among `message`'s own blocks, in order, cache markers
/// taken off.
fn media_of(message: &Value) -> Vec<Value> {
    crate::claude_code::journal::served_form(message)["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| matches!(block["type"].as_str(), Some("image" | "document")))
        .cloned()
        .collect()
}

/// The bodies of the model requests the gateway's stand-in provider received, in order.
fn received(routed: &Routed) -> Vec<Value> {
    routed
        .upstream
        .received
        .lock()
        .unwrap()
        .iter()
        .filter_map(|got| serde_json::from_slice(&got.body).ok())
        .collect()
}

/// Route the session's model requests through the module's gateway to its stand-in
/// provider, which answers each with a text reply of its own provider message id, enough
/// of them for every request the test's turns make.
async fn routed(rig: &Rig) -> Routed {
    let routed = rig.route_through_gateway().await;
    routed.answer((1..=20).map(|n| reply_as(&format!("msg_media_{n:02}"), "Seen.")));
    routed
}

/// The user message holding `text` in the first model request the provider received that
/// holds it.
fn sent_message(routed: &Routed, text: &str) -> Value {
    let requests = received(routed);
    let request = requests
        .iter()
        .find(|request| request["messages"].to_string().contains(text))
        .unwrap_or_else(|| panic!("no request holds {text:?}: {requests:?}"));
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|message| message["role"] == "user" && message.to_string().contains(text))
        .cloned()
        .unwrap_or_else(|| panic!("no user message holds {text:?}: {request}"))
}

/// The entry of a `session.read` page (with `media` as given) whose message holds `text`.
async fn read_entry(rig: &Rig, binding: &super::super::Binding, media: &str, text: &str) -> Value {
    let page = rig
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "media": media}),
        )
        .await;
    entries(&page)
        .into_iter()
        .find(|entry| entry["message"].to_string().contains(text))
        .unwrap_or_else(|| panic!("no entry holds {text:?}: {page}"))
}

/// `session.media_read` of the whole of the media with digest `sha256`.
async fn media_read(
    rig: &Rig,
    binding: &super::super::Binding,
    sha256: &str,
    size: usize,
) -> Value {
    rig.call(
        binding,
        "session.media_read",
        json!({"sha256": sha256, "offset": 0, "length": size}),
    )
    .await
}

/// The entry the delivery of the send that started `run` landed in, as its ledger receipt
/// names it.
fn landed_entry(rig: &Rig, run: &Value) -> String {
    let run = run.as_str().unwrap().to_owned();
    let delivery: String = rig
        .store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT json_extract(record,'$.delivery_id') FROM harness_runner_send WHERE json_extract(record,'$.run_id')=?1",
                [&run],
                |row| row.get(0),
            )
        })
        .unwrap();
    let receipt = rig
        .ledger
        .lock()
        .unwrap()
        .record(&thalamus_harness::contract::DeliveryId(delivery))
        .unwrap()
        .expect("the send's delivery has a receipt");
    match receipt.host_metadata {
        Some(metadata) => metadata.message_id.0,
        None => panic!("the delivery never landed: {:?}", receipt.state),
    }
}

/// The session file the runner reads session `reference`'s history from.
pub(super) fn session_file(rig: &Rig, reference: &str) -> PathBuf {
    let Some(super::super::store::harness_content::ContentLocator::ClaudeCode { file, .. }) = rig
        .runner
        .store
        .snapshot(reference, |tx| tx.content_locator())
        .unwrap()
    else {
        panic!("a Claude Code session names its session file");
    };
    file
}

/// First test of photos and files on Claude Code 2.1.318, through the module's gateway: its
/// stream-json stdin takes a prompt whose content is the send's text then an image block
/// per photo (PNG, JPEG, WebP) and a document block for a PDF, and the model request
/// carries each block with the bytes uploaded, unchanged. The send is delivered as the
/// run's turn, under the entry its message is stored as; `session.head` names the types
/// the model takes. Reads serve each file in its place: a marker on a default read, the
/// `media_ref` of the uploaded bytes on a `media_refs` read, the stored block on a
/// `blocks` read; and `session.media_read` returns each file's bytes. A GIF or a zip file
/// uploads and commits, and a send attaching it is refused `media_unsupported` before
/// anything is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_sends_photos_and_a_document_as_stdin_blocks_with_their_bytes() {
    let rig = Rig::start("real-claude-code-media").await;
    let routed = routed(&rig).await;
    let binding = rig.binding("cc-media");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] first", "send_id": "media-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["input"]["attachments"], "yes", "{head}");
    assert_eq!(
        head["input"]["mime_types"],
        json!(["image/png", "image/jpeg", "image/webp", "application/pdf"]),
        "{head}"
    );

    let files: Vec<(&str, &str, Vec<u8>)> = vec![
        ("image", "image/png", decoded(PNG)),
        ("image", "image/jpeg", decoded(JPEG)),
        ("image", "image/webp", decoded(WEBP)),
        ("document", "application/pdf", PDF.to_vec()),
    ];
    let mut ids = Vec::new();
    for (_, mime, bytes) in &files {
        ids.push(upload(&rig, &binding, mime, bytes).await);
    }
    let text = "[[script:plain]] Look at these.";
    let looked = rig
        .turn(
            &binding,
            json!({"prompt": text, "send_id": "media-2", "content": content(&ids)}),
        )
        .await;
    assert_eq!(looked["state"], "completed", "{looked}");

    // The model got the text, then each file's block with the bytes uploaded.
    let sent = sent_message(&routed, "Look at these.");
    let expected: Vec<Value> = files
        .iter()
        .map(|(kind, mime, bytes)| block(kind, mime, bytes))
        .collect();
    assert_eq!(media_of(&sent), expected, "{sent}");
    assert_eq!(
        crate::claude_code::journal::served_form(&sent)["content"][0],
        json!({"type": "text", "text": text}),
        "{sent}"
    );

    // Delivered as the run's turn, in the entry its message is stored as.
    let status = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id": "media-2"}),
        )
        .await;
    assert_eq!(status["delivered"]["as"], "turn", "{status}");
    assert_eq!(status["delivered"]["ref"], status["run_id"], "{status}");
    let stored = read_entry(&rig, &binding, "blocks", "Look at these.").await;
    assert_eq!(
        landed_entry(&rig, &status["run_id"]),
        stored["mid"],
        "{stored}"
    );
    assert_eq!(stored["run"]["run_id"], status["run_id"], "{stored}");
    assert_eq!(media_of(&stored["message"]), expected, "{stored}");

    // A `media_refs` read names each file by the digest of its uploaded bytes.
    let referenced = read_entry(&rig, &binding, "media_refs", "Look at these.").await;
    let refs: Vec<Value> = referenced["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|block| matches!(block["type"].as_str(), Some("image" | "document")))
        .map(|block| block["source"]["data"].clone())
        .collect();
    assert_eq!(refs.len(), files.len(), "{referenced}");
    for (reference, (kind, mime, bytes)) in refs.iter().zip(&files) {
        assert_eq!(reference["type"], "media_ref", "{reference}");
        assert_eq!(
            reference["kind"],
            if *kind == "image" { "image" } else { "pdf" },
            "{reference}"
        );
        assert_eq!(reference["mime"], *mime, "{reference}");
        assert_eq!(reference["byte_size"], bytes.len(), "{reference}");
        assert_eq!(reference["sha256"], sha256(bytes), "{reference}");
    }
    // A default read shows a marker in each file's place.
    let inline = read_entry(&rig, &binding, "inline", "Look at these.").await;
    assert!(media_of(&inline["message"]).is_empty(), "{inline}");
    let markers: Vec<&str> = inline["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|block| block["text"].as_str())
        .filter(|text| text.starts_with("[media not shown:"))
        .collect();
    assert_eq!(markers.len(), files.len(), "{inline}");
    for (marker, (_, mime, bytes)) in markers.iter().zip(&files) {
        assert!(
            marker.contains(&format!("mime={mime} bytes={}", bytes.len())),
            "{marker}"
        );
    }
    // Each file's bytes read back by its digest.
    for (_, mime, bytes) in &files {
        assert_eq!(
            media_read(&rig, &binding, &sha256(bytes), bytes.len()).await,
            json!({"size": bytes.len(), "mime": mime, "data": encoded(bytes)}),
            "{mime}"
        );
    }

    // A type Claude Code isn't sent uploads and commits, and a send attaching it is refused
    // before anything is sent.
    let asked = received(&routed).len();
    for (mime, bytes) in [
        (
            "image/gif",
            b"GIF89a\x01\x00\x01\x00\x00\x00\x00;".as_slice(),
        ),
        (
            "application/zip",
            b"PK\x05\x06\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0".as_slice(),
        ),
    ] {
        let id = upload(&rig, &binding, mime, bytes).await;
        let body =
            json!({"method": "session.send", "params": {"prompt": "[[script:plain]] And this.",
            "send_id": format!("media-{mime}"), "content": content(&[id])}})
            .to_string();
        let refused = rig
            .runner
            .dispatch(&binding, body.as_bytes())
            .await
            .expect_err("a type Claude Code isn't sent was accepted");
        assert_eq!(refused.code, "media_unsupported", "{mime}: {refused:?}");
    }
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert_eq!(
        received(&routed).len(),
        asked,
        "a refused send reached the model"
    );
}

/// First test of a send of files alone (`media_only_send`), through the module's gateway:
/// a photo sent with no prompt reaches the model as an image block with its bytes; the
/// journal finds it in the first message of the request that carried it, so its send is
/// delivered as the run's turn under that entry. The stored message holds the photo and
/// no text of the send's, only Claude Code's own note naming its copy of the image.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_lands_a_send_of_files_alone() {
    let rig = Rig::start("real-claude-code-media-only").await;
    let routed = routed(&rig).await;
    let binding = rig.binding("cc-media-only");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] first", "send_id": "photo-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let png = decoded(PNG);
    let id = upload(&rig, &binding, "image/png", &png).await;
    let before = received(&routed).len();
    let photo = rig
        .turn(
            &binding,
            json!({"send_id": "photo-2", "content": content(&[id])}),
        )
        .await;
    assert_eq!(photo["state"], "completed", "{photo}");
    let expected = vec![block("image", "image/png", &png)];
    let asked = received(&routed).split_off(before);
    let carried = asked
        .iter()
        .flat_map(|request| request["messages"].as_array().cloned().unwrap_or_default())
        .any(|message| message["role"] == "user" && media_of(&message) == expected);
    assert!(carried, "no request carried the photo: {asked:?}");

    let status = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id": "photo-2"}),
        )
        .await;
    assert_eq!(status["delivered"]["as"], "turn", "{status}");
    assert_eq!(status["delivered"]["ref"], status["run_id"], "{status}");
    let landed = landed_entry(&rig, &status["run_id"]);
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "media": "blocks"}),
        )
        .await;
    let stored = entries(&page)
        .into_iter()
        .find(|entry| entry["mid"] == landed.as_str())
        .unwrap_or_else(|| panic!("no entry is the send's landing {landed}: {page}"));
    assert_eq!(stored["run"]["run_id"], status["run_id"], "{stored}");
    assert_eq!(media_of(&stored["message"]), expected, "{stored}");
    let texts: Vec<&str> = stored["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect();
    assert!(
        texts.iter().all(|text| text.starts_with("[Image: source:")),
        "the message holds text of the send's own: {stored}"
    );
}

/// A photo's bytes are read from Claude Code's session file, as every read of its message
/// is: `session.media_read` of the digest a `media_refs` read names returns them, also
/// after a module restart. Once the session file is deleted, the photo is refused with the
/// same reading error as the session's text; the runner keeps no copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reads_media_from_the_session_file_and_refuses_it_once_the_file_is_gone() {
    let mut rig = Rig::start("real-claude-code-media-kept").await;
    let _routed = routed(&rig).await;
    let binding = rig.binding("cc-media-kept");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] first", "send_id": "kept-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let png = decoded(PNG);
    let id = upload(&rig, &binding, "image/png", &png).await;
    let kept = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] Keep this photo.", "send_id": "kept-2",
                "content": content(&[id])}),
        )
        .await;
    assert_eq!(kept["state"], "completed", "{kept}");
    let referenced = read_entry(&rig, &binding, "media_refs", "Keep this photo.").await;
    let reference = referenced["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|block| block["type"] == "image")
        .map(|block| block["source"]["data"].clone())
        .unwrap_or_else(|| panic!("no photo: {referenced}"));
    assert_eq!(reference["type"], "media_ref", "{reference}");
    let digest = reference["sha256"].as_str().unwrap().to_owned();
    let bytes = json!({"size": png.len(), "mime": "image/png", "data": PNG});
    assert_eq!(media_read(&rig, &binding, &digest, png.len()).await, bytes);

    rig.restart().await;
    rig.runner.sweep().await;
    assert_eq!(
        media_read(&rig, &binding, &digest, png.len()).await,
        bytes,
        "after a restart"
    );
    // Once the session file is gone, the photo is unreadable exactly as the session's text
    // is: both reads are refused with the same reading error.
    let reference_key = binding.session_ref().unwrap();
    std::fs::remove_file(session_file(&rig, &reference_key)).unwrap();
    let refused = |method: &str, params: Value| {
        let body = json!({"method": method, "params": params}).to_string();
        let runner = rig.runner.clone();
        let binding = binding.clone();
        let method = method.to_owned();
        async move {
            runner
                .dispatch(&binding, body.as_bytes())
                .await
                .expect_err(&format!("{method} was answered without the session file"))
        }
    };
    let media = refused(
        "session.media_read",
        json!({"sha256": digest, "offset": 0, "length": png.len()}),
    )
    .await;
    let text = refused("session.read", json!({"from_ordinal": 1, "limit": 50})).await;
    assert_eq!(
        (&media.code, &media.message),
        (&text.code, &text.message),
        "the photo and the session's text are refused alike"
    );
}

/// A photo steered into a running turn reaches the model with its bytes, the steer lands
/// as a step in the entry carrying its text, and the photo is stored with the turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_takes_a_steered_photo_into_the_running_turn() {
    let rig = Rig::start("real-claude-code-media-steer").await;
    let binding = rig.binding("cc-media-steer");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] first", "send_id": "steer-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let png = decoded(PNG);
    let id = upload(&rig, &binding, "image/png", &png).await;
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-steer]] start slow", "send_id": "steer-2"}),
        )
        .await;
    rig.wait_for_request("start slow").await;
    rig.wait_started(&binding, "steer-2").await;
    rig.call(
        &binding,
        "session.send",
        json!({"prompt": "steer: look at this photo", "send_id": "steer-3",
            "delivery": "steer", "content": content(&[id])}),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    rig.release("release-steer");
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let sent = rig.requests();
    let last = sent.last().unwrap();
    let expected = vec![block("image", "image/png", &png)];
    let carried = last["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| media_of(message) == expected);
    assert!(carried, "the steer's photo never reached the model: {last}");
    let steered = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id": "steer-3"}),
        )
        .await;
    assert_eq!(steered["delivered"]["as"], "step", "{steered}");
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "media": "blocks"}),
        )
        .await;
    let read = entries(&page);
    let carrier = read
        .iter()
        .find(|entry| entry["mid"] == steered["delivered"]["ref"])
        .unwrap_or_else(|| panic!("no entry is the steer's landing {steered}: {page}"));
    assert!(
        carrier["message"]
            .to_string()
            .contains("steer: look at this photo"),
        "{carrier}"
    );
    assert!(
        read.iter()
            .any(|entry| media_of(&entry["message"]) == expected),
        "no stored entry holds the steer's photo: {page}"
    );
}
