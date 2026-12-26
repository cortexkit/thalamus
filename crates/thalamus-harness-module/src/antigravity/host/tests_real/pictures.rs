//! Pictures in a chat, against the real agent: a person's with a message at the start and in the
//! middle of a turn, and a tool's, small and large. The model gets them, the readers get them
//! without a path of this computer, and both still do after a restart and after the agent
//! emptied the steps.
use super::plain_feed::{self, body, request, write_samples, Route};
use super::steers::READER;
use super::steers::{as_module, called, hold_tools, session_of, PROMPT};
use super::*;
use crate::runner::Binding;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::content_digest::{content_digest, sha256_hex};
use subc_protocol::FrameType;

mod alone;

const README: &str = include_str!("../../../../test-vectors/antigravity-pictures-v1/README.md");
const RED: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEElEQVR4nGO4IycHRAwQCgAhpgRhTxp8CQAAAABJRU5ErkJggg==";
const BLUE: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEElEQVR4nGOQk7sDRAwQCgAbtgRhi9/FKQAAAABJRU5ErkJggg==";
const GREEN: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEElEQVR4nGOQ22IDRAwQCgAdHgQ5XhJY2wAAAABJRU5ErkJggg==";

fn bytes(picture: &str) -> Vec<u8> {
    STANDARD.decode(picture).unwrap()
}

/// A picture larger than the agent keeps in a step. The bytes after a PNG's end mean nothing.
fn large() -> Vec<u8> {
    let mut picture = bytes(GREEN);
    picture.resize(1_800_000, 0);
    picture
}

fn image(picture: &[u8]) -> Value {
    json!({"type": "image", "mimeType": "image/png", "data": STANDARD.encode(picture)})
}

fn inline(picture: &[u8]) -> Value {
    json!({"inlineData": {"mimeType": "image/png", "data": STANDARD.encode(picture)}})
}

/// The steps of an upload, each with its request and its answer.
async fn upload(module: &Module, binding: &Binding, picture: &str) -> Vec<(Value, Value)> {
    let picture = bytes(picture);
    let begin =
        json!({"mime": "image/png", "bytes": picture.len(), "sha256": sha256_hex(&picture)});
    let begun = module
        .call(binding, "session.upload_begin", begin.clone())
        .await;
    let id = &begun["upload_id"];
    let append = json!({"upload_id": id, "offset": 0, "data": STANDARD.encode(&picture)});
    let commit = json!({"upload_id": id});
    let mut steps = vec![(request("session.upload_begin", begin), begun.clone())];
    for (method, params) in [
        ("session.upload_append", append),
        ("session.upload_commit", commit),
    ] {
        let answer = module.call(binding, method, params.clone()).await;
        steps.push((request(method, params), answer));
    }
    steps
}

fn uploaded(steps: &[(Value, Value)]) -> Value {
    json!([{"type": "upload", "upload_id": steps[0].1["upload_id"]}])
}

/// What readers and the compaction provider get of the chat, in each form.
async fn reads(module: &Module, binding: &Binding) -> Vec<(&'static str, Value, Value)> {
    let whole = json!({"from_ordinal": 1, "limit": 100});
    let with = |more: Value| {
        let mut params = whole.clone();
        params
            .as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        params
    };
    let mut answers = Vec::new();
    for (name, method, params) in [
        ("session-read", "session.read", whole.clone()),
        (
            "session-read-blocks",
            "session.read",
            with(json!({"media": "blocks", "max_bytes": 3_145_728})),
        ),
        (
            "session-read-media-refs",
            "session.read",
            with(json!({"media": "media_refs", "tool_media": "refs"})),
        ),
        (
            "session-read-descriptors",
            "session.read",
            with(json!({"media": "descriptors"})),
        ),
        (
            "session-history-display",
            "session.history",
            json!({"form": "display", "from_ordinal": 1, "limit": 100}),
        ),
    ] {
        let answer = module.call(binding, method, params.clone()).await;
        answers.push((name, request(method, params), answer));
    }
    answers
}

fn messages<'a>(answers: &'a [(&str, Value, Value)], name: &str) -> &'a [Value] {
    let answer = answers.iter().find(|(own, ..)| *own == name).unwrap();
    answer.2["messages"].as_array().unwrap()
}

/// No answer holds a path of this computer.
fn without_paths(rig: &Rig, answers: &[(&str, Value, Value)]) {
    for (name, _, answer) in answers {
        let text = answer.to_string();
        for path in ["file://", "/brain/", rig.root.to_str().unwrap()] {
            assert!(!text.contains(path), "{name} names a path ({path}): {text}");
        }
    }
}

async fn media(module: &Module, binding: &Binding, picture: &[u8]) -> (Value, Value) {
    let params = json!({"sha256": sha256_hex(picture), "offset": 0, "length": 2_097_152});
    let answer = module
        .call(binding, "session.media_read", params.clone())
        .await;
    assert_eq!(
        STANDARD.decode(answer["data"].as_str().unwrap()).unwrap(),
        picture
    );
    (request("session.media_read", params), answer)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_shows_the_pictures_of_people_and_tools() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let reader = as_module(&owner, READER);
    let (red, blue, large) = (bytes(RED), bytes(BLUE), large());
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content": [{"type": "text", "text": "SEEN"}, image(&blue), image(&large)]}),
    );
    let mut route = Route::bind(module.runner.clone(), &reader).await;
    let describe_request = request("role.describe", json!({}));
    let describe = route
        .answer(2, &describe_request, FrameType::Response)
        .await;
    let subscribe_request = request("session.subscribe", json!({}));
    route.request(3, &subscribe_request).await;
    plain_feed::listening(&module, &reader.session_ref().unwrap()).await;

    // The chat exists from its first message on, and uploads belong to a chat.
    let mut planned = plan();
    planned["readers"] = json!([READER]);
    let run = module
        .start_run_planned(&owner, "hello", "Hello.", planned.clone())
        .await;
    let ended = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let gif = json!({"mime": "image/gif", "bytes": 3, "sha256": sha256_hex(b"GIF")});
    let begin = request("session.upload_begin", gif).to_string();
    let refused = Box::pin(module.runner.dispatch(&owner, begin.as_bytes())).await;
    assert_eq!(refused.unwrap_err().code, "media_unsupported");

    // With the first words, and while the tool runs.
    let first = upload(&module, &owner, RED).await;
    let send = json!({"send_id": "look", "prompt": PROMPT, "content": uploaded(&first),
        "model": {"provider": "google", "model": AGENT_MODEL}, "plan": planned});
    let sent = module.call(&owner, "session.send", send.clone()).await;
    called(&rig, 1).await;
    let second = upload(&module, &owner, GREEN).await;
    let steer = json!({"send_id": "also", "prompt": "And this one?", "content": uploaded(&second),
        "delivery": "steer"});
    module.call(&owner, "session.send", steer).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    tools.add_permits(10);
    let run = module.start_run_with(&owner, send.clone()).await;
    let ended = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");

    let planners = planners_from(&rig, 0);
    let contents = planners.last().unwrap()["contents"]
        .as_array()
        .unwrap()
        .clone();
    let shown: Vec<&Value> = contents
        .iter()
        .flat_map(|item| item["parts"].as_array().unwrap())
        .filter(|part| part.get("inlineData").is_some())
        .collect();
    assert_eq!(shown, [&inline(&red), &inline(&bytes(GREEN))]);
    let result = contents
        .iter()
        .find_map(|item| item["parts"][0].get("functionResponse"))
        .unwrap();
    assert_eq!(result["response"], json!({"output": "SEEN"}));
    assert_eq!(result["parts"], json!([inline(&blue), inline(&large)]));

    let mut frames = Vec::new();
    while let Ok(frame) = tokio::time::timeout(Duration::from_millis(500), route.receive()).await {
        frames.push(body(frame, 3, FrameType::StreamData));
    }
    let before = reads(&module, &reader).await;
    without_paths(&rig, &before);
    without_paths(&rig, &[("live events", Value::Null, json!(frames))]);
    let of = |name: &str, kind: &str| -> Vec<Value> {
        messages(&before, name)
            .iter()
            .filter(|row| row["message"]["kind"] == kind)
            .map(|row| row["message"]["parts"].clone())
            .collect()
    };
    let green = bytes(GREEN);
    let prompts = of("session-read-blocks", "prompt");
    assert_eq!(prompts[1], json!([{"text": PROMPT}, inline(&red)]));
    assert_eq!(
        prompts[2],
        json!([{"text": "And this one?"}, inline(&green)])
    );
    let whole = &of("session-read-blocks", "tool")[0][0]["functionResponse"];
    assert_eq!(whole["parts"], json!([inline(&blue), inline(&large)]));
    let named = &of("session-read-media-refs", "tool")[0][0]["functionResponse"];
    assert_eq!(named["response"], json!({"output": "SEEN"}));
    assert_eq!(
        named["parts"][1]["inlineData"]["sha256"],
        sha256_hex(&large)
    );
    let plain = of("session-read", "tool")[0][0]["functionResponse"].clone();
    assert!(plain.get("parts").is_none(), "{plain}");
    let text = plain["response"]["output"].as_str().unwrap();
    assert_eq!(text.matches("[media not shown: ").count(), 2, "{text}");
    // The digest that a read of references gives is the one of the message with the bytes.
    let whole = messages(&before, "session-read-blocks");
    let described = messages(&before, "session-read-descriptors");
    assert_eq!(whole.len(), described.len());
    for (whole, described) in whole.iter().zip(described) {
        let pictures = whole["message"].to_string().contains("inlineData");
        if pictures {
            let digest = content_digest(&whole["message"]);
            assert_eq!(described["digest"], digest, "{}", whole["mid"]);
        }
    }
    let rows = messages(&before, "session-history-display");
    let files: Vec<&Value> = rows
        .iter()
        .flat_map(|row| row["row"]["parts"].as_array().unwrap())
        .flat_map(|part| match part["type"].as_str() {
            Some("file") => vec![part],
            _ => part["files"].as_array().into_iter().flatten().collect(),
        })
        .collect();
    assert_eq!(files.len(), 4, "{rows:?}");
    let pictures = [&red, &blue, &large, &green];
    let mut samples = Vec::new();
    for picture in pictures {
        samples.push(media(&module, &reader, picture).await);
    }

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_PICTURES") {
        let mut described: Vec<(&str, &Value, Value)> = vec![
            ("role-describe", &describe_request, describe),
            ("session-subscribe", &subscribe_request, json!(frames)),
            ("session-upload-begin", &first[0].0, first[0].1.clone()),
            ("session-upload-append", &first[1].0, first[1].1.clone()),
            ("session-upload-commit", &first[2].0, first[2].1.clone()),
            (
                "session-media-read-person",
                &samples[0].0,
                samples[0].1.clone(),
            ),
            (
                "session-media-read-tool",
                &samples[1].0,
                samples[1].1.clone(),
            ),
        ];
        let send = request("session.send", send);
        described.push(("session-send", &send, sent));
        described.extend(
            before
                .iter()
                .filter(|(name, ..)| *name != "session-read-blocks")
                .map(|(name, request, answer)| (*name, request, answer.clone())),
        );
        write_samples(Path::new(&dir), README, &described);
    }

    // A new module and a new agent give the readers and the model the same.
    let session = session_of(&module, &owner);
    let file = history::path(&process::home(&session.folder), session.native);
    let decoder = module.host.decoder().await.unwrap().1.clone();
    drop((session, route));
    module.stop().await;
    let module = rig.start().await;
    module.runner.background_recovery().await;
    let again = |then: Vec<(&'static str, Value, Value)>| {
        for ((name, _, old), (_, _, new)) in before.iter().zip(&then) {
            let old = old["messages"].as_array().unwrap();
            assert_eq!(
                &new["messages"].as_array().unwrap()[..old.len()],
                old,
                "{name}"
            );
        }
    };
    again(reads(&module, &reader).await);
    let run = module
        .start_run_planned(&owner, "after", "After a restart.", planned.clone())
        .await;
    let ended = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let next = planners_from(&rig, 0);
    let next = next.last().unwrap()["contents"].as_array().unwrap();
    assert_eq!(next[..contents.len()], contents, "an old message changed");
    module.stop().await;

    // The agent now empties the steps that held the pictures.
    super::kept_steps::fill(&file, &decoder);
    let module = rig.start().await;
    module.runner.background_recovery().await;
    let run = module
        .start_run_planned(&owner, "emptied", "Please list the labels.", planned)
        .await;
    let ended = settle(&module.runner, &owner, &run, 90).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let agent = rusqlite::Connection::open(&file).unwrap();
    let emptied: i64 = agent
        .query_row(
            "SELECT count(*) FROM steps WHERE status=5 AND step_type=132",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(emptied > 0, "the agent kept the tool's step");
    let after = reads(&module, &reader).await;
    again(after);
    for picture in pictures {
        media(&module, &reader, picture).await;
    }

    // With the agent's files gone the chat still reads, and only the bytes are missing.
    let folder = session_of(&module, &owner).folder.clone();
    let brain = process::home(&folder).join(".gemini/antigravity-cli/brain");
    std::fs::remove_dir_all(brain).unwrap();
    let gone = reads(&module, &reader).await;
    for name in [
        "session-read",
        "session-read-media-refs",
        "session-history-display",
    ] {
        let old = messages(&before, name);
        assert_eq!(&messages(&gone, name)[..old.len()], old, "{name}");
    }
    let params = json!({"sha256": sha256_hex(&large), "offset": 0, "length": 100});
    let read = request("session.media_read", params).to_string();
    let missing = Box::pin(module.runner.dispatch(&reader, read.as_bytes())).await;
    assert_eq!(missing.unwrap_err().code, "unknown_media");
    module.stop().await;
}

/// A tool's lossless WebP reaches the model as the tool gave it, though the agent keeps pictures
/// in files of its own in between.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_hands_on_the_webp_of_a_tool_as_it_is() {
    use crate::tests::tool_media_refs::{check_webp_reached, WEBP};
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    tools.add_permits(10);
    let module = rig.start().await;
    let owner = rig.binding();
    let picture = json!({"type": "image", "mimeType": "image/webp", "data": STANDARD.encode(WEBP)});
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content": [{"type": "text", "text": "SEEN"}, picture]}),
    );
    let run = module
        .start_run_planned(&owner, "look", PROMPT, plan())
        .await;
    let ended = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    check_webp_reached(&planners_from(&rig, 0));
}

/// In a chat whose history a compaction provider renders, the model gets the same pictures and
/// the provider reads them as attachments.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_gives_pictures_to_the_compaction_provider() {
    let rig = Rig::new();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    let module = rig.start().await;
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let owner = rig.binding();
    let (red, blue, large) = (bytes(RED), bytes(BLUE), large());
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content": [{"type": "text", "text": "SEEN"}, image(&blue), image(&large)]}),
    );
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let run = module
        .start_run_planned(&owner, "hello", "Hello.", managed.clone())
        .await;
    let ended = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let photo = upload(&module, &owner, RED).await;
    let send = json!({"send_id": "look", "prompt": PROMPT, "content": uploaded(&photo),
        "model": {"provider": "google", "model": AGENT_MODEL}, "plan": managed});
    let run = module.start_run_with(&owner, send).await;
    let ended = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");

    let planners = planners_from(&rig, 0);
    let contents = &planners.last().unwrap()["contents"];
    let parts: Vec<&Value> = contents
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|item| item["parts"].as_array().unwrap())
        .collect();
    let shown: Vec<&&Value> = parts
        .iter()
        .filter(|part| part.get("inlineData").is_some())
        .collect();
    assert_eq!(shown, [&&inline(&red)]);
    let result = parts
        .iter()
        .find_map(|part| part.get("functionResponse"))
        .unwrap();
    let output = result["response"]["output"].as_str().unwrap();
    assert!(output.ends_with("SEEN"), "{output}");
    assert_eq!(result["parts"], json!([inline(&blue), inline(&large)]));

    let params = json!({"select": {"by": "after"}, "detail": "full"});
    let entries = module
        .call(&provider(&owner), "session.entries", params.clone())
        .await;
    without_paths(&rig, &[("session-entries", Value::Null, entries.clone())]);
    let parts: Vec<&Value> = entries["entries"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["parts"].as_array().unwrap())
        .collect();
    let photos = parts.iter().filter(|part| part["kind"] == "file").count();
    assert_eq!(photos, 1, "{entries}");
    let call = parts.iter().find(|part| part["kind"] == "tool").unwrap();
    assert_eq!(call["output"], "SEEN", "{call}");
    assert_eq!(call["attachments"].as_array().unwrap().len(), 2, "{call}");
    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_PICTURES") {
        let request = request("session.entries", params);
        let dir = Path::new(&dir).with_extension("entries");
        write_samples(&dir, README, &[("session-entries", &request, entries)]);
    }
    module.stop().await;
}
