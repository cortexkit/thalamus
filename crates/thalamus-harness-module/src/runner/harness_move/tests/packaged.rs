//! Chats that leave Antigravity and Pi: their messages in use travel in the package that the
//! export writes, through all calls of a switch.
use super::super::border::{entries, make_movable, mapped, numbers};
use super::*;
use crate::runner::harness_move::agy;
use crate::runner::host::PI;
use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
use crate::runner::store::harness_content::{entry_digest, served_message};
use cortexkit_role_compaction::move_list::{check, MoveList as SealedList};
use cortexkit_role_compaction::part::{PartBody, ToolStatus};
use cortexkit_role_compaction::read::Entry;

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
/// Reasoning that Google signed, and its signature.
pub(super) const GOOGLES: [&str; 2] = ["GOOGLES-THOUGHT", "R29vZ2xlcy1zaWduYXR1cmU="];
/// Reasoning that the Claude model of these tests' destinations signed.
pub(super) const CLAUDES: [&str; 2] = ["CLAUDES-THOUGHT", "Q2xhdWRlcy1zaWduYXR1cmU="];

const PAIRS: [(&str, &str); 6] = [
    (ANTIGRAVITY, OPENCODE2),
    (ANTIGRAVITY, CLAUDE_CODE),
    (PI, OPENCODE2),
    (PI, CLAUDE_CODE),
    (PI, ANTIGRAVITY),
    (ANTIGRAVITY, PI),
];

/// Antigravity's own store. It has emptied a step that is still in use, and the reader gives
/// the saved copy of it.
pub(super) struct Steps(Arc<WindowHost>);

impl Steps {
    pub(super) fn new(rows: Arc<WindowHost>) -> Self {
        Self(rows)
    }
}

impl HarnessContent for Steps {
    fn profile(&self) -> &'static str {
        crate::compaction::serializer_profile(ANTIGRAVITY).unwrap()
    }
    fn messages(&self, mids: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        let rows = self.0.rows.lock().unwrap();
        let named = rows
            .iter()
            .filter(|row| mids.contains(&row["id"].as_str().unwrap()));
        Ok(named
            .map(|row| (row["id"].as_str().unwrap().to_owned(), saved_copy(row)))
            .collect())
    }
    fn thinking(&self, message: &Value) -> Result<Option<String>, String> {
        let rows = self.0.rows.lock().unwrap();
        let row = rows.iter().find(|row| row["id"] == message["id"]);
        Ok(row.and_then(|row| Some(row["thinking"].as_str()?.to_owned())))
    }
    fn step_picture(&self, mid: &str, place: usize) -> Result<Option<Vec<u8>>, String> {
        *PICTURES_READ
            .lock()
            .unwrap()
            .entry(Arc::as_ptr(&self.0) as usize)
            .or_default() += 1;
        let rows = self.0.rows.lock().unwrap();
        let row = rows.iter().find(|row| row["id"] == mid);
        Ok(row.and_then(|row| bytes_of(&row["pictures"][place])))
    }
}

/// How many pictures were read from each chat's agent.
static PICTURES_READ: std::sync::Mutex<BTreeMap<usize, usize>> =
    std::sync::Mutex::new(BTreeMap::new());

fn bytes_of(picture: &Value) -> Option<Vec<u8>> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    STANDARD.decode(picture["data"].as_str()?).ok()
}

/// `row` as Antigravity's journal gives it to every reader: an emptied step with the parts of
/// its saved copy, and without the thinking that the agent stores beside the parts.
pub(super) fn saved_copy(row: &Value) -> Value {
    let mut row = row.clone();
    row.as_object_mut().unwrap().remove("thinking");
    row.as_object_mut().unwrap().remove("pictures");
    if let Some(saved) = row.as_object_mut().unwrap().remove("saved_parts") {
        row["parts"] = saved;
    }
    row
}

/// Two short turns, and then what a chat can hold: photos in a prompt and in a result, two
/// results stored in the other order, a prompt in the middle of a turn, a call id used again
/// for a call that fails, a message that shows nothing, a call without a result, and signed
/// reasoning.
pub(super) fn steps() -> Vec<Value> {
    let step = |at: usize, role: &str, kind: &str, parts: Value| {
        json!({"id":format!("step-{at}"),"role":role,"kind":kind,"status":3,
            "stepDigest":format!("sample-{at}"),"createdAt":1_000 + 10 * at,"parts":parts})
    };
    let said = |at: usize, text: String| {
        let (role, kind) = [("user", "prompt"), ("model", "model")][at % 2];
        step(at, role, kind, json!([{ "text": text }]))
    };
    let call = |id: &str| {
        json!({"functionCall":{"id":id,"name":"mcp_thalamus_read","args":{"path":id}},
            "thoughtSignature":GOOGLES[1]})
    };
    let result = |at: usize, id: &str, response: Value| {
        let parts = json!([{"functionResponse":{"id":id,"name":"mcp_thalamus_read",
            "response":response}}]);
        step(at, "user", "tool", parts)
    };
    let mut rows: Vec<Value> = (0..4).map(|at| said(at, format!("closed {at}"))).collect();
    let mut emptied = step(5, "model", "model", json!([]));
    emptied["saved_parts"] = json!([
        {"text":GOOGLES[0],"thought":true,"thoughtSignature":GOOGLES[1]},
        {"text":"I'll look."}, call("again"), call("other")
    ]);
    rows.extend([
        step(
            4,
            "user",
            "prompt",
            json!([{"text":"What is this?"},{"inlineData":{"mimeType":"image/png","data":PNG}}]),
        ),
        emptied,
        result(6, "other", json!({"output":"the other result"})),
        result(7, "again", json!({"output":"the first result"})),
        step(8, "user", "prompt", json!([{"text":"Look closer."}])),
        step(9, "model", "model", json!([call("again")])),
        result(10, "again", json!({"error":"it failed"})),
        step(11, "system", "other", json!([])),
        step(12, "model", "model", json!([call("open")])),
        step(13, "user", "prompt", json!([{"text":"And now?"}])),
        step(14, "model", "model", json!([{"text":"It is a dot."}])),
        step(15, "user", "prompt", json!([{"text":"Thanks."}])),
        step(16, "model", "model", json!([{"text":"Any time."}])),
    ]);
    rows
}

/// The same chat in Pi, whose results can hold a photo. Pi keeps who made a reply's signature.
pub(super) fn journal() -> Vec<Value> {
    use crate::runner::compaction::rig::pi_row;
    let row = |at: usize, message: Value| pi_row(at, 1_000 + 10 * at as u64, message);
    let photo = json!({"type":"image","data":PNG,"mimeType":"image/png"});
    let said = |at: usize, text: &str| {
        let role = ["user", "assistant"][at % 2];
        row(
            at,
            json!({"role":role,"timestamp":1,"content":[{"type":"text","text":text}]}),
        )
    };
    let call = |id: &str| json!({"type":"toolCall","id":id,"name":"read","arguments":{"path":id}});
    let thought = |[text, signature]: [&str; 2]| json!({"type":"thinking","thinking":text,"thinkingSignature":signature});
    let reply = |at: usize, claudes: bool, content: Value| {
        let (provider, api, model) = if claudes {
            ("anthropic", "anthropic-messages", "claude-haiku-5-5")
        } else {
            ("google", "google-generative-ai", "gemini-3-pro")
        };
        row(
            at,
            json!({"role":"assistant","stopReason":"toolUse","timestamp":1,"provider":provider,
                "api":api,"model":model,"content":content}),
        )
    };
    let result = |at: usize, id: &str, content: Value, error: bool| {
        row(
            at,
            json!({"role":"toolResult","toolCallId":id,"toolName":"read","content":content,
                "isError":error,"timestamp":1}),
        )
    };
    let words = |text: &str| json!({"type":"text","text":text});
    let mut rows: Vec<Value> = (0..4).map(|at| said(at, &format!("closed {at}"))).collect();
    rows.extend([
        row(
            4,
            json!({"role":"user","timestamp":1,"content":[words("What is this?"), photo]}),
        ),
        reply(
            5,
            true,
            json!([
                thought(CLAUDES),
                words("I'll look."),
                call("again"),
                call("other")
            ]),
        ),
        result(6, "other", json!([words("the other result"), photo]), false),
        result(7, "again", json!([words("the first result")]), false),
        row(
            8,
            json!({"role":"user","timestamp":1,"content":[words("Look closer.")]}),
        ),
        reply(9, false, json!([thought(GOOGLES), call("again")])),
        result(10, "again", json!([words("it failed")]), true),
        row(11, json!({"role":"user","timestamp":1,"content":[]})),
        reply(12, false, json!([call("open")])),
        row(
            13,
            json!({"role":"user","timestamp":1,"content":[words("And now?")]}),
        ),
        reply(14, true, json!([words("It is a dot.")])),
        row(
            15,
            json!({"role":"user","timestamp":1,"content":[words("Thanks.")]}),
        ),
        reply(16, true, json!([words("Any time.")])),
    ]);
    rows
}

/// Take the host's rows into the index of the rig's session, whichever harness it is on. Rows
/// that are there already stay as they are.
pub(super) fn index(rig: &Rig, harness: &str, reader: Option<&Steps>) {
    let profile = crate::compaction::serializer_profile(harness).unwrap();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let rows: Vec<Value> = {
        let listed = rig.host.rows.lock().unwrap().clone();
        let ids: Vec<&str> = listed
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect();
        match reader {
            Some(reader) => {
                let mut saved = reader.messages(&ids).unwrap();
                ids.iter().map(|id| saved.remove(*id).unwrap()).collect()
            }
            None => listed.clone(),
        }
    };
    let bodies: Vec<_> = rows
        .iter()
        .map(|row| {
            let body = served_message(profile, session.replies().newest(), row).unwrap();
            let role = row["message"]["role"].as_str().or(row["role"].as_str());
            let role = match role.unwrap() {
                "model" => "assistant",
                "toolResult" => "tool",
                role => role,
            };
            let mid = row["id"].as_str().unwrap();
            (mid, body.to_string(), entry_digest(&body), role)
        })
        .collect();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.create_lineage(&session.lineage)?;
            let mut new = Vec::new();
            for (row, at) in bodies.iter().zip(1_000..) {
                if tx.entry_ordinal(&session.lineage, row.0)?.is_none() {
                    new.push((row, at));
                }
            }
            let inputs: Vec<_> = new
                .into_iter()
                .map(|((mid, raw, digest, role), at)| EntryInput {
                    mid,
                    raw,
                    written_at: at,
                    role,
                    parent_mid: None,
                    origin: "host",
                    host_semantic_digest: digest,
                    entry_digest: digest,
                    run_id: None,
                    delivered_as: None,
                    anchor_mid: None,
                    tag_rendered: false,
                })
                .collect();
            tx.append_entries_as(
                profile,
                &session.lineage,
                &inputs,
                SourceCheckpoint::default(),
            )
        })
        .unwrap();
    if reader.is_some() {
        keep_pictures(rig, &rows);
    }
}

/// Keep what intake keeps of the pictures of `rows`, which the host's own rows name.
fn keep_pictures(rig: &Rig, rows: &[Value]) {
    use crate::runner::step_pictures::{Held, Owner, StepPictures};
    let named = rig.host.rows.lock().unwrap().clone();
    for (row, named) in rows.iter().zip(&named) {
        let pictures = named["pictures"].as_array().into_iter().flatten();
        let held: Vec<Held> = pictures
            .map(|picture| Held {
                mime: "image/png".into(),
                bytes: bytes_of(picture).unwrap(),
                line: picture["line"].as_u64().map(|line| line as usize),
            })
            .collect();
        let owner = match row["kind"].as_str() {
            Some("tool") => Owner::Tool,
            _ => Owner::Person,
        };
        let Some(found) = StepPictures::of(row, owner, &held) else {
            continue;
        };
        let (mid, digest) = (row["id"].as_str().unwrap(), entry_digest(row));
        rig.runner
            .store
            .write(&rig.key, |tx| tx.put_step_pictures(mid, &digest, &found))
            .unwrap();
        // The runner keeps no body of an open chat's step: each read takes it from the agent.
        rig.runner
            .move_store_for_test()
            .with_conn(|c| {
                c.execute(
                    "UPDATE harness_runner_entry SET raw=NULL WHERE session_ref=?1 AND mid=?2",
                    [rig.key.as_str(), mid],
                )
            })
            .unwrap();
    }
}

const RED: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEElEQVR4nGO4IycHRAwQCgAhpgRhTxp8CQAAAABJRU5ErkJggg==";
const BLUE: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEElEQVR4nGOQk7sDRAwQCgAbtgRhi9/FKQAAAABJRU5ErkJggg==";

/// [`steps`] with a person's picture among the closed messages and a tool's among those in
/// use. The agent has both outside the bodies, and its line names the tool's.
fn pictured() -> Vec<Value> {
    let mut rows = steps();
    rows[2]["pictures"] = json!([{ "data": RED }]);
    let line =
        "[Resource offloaded to file:///home/agent/brain/c/.system_generated/steps/6/media_0.png]";
    let response = &mut rows[6]["parts"][0]["functionResponse"]["response"];
    response["output"] = json!(format!("the other result\n{line}"));
    rows[6]["pictures"] = json!([{"data": BLUE, "line": 1}]);
    rows
}

/// A read that asks for references, and a plain one, take no picture from the agent. Only the
/// bytes of one do.
#[tokio::test]
async fn reads_name_pictures_without_reading_them() {
    let (_world, rig) = leaving(ANTIGRAVITY, pictured(), 13).await;
    let owner = owner_of(&rig);
    let read_so_far = || {
        let key = Arc::as_ptr(&rig.host) as usize;
        PICTURES_READ
            .lock()
            .unwrap()
            .get(&key)
            .copied()
            .unwrap_or(0)
    };
    let before = read_so_far();
    let read = async |method: &str, more: Value| {
        let mut params = json!({"limit": 100});
        params
            .as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        let answer = dispatch(&rig.runner, &owner, method, params).await.unwrap();
        assert!(
            !answer.to_string().contains("file://"),
            "{method}: {answer}"
        );
        answer
    };
    let plain = read("session.read", json!({})).await;
    let refs = json!({"media": "media_refs", "tool_media": "refs"});
    let named = read("session.read", refs).await;
    let described = read("session.read", json!({"media": "descriptors"})).await;
    let rows = read("session.history", json!({"form": "display"})).await;
    let entries = json!({"select": {"by": "after"}, "detail": "full"});
    let entries = dispatch(&rig.runner, &rig.provider, "session.entries", entries)
        .await
        .unwrap();
    assert!(!entries.to_string().contains("file://"), "{entries}");
    assert_eq!(
        read_so_far(),
        before,
        "a read of names took a picture's bytes"
    );

    let digest = |data: &str| {
        cortexkit_role_llm_runner::content_digest::sha256_hex(
            &bytes_of(&json!({ "data": data })).unwrap(),
        )
    };
    let result =
        |page: &Value| page["messages"][6]["message"]["parts"][0]["functionResponse"].clone();
    for page in [&named, &described] {
        assert_eq!(
            page["messages"][2]["message"]["parts"][1]["inlineData"]["sha256"],
            digest(RED)
        );
        assert_eq!(
            result(page)["parts"][0]["inlineData"]["sha256"],
            digest(BLUE)
        );
        assert_eq!(result(page)["response"]["output"], "the other result");
    }
    assert!(result(&plain).get("parts").is_none(), "{plain}");
    assert_eq!(
        rows["messages"][6]["row"]["parts"][0]["files"][0]["media"]["sha256"],
        digest(BLUE)
    );
    let calls = entries["entries"][5]["parts"].as_array().unwrap();
    let other = calls
        .iter()
        .find(|part| part["call_id"] == "other")
        .unwrap();
    assert_eq!(other["output"], "the other result", "{other}");
    assert_eq!(other["attachments"].as_array().unwrap().len(), 1, "{other}");
    // A step without rows is served as it always was.
    assert_eq!(plain["messages"][7], named["messages"][7]);

    let whole = read("session.read", json!({"media": "blocks"})).await;
    assert_eq!(result(&whole)["parts"][0]["inlineData"]["data"], BLUE);
    // The digest that a read of references gives is the one of the message with the bytes.
    for at in [2, 6] {
        assert_eq!(
            described["messages"][at]["digest"],
            cortexkit_role_llm_runner::content_digest::content_digest(
                &whole["messages"][at]["message"]
            )
        );
    }
    assert_eq!(read_so_far(), before + 2);
}

/// The chat takes its pictures along as pictures, into the package and into the sealed files.
/// The agent's own copies can go afterwards.
#[tokio::test]
async fn pictures_leave_antigravity_with_the_chat_and_outlast_its_files() {
    let (system, tools) = surface();
    for shape in [Shape::Opencode2, Shape::ClaudeCode, Shape::Pi] {
        let to = shape.harness();
        let (mut world, mut first) = leaving(ANTIGRAVITY, pictured(), 13).await;
        let moved = move_chat(&mut world, &mut first, "one", to).await;
        for row in first.host.rows.lock().unwrap().iter_mut() {
            row.as_object_mut().unwrap().remove("pictures");
        }
        let border = border_of(&moved.frozen);
        let (text, staged) = staged_entries(&world, &moved.intent, to, border);
        assert_eq!(photos_of(&staged), (1, 1), "{to}");
        assert!(text.contains(BLUE), "{to}: the picture's bytes: {text}");
        assert!(
            !text.contains("file://") && !text.contains("/brain/"),
            "{to}: {text}"
        );

        let mut second = chat_at(&world, &first, shape, &moved.intent, &moved.view);
        second.step(&system, &tools).await;
        let owner = owner_of(&second);
        let read = closed_messages(&second.runner, &owner, border).await;
        let closed = json!(read).to_string();
        assert!(!closed.contains("file://"), "{to}: {closed}");
        let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(
            &bytes_of(&json!({ "data": RED })).unwrap(),
        );
        assert!(closed.contains(&sha256[..12]), "{to}: {closed}");
        let params = json!({"sha256": sha256, "offset": 0, "length": 1_000});
        let media = dispatch(&second.runner, &owner, "session.media_read", params)
            .await
            .unwrap();
        assert_eq!(media["data"], RED, "{to}");
    }
}

/// A chat can change its program although nobody has the picture of an older message any more. The
/// message names it as before, and whoever asks for its bytes is told that there are none.
#[tokio::test]
async fn a_chat_leaves_with_an_older_picture_that_is_gone() {
    let (system, tools) = surface();
    for shape in [Shape::Opencode2, Shape::ClaudeCode, Shape::Pi] {
        let to = shape.harness();
        let (mut world, mut first) = leaving(ANTIGRAVITY, pictured(), 13).await;
        first.host.rows.lock().unwrap()[2]
            .as_object_mut()
            .unwrap()
            .remove("pictures");
        let moved = move_chat(&mut world, &mut first, "one", to).await;
        let border = border_of(&moved.frozen);
        let mut second = chat_at(&world, &first, shape, &moved.intent, &moved.view);
        second.step(&system, &tools).await;
        let owner = owner_of(&second);
        let read = closed_messages(&second.runner, &owner, border).await;
        let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(
            &bytes_of(&json!({ "data": RED })).unwrap(),
        );
        let closed = json!(read).to_string();
        assert!(closed.contains(&sha256[..12]), "{to}: {closed}");
        let params = json!({"sha256": sha256, "offset": 0, "length": 1_000});
        let refused = dispatch(&second.runner, &owner, "session.media_read", params)
            .await
            .unwrap_err();
        assert_eq!(refused.code, "unknown_media", "{to}");
    }
}

/// A chat on `harness` that holds `rows`, under a view that covers all but the newest `kept`.
pub(super) async fn leaving(harness: &'static str, rows: Vec<Value>, kept: usize) -> (World, Rig) {
    crate::runner_assembly::use_for_stand_in();
    let mut rig = Rig::new(Shape::Pi, rows).await;
    let mut session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.provider.identity.harness = harness.into();
    rig.key = rig.provider.session_ref().unwrap();
    session.harness = harness.into();
    session.lineage_generation = LINEAGE;
    session.lineage = crate::runner::lineage::lineage_id(&rig.key, LINEAGE);
    session.launch.session_ref.clone_from(&rig.key);

    let mut harnesses: BTreeMap<&'static str, Arc<Harness>> =
        [OPENCODE2, CLAUDE_CODE, ANTIGRAVITY, PI]
            .into_iter()
            .map(|name| (name, harness_of(Shape::Opencode2, Default::default())))
            .collect();
    harnesses.insert(harness, harness_of(Shape::Pi, rig.host.clone()));
    let world = World {
        store: rig.runner.move_store_for_test(),
        harnesses,
        moves: Moves::default(),
        vault: Arc::default(),
        folder: tempfile::tempdir().unwrap(),
        mc: rig.mc.clone(),
        tools: FakeProvider::with_modules(&["prefrontal-core"]),
        available_archive_bytes: None,
        claude: Vec::new(),
        antigravity: (harness == ANTIGRAVITY).then(|| (rig.key.clone(), rig.host.clone())),
        clock: Arc::new(std::sync::atomic::AtomicU64::new(rig.runner.now())),
        other: Arc::default(),
    };
    let project = world.root().join("project");
    std::fs::create_dir_all(&project).unwrap();
    session.project_root = project.to_str().unwrap().to_owned();
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    rig.runner = world.runner();
    let steps = Steps(rig.host.clone());
    index(&rig, harness, (harness == ANTIGRAVITY).then_some(&steps));
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    rig.hand_over(kept).await;
    rig.step(&system, &tools).await;
    make_movable(&rig);
    rig.runner = world.runner();
    (world, rig)
}

/// The chat of these tests on `harness`. Its view cuts at the second answer, so the prompt
/// before it is the border, and the 14 messages from that answer on are in use.
async fn sample(harness: &'static str) -> (World, Rig) {
    let rows = if harness == PI { journal() } else { steps() };
    leaving(harness, rows, 13).await
}

pub(super) fn list_of(world: &World, intent: &Intent) -> SealedList {
    let files = Files::new(&world.root(), intent, hosts());
    serde_json::from_slice(&std::fs::read(&files.list).unwrap()).unwrap()
}

fn direction(to: &str) -> Direction {
    match to {
        OPENCODE2 => Direction::ToOpenCode,
        CLAUDE_CODE => Direction::ToClaude,
        PI => Direction::ToPi,
        _ => Direction::ToAntigravity,
    }
}

/// The messages that were staged on `to`, as that harness's own mapping reads them.
fn staged_entries(world: &World, intent: &Intent, to: &str, border: u64) -> (String, Vec<Entry>) {
    let rows = match to {
        CLAUDE_CODE => {
            let files = Files::new(&world.root(), intent, hosts());
            journal_rows(&std::fs::read(files.file.unwrap()).unwrap())
        }
        PI => {
            let files = Files::new(&world.root(), intent, hosts());
            pi_rows(&std::fs::read(files.file.unwrap()).unwrap())
        }
        OPENCODE2 => world.moves.opencode.lock().unwrap()[&intent.native()]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["type"] != "compaction")
            .cloned()
            .collect(),
        _ => world.moves.antigravity.lock().unwrap()[&intent.id]
            .iter()
            .enumerate()
            .map(|(at, step)| {
                let step = serde_json::from_value(step.clone()).unwrap();
                agy::body(&format!("step-{at}"), &step)
            })
            .collect(),
    };
    let entries = mapped(direction(to), &rows, border + 1, 0);
    (json!(rows).to_string(), entries)
}

/// The list as `[role, part ids, [source, [part, to]]]`, with sources counted from the border.
fn origins(list: &SealedList) -> Vec<Value> {
    let from = list.sealed_through.ordinal;
    let rows = list.messages.iter();
    rows.map(|row| {
        let parts: Vec<_> = row.entry.parts.iter().map(|part| &part.id).collect();
        let sources = row.source.iter().flatten();
        let sources: Vec<_> = sources
            .map(|source| {
                let parts: Vec<_> = source
                    .parts
                    .iter()
                    .map(|part| match &part.attachments {
                        None => json!([part.id, part.to]),
                        Some(files) => {
                            let files = files.iter().map(|file| json!([file.id, file.to]));
                            json!([part.id, part.to, files.collect::<Vec<_>>()])
                        }
                    })
                    .collect();
                json!([source.ordinal - from, parts])
            })
            .collect();
        json!([row.entry.role, parts, sources])
    })
    .collect()
}

/// Every message in use is named once and in order, and in it every part of the source once,
/// under the id that the source's own reads give it.
fn assert_all_named(case: &str, list: &SealedList, source: &[Value]) {
    let border = list.sealed_through.ordinal;
    let mut named: BTreeMap<u64, Vec<&str>> = BTreeMap::new();
    for entry in list
        .messages
        .iter()
        .flat_map(|row| row.source.iter().flatten())
    {
        let own = named.entry(entry.ordinal).or_default();
        own.extend(entry.parts.iter().map(|part| part.id.as_str()));
    }
    let in_use = source
        .iter()
        .filter(|entry| entry["ordinal"].as_u64() > Some(border));
    let expected: BTreeMap<u64, Vec<&str>> = in_use
        .map(|entry| {
            let parts = entry["parts"].as_array().unwrap().iter();
            let parts = parts.map(|part| part["id"].as_str().unwrap());
            (entry["ordinal"].as_u64().unwrap(), parts.collect())
        })
        .collect();
    assert_eq!(named, expected, "{case}");
}

/// Each finished or open call as `(id, status, output)`, in order.
fn calls_of(entries: &[Entry]) -> Vec<(String, ToolStatus, String)> {
    entries
        .iter()
        .flat_map(|entry| &entry.parts)
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some((
                tool.call_id.clone(),
                tool.status.clone(),
                tool.output.as_deref().unwrap_or_default().to_owned(),
            )),
            _ => None,
        })
        .collect()
}

fn photos_of(entries: &[Entry]) -> (usize, usize) {
    let parts = entries.iter().flat_map(|entry| &entry.parts);
    parts.fold((0, 0), |(prompts, results), part| match &part.body {
        PartBody::File(_) => (prompts + 1, results),
        PartBody::Tool(tool) => (prompts, results + tool.attachments().len()),
        _ => (prompts, results),
    })
}

/// What the list says for each pair. Message 1 is the answer at the cut, 2 the prompt with the
/// photo, 3 the reply with two calls, whose results are in 4 and 5, 6 the prompt in the middle
/// of the turn, 7 the call that fails with its result in 8, 9 shows nothing, and 10 has the
/// call without a result.
fn expected_origins(from: &str, to: &str) -> Value {
    // Reasoning stays behind unless the destination's model signed it. Only the Pi chat has a
    // thought that Claude signed; Antigravity's are all signed by Google.
    let thought = |to: Value| if from == PI { to } else { json!([]) };
    let failed = |call: Value| match from {
        PI => json!([7, [["0", []], call]]),
        _ => json!([7, [call]]),
    };
    let last = |text: &str| {
        [
            json!(["assistant", ["0"], [[12, [["0", ["0"]]]]]]),
            json!(["user", [text], [[13, [["0", [text]]]]]]),
            json!(["assistant", ["0"], [[14, [["0", ["0"]]]]]]),
        ]
    };
    let mut rows = vec![json!(["assistant", ["0"], [[1, [["0", ["0"]]]]]])];
    match to {
        OPENCODE2 => {
            let two = match from {
                PI => json!([
                    ["0", ["0"]],
                    ["1", ["1"]],
                    ["again", ["2"]],
                    ["other", ["3"]]
                ]),
                _ => json!([["0", []], ["1", ["0"]], ["again", ["1"]], ["other", ["2"]]]),
            };
            let parts: &[&str] = if from == PI {
                &["0", "1", "2", "3"]
            } else {
                &["0", "1", "2"]
            };
            rows.extend([
                json!([
                    "user",
                    ["text", "file:0"],
                    [[2, [["0", ["text"]], ["1", ["file:0"]]]]]
                ]),
                json!(["assistant", parts, [[3, two], [4, []], [5, []]]]),
                json!(["user", ["text"], [[6, [["0", ["text"]]]]]]),
                json!([
                    "assistant",
                    ["0"],
                    [failed(json!(["again", ["0"]])), [8, []], [9, []]]
                ]),
                json!(["assistant", ["0"], [[10, [["open", ["0"]]]]]]),
                json!(["user", ["text"], [[11, [["0", ["text"]]]]]]),
            ]);
            rows.extend(last("text"));
        }
        CLAUDE_CODE => {
            let parts: &[&str] = match from {
                PI => &["0", "1", "again", "other"],
                _ => &["0", "again", "other"],
            };
            let words = if from == PI { "1" } else { "0" };
            rows.extend([
                json!(["user", ["0", "1"], [[2, [["0", ["0"]], ["1", ["1"]]]]]]),
                json!([
                    "assistant",
                    parts,
                    [[
                        3,
                        [
                            ["0", thought(json!(["0"]))],
                            ["1", [words]],
                            ["again", ["again"]],
                            ["other", ["other"]]
                        ]
                    ]]
                ]),
                json!(["user", [], [[4, []], [5, []]]]),
                json!(["user", ["0"], [[6, [["0", ["0"]]]]]]),
                json!([
                    "assistant",
                    ["again"],
                    [failed(json!(["again", ["again"]]))]
                ]),
                json!(["user", [], [[8, []], [9, []]]]),
                json!(["assistant", ["open"], [[10, [["open", ["open"]]]]]]),
            ]);
            // Pi tells the model that the call got no result.
            if from == PI {
                rows.push(json!(["user", [], [[10, []]]]));
            }
            rows.push(json!(["user", ["0"], [[11, [["0", ["0"]]]]]]));
            rows.extend(last("0"));
        }
        PI => {
            rows.extend([
                json!(["user", ["0", "1"], [[2, [["0", ["0"]], ["1", ["1"]]]]]]),
                json!([
                    "assistant",
                    ["0", "again", "other"],
                    [[
                        3,
                        [
                            ["0", []],
                            ["1", ["0"]],
                            ["again", ["again"]],
                            ["other", ["other"]]
                        ]
                    ]]
                ]),
                json!(["user", [], [[4, []]]]),
                json!(["user", [], [[5, []]]]),
                json!(["user", ["0"], [[6, [["0", ["0"]]]]]]),
                json!([
                    "assistant",
                    ["again"],
                    [failed(json!(["again", ["again"]]))]
                ]),
                json!(["user", [], [[8, []], [9, []]]]),
                // Pi answers the open call itself, in every request.
                json!(["assistant", ["open"], [[10, [["open", ["open"]]]]]]),
                json!(["user", ["0"], [[11, [["0", ["0"]]]]]]),
            ]);
            rows.extend(last("0"));
        }
        _ => {
            rows.extend([
                json!(["user", ["0", "1"], [[2, [["0", ["0"]], ["1", ["1"]]]]]]),
                json!([
                    "assistant",
                    ["0", "again", "other"],
                    [[
                        3,
                        [
                            ["0", []],
                            ["1", ["0"]],
                            ["again", ["again"]],
                            ["other", ["other"], [["1", ["0"]]]]
                        ]
                    ]]
                ]),
                json!(["user", [], [[4, []]]]),
                json!(["user", [], [[5, []]]]),
                json!(["user", ["0"], [[6, [["0", ["0"]]]]]]),
                json!([
                    "assistant",
                    ["again"],
                    [failed(json!(["again", ["again"]]))]
                ]),
                json!(["user", [], [[8, []], [9, []]]]),
                json!(["assistant", ["open"], [[10, [["open", ["open"]]]]]]),
                json!(["user", [], [[10, []]]]),
                json!(["user", ["0"], [[11, [["0", ["0"]]]]]]),
            ]);
            rows.extend(last("0"));
        }
    }
    json!(rows)
}

#[tokio::test]
async fn a_chat_leaves_antigravity_and_pi_with_everything_it_holds() {
    let mut differ = Vec::new();
    for (from, to) in PAIRS {
        let case = format!("{from} to {to}");
        let (mut world, mut rig) = sample(from).await;
        rig.runner.fill_numbers_now(&rig.key).await;
        let source = entries(&rig, json!({"by":"after"})).await.unwrap();
        let source = source["entries"].as_array().unwrap().clone();
        assert_eq!(source.len(), 17, "{case}");
        let moved = move_chat(&mut world, &mut rig, "one", to).await;
        assert_left(&rig).await;
        let border = border_of(&moved.frozen);
        assert_eq!(border, 3, "{case}");

        let list = list_of(&world, &moved.intent);
        check(&list).unwrap();
        assert_eq!(list.source_harness, from);
        assert_eq!(list.source_newest.ordinal, 17, "{case}");
        assert_all_named(&case, &list, &source);
        if json!(origins(&list)) != expected_origins(from, to) {
            differ.push(format!("{case}: {}", json!(origins(&list))));
        }

        let (text, staged) = staged_entries(&world, &moved.intent, to, border);
        assert_eq!(staged.len(), list.messages.len(), "{case}");
        // An id that the chat uses again names another call each time.
        let call =
            |id: &str, status: ToolStatus, output: &str| (id.to_owned(), status, output.to_owned());
        let calls = calls_of(&staged);
        assert_eq!(
            calls[0],
            call("again", ToolStatus::Completed, "the first result"),
            "{case}"
        );
        assert_eq!(calls[1].0, "other", "{case}");
        assert!(
            calls[1].2.starts_with("the other result"),
            "{case}: {calls:?}"
        );
        assert_eq!(calls[2].0, "again", "{case}");
        assert_eq!(calls[2].1, ToolStatus::Error, "{case}");
        assert!(calls[2].2.contains("it failed"), "{case}: {calls:?}");
        assert_eq!((calls.len(), calls[3].0.as_str()), (4, "open"), "{case}");
        let results = usize::from(from == PI);
        assert_eq!(photos_of(&staged), (1, results), "{case}");

        for secret in GOOGLES {
            assert!(!text.contains(secret), "{case}: Google's reasoning left it");
        }
        // The destination's model signed this reasoning, so it takes it back.
        let kept = from == PI && to != ANTIGRAVITY;
        for own in CLAUDES {
            assert_eq!(text.contains(own), kept, "{case}: {text}");
        }
        for words in [
            "What is this?",
            "I'll look.",
            "Look closer.",
            "And now?",
            "It is a dot.",
        ] {
            assert_eq!(text.matches(words).count(), 1, "{case}: {words}");
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// The destination serves the entries that the list promised, and reads the closed messages
/// that never moved.
#[tokio::test]
async fn the_new_chat_goes_on_from_what_the_list_says() {
    let (system, tools) = surface();
    for (from, shape) in [
        (ANTIGRAVITY, Shape::Opencode2),
        (ANTIGRAVITY, Shape::ClaudeCode),
        (ANTIGRAVITY, Shape::Pi),
        (PI, Shape::Opencode2),
        (PI, Shape::ClaudeCode),
    ] {
        let case = format!("{from} to {shape:?}");
        let (mut world, mut first) = sample(from).await;
        let ids = mids(&first);
        let moved = move_chat(&mut world, &mut first, "one", shape.harness()).await;
        let list = list_of(&world, &moved.intent);
        let border = border_of(&moved.frozen);
        let mut second = chat_at(&world, &first, shape, &moved.intent, &moved.view);
        second.step(&system, &tools).await;
        second.runner.fill_numbers_now(&second.key).await;
        let page = json!({"select":{"by":"after","after_ordinal":border},"detail":"compact"});
        let served = dispatch(&second.runner, &second.provider, "session.entries", page)
            .await
            .unwrap();
        let mut served = served["entries"].clone();
        for part in served
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .flat_map(|entry| entry["parts"].as_array_mut().unwrap())
        {
            part.as_object_mut().unwrap().remove("tokens");
        }
        let listed: Vec<_> = list.messages.iter().map(|row| json!(row.entry)).collect();
        for (served, listed) in served.as_array().unwrap().iter().zip(&listed) {
            let mut served = served.clone();
            let members = served.as_object_mut().unwrap();
            members.remove("reasoning_tokens");
            // The rig's clock runs behind the times in the sample's Pi journal, so these replies
            // look newer than the new session's first request.
            members.remove("generated_under");
            assert_eq!(&served, listed, "{case}");
        }
        assert_eq!(served.as_array().unwrap().len(), listed.len(), "{case}");
        let read = closed_messages(&second.runner, &owner_of(&second), border).await;
        let read: Vec<_> = read.into_iter().map(|row| row.1).collect();
        assert_eq!(read, ids[..border as usize], "{case}");
    }
}

/// The package is the source, so an import takes only the exported bytes, and staging leaves
/// nothing behind when it refuses.
#[tokio::test]
async fn an_import_refuses_a_package_that_changed_since_its_export() {
    let (world, rig) = sample(PI).await;
    let owner = owner_of(&rig);
    let frozen = freeze(&rig.runner, &owner, "one", OPENCODE2).await.unwrap();
    let request = export_request("one", &frozen);
    let package = call(&rig.runner, &owner, "harness_move.export", request)
        .await
        .unwrap();
    assert_eq!(package["entries"], 14);
    assert_eq!(package["media"]["count"], 1);
    let route = destination_route(&owner, OPENCODE2, "chat-one");
    let import = async |key: &str| {
        let mut request = import_request("one", OPENCODE2, &frozen, &package);
        request["request_key"] = json!(key);
        call(&rig.runner, &route, "harness_move.import", request).await
    };
    let file = find(&world.root(), "package.jsonl").remove(0);
    let stored = std::fs::read(&file).unwrap();
    let text = String::from_utf8(stored.clone()).unwrap();
    std::fs::write(&file, text.replace("Look closer.", "Look harder.")).unwrap();
    let refused = import("changed").await.unwrap_err();
    assert_eq!(refused.code, "harness_move_package_invalid");
    assert_eq!(refused.detail, Some(json!({"reason":"digest_mismatch"})));
    std::fs::write(&file, &stored).unwrap();

    let photo = std::fs::read_dir(file.parent().unwrap().join("media"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let bytes = std::fs::read(&photo).unwrap();
    let mut other = bytes.clone();
    other[40] ^= 1;
    std::fs::write(&photo, other).unwrap();
    let refused = import("other photo").await.unwrap_err();
    assert_eq!(refused.code, "harness_move_package_invalid");
    assert_eq!(refused.detail, Some(json!({"reason":"media_mismatch"})));
    assert!(state_of(&rig).is_none(), "nothing was staged");
    assert!(world.moves.opencode.lock().unwrap().is_empty());
    std::fs::write(&photo, bytes).unwrap();

    import("whole").await.unwrap();
    assert_eq!(world.moves.opencode.lock().unwrap().len(), 1);
}

/// A move from one of these harnesses needs a package and a request that can name sealed history.
#[tokio::test]
async fn both_packaged_sources_refuse_a_freeze_without_sealed_history() {
    for from in [ANTIGRAVITY, PI] {
        let (_world, rig) = sample(from).await;
        let owner = owner_of(&rig);
        let old = call(&rig.runner, &owner, FREEZE, json!({}))
            .await
            .unwrap_err();
        assert_eq!(old.code, "sealed_history_required", "{from}");
        let plain = json!({"move_id":"one","request_key":"plain"});
        let plain = call(&rig.runner, &owner, FREEZE, plain).await.unwrap_err();
        assert_eq!(plain.code, "sealed_history_required", "{from}");
        rig.runner.check_move_intake(&rig.key).unwrap();
    }
}

/// A move reads the messages in use, never the closed ones: whatever is sealed, the package
/// has the same entries.
#[tokio::test]
async fn a_package_has_only_the_messages_in_use() {
    let mut entries = Vec::new();
    for closed in [10, 300] {
        let mut rows = talk_of_pi(closed);
        let first = rows.len();
        rows.extend(talk_of_pi(3).into_iter().enumerate().map(|(n, mut row)| {
            row["id"] = json!(crate::runner::compaction::rig::mid(first + n));
            row
        }));
        let (_world, rig) = leaving(PI, rows, 5).await;
        let owner = owner_of(&rig);
        let frozen = freeze(&rig.runner, &owner, "one", ANTIGRAVITY)
            .await
            .unwrap();
        let request = export_request("one", &frozen);
        let package = call(&rig.runner, &owner, "harness_move.export", request)
            .await
            .unwrap();
        entries.push(package["entries"].clone());
        assert_eq!(border_of(&frozen), numbers(&rig).len() as u64 - 6);
    }
    assert_eq!(entries, [json!(6), json!(6)]);
}

fn talk_of_pi(turns: usize) -> Vec<Value> {
    (0..2 * turns)
        .map(|n| {
            let role = ["user", "assistant"][n % 2];
            let text = format!("{role} {n}");
            crate::runner::compaction::rig::pi_row(
                n,
                1_000 + n as u64,
                json!({"role":role,"timestamp":1,"content":[{"type":"text","text":text}]}),
            )
        })
        .collect()
}

#[path = "sealed_returned.rs"]
mod returned;
