//! Replies that Model Runner wrote under the newer rule for section signs: one that belongs to the
//! text stays. A package has the text and not the rule, so an importer mustn't clean it again.
use super::super::super::border::entries;
use super::super::left_out;
use super::*;
use cortexkit_role_llm_runner::sealed::SealedParts;

/// Three short turns from Model Runner's own exporter.
const PACKAGE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/broca-section-signs-v1-pretag/package.jsonl"
));
const REPLIES: [&str; 3] = [
    "§ 433 BGB applies.",
    "See § 433 BGB here.",
    "§ 433 BGB applies too.",
];

/// Every text in `value` about the paragraph, each once. Only the replies have any.
fn replies(value: &Value) -> Vec<String> {
    fn find(value: &Value, found: &mut Vec<String>) {
        match value {
            Value::String(text) if text.contains("433 BGB") => found.push(text.clone()),
            Value::Array(items) => items.iter().for_each(|item| find(item, found)),
            Value::Object(members) => members.values().for_each(|item| find(item, found)),
            _ => {}
        }
    }
    let mut found = Vec::new();
    find(value, &mut found);
    found.dedup();
    found
}

/// The started chat of what `rig`'s runner imported as `imported`.
async fn starts(world: &mut World, rig: &mut Rig, imported: Value, to: &'static str) -> Rig {
    rig.runner = world.runner();
    let (intent, view) = young::start_whole(world, rig, &imported).await;
    let moved = Moved {
        frozen: Value::Null,
        imported,
        intent,
        view,
    };
    let mut there = left_out::started(world, rig, to, &moved);
    let (system, tools) = surface();
    there.step(&system, &tools).await;
    there
}

/// Whether the chat needs a reader that keeps its replies as they are.
async fn needs_a_keeper(rig: &Rig) -> bool {
    let owner = owner_of(rig);
    let head = dispatch(&rig.runner, &owner, "session.head", json!({}));
    let head = head.await.unwrap();
    let needed = head["sealed_formats"]["thalamus-harness"].as_array();
    needed.unwrap().contains(&json!("reply-section-signs/v1"))
}

/// The apps and the compaction provider read the replies with their section signs.
async fn assert_kept(rig: &Rig, case: &str) {
    let plain = json!({"from_ordinal":1,"limit":100});
    let mut display = plain.clone();
    display["form"] = json!("display");
    let owner = owner_of(rig);
    for (method, params) in [("session.read", plain), ("session.history", display)] {
        let page = dispatch(&rig.runner, &owner, method, params).await.unwrap();
        assert_eq!(replies(&page["messages"]), REPLIES, "{case}: {method}");
    }
    let provider = entries(rig, json!({"by":"after","after_ordinal":0})).await;
    let listed = replies(&provider.unwrap()["entries"]);
    assert_eq!(listed, REPLIES, "{case}: for the provider");
    assert!(needs_a_keeper(rig).await, "{case}");
}

#[tokio::test]
async fn a_reply_keeps_its_own_section_signs_from_model_runner_to_every_program_and_back() {
    for (first, next) in [
        (OPENCODE2, CLAUDE_CODE),
        (CLAUDE_CODE, PI),
        (PI, ANTIGRAVITY),
        (ANTIGRAVITY, OPENCODE2),
    ] {
        let (mut world, mut rig) = young::young(Shape::Opencode2, false).await;
        assert!(!needs_a_keeper(&rig).await, "a chat without any");
        // The stand-in's own package says what a head's package names beside its messages.
        let (_, own) = go_there(&world, &mut rig, "own").await;
        let (own, _) = decoded(&own.bytes);
        let package = Package {
            bytes: PACKAGE.into(),
            media: BTreeMap::new(),
        };
        let package = theirs(&package, |header| {
            header.sealed = Some(SealedParts::new(Vec::new()));
            header.tag_floor = Some(0);
            header.compaction = own.compaction;
        });
        let request = serve_theirs(&world, package, "there", first);
        let route = import_route(&rig, "there", first);
        let imported = call(&rig.runner, &route, IMPORT, request).await.unwrap();
        let mut chat = starts(&mut world, &mut rig, imported, first).await;
        assert_kept(&chat, first).await;

        // From there it goes on to another program of this computer.
        let case = format!("{first} to {next}");
        let owner = owner_of(&chat);
        let frozen = freeze(&chat.runner, &owner, "on", next).await.unwrap();
        let request = export_request("on", &frozen);
        let package = call(&chat.runner, &owner, EXPORT, request).await.unwrap();
        let route = destination_route(&owner, next, "chat-on");
        let request = import_request("on", next, &frozen, &package);
        let imported = call(&chat.runner, &route, IMPORT, request).await.unwrap();
        let mut chat = starts(&mut world, &mut chat, imported, next).await;
        assert_kept(&chat, &case).await;

        if next == CLAUDE_CODE || next == OPENCODE2 {
            // Once sealed, these files are all that the chat has of its closed messages.
            take_turns(&mut chat, 5).await;
            young::close(&mut chat).await;
            let to = if next == OPENCODE2 {
                CLAUDE_CODE
            } else {
                OPENCODE2
            };
            let shape = [Shape::Opencode2, Shape::ClaudeCode]
                .into_iter()
                .find(|shape| shape.harness() == to)
                .unwrap();
            let moved = move_chat(&mut world, &mut chat, "sealed", to).await;
            let border = border_of(&moved.frozen);
            let last = chat_at(&world, &chat, shape, &moved.intent, &moved.view);
            let read = closed_messages(&last.runner, &owner_of(&last), border).await;
            let read = json!(read.into_iter().map(|row| row.2).collect::<Vec<_>>());
            let words: Vec<String> = replies(&read)
                .iter()
                .map(|row| {
                    REPLIES
                        .into_iter()
                        .find(|reply| row.contains(reply))
                        .unwrap_or(row)
                        .to_owned()
                })
                .collect();
            assert_eq!(words, REPLIES, "{case}: sealed: {border} {read}");
        } else {
            let (_, back) = go_there(&world, &mut chat, "back").await;
            let (_, entries) = decoded(&back.bytes);
            assert_eq!(replies(&json!(entries)), REPLIES, "{case}: and back");
        }
    }
}
