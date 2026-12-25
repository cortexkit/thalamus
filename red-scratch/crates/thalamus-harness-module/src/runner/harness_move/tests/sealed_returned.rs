//! A chat that was on Antigravity comes back to it. The agent numbers the steps of the new
//! conversation from 0 again, and the chat's closed messages are steps with the same numbers.
use super::*;
use crate::antigravity::layouts::tests::Conversation;
use crate::neutral::antigravity::call_key;
use crate::runner::move_hosts::{AntigravityCall, AntigravityStep};

const PER_TURN: usize = 4;

/// Turn `turn` of a stay: a prompt, a reply with a call, the call's result and an answer. A call
/// has the same id in every stay, as a model that counts its calls gives it.
fn turn_of(stay: &str, turn: usize) -> [AntigravityStep; PER_TURN] {
    let at_ms = 1_000 + 100 * turn as u64;
    let call = AntigravityCall {
        id: format!("call-{turn}"),
        name: "mcp_thalamus_read".into(),
        args: json!({"path": format!("{stay} path {turn}")}),
    };
    let reply = |text: String, calls| AntigravityStep::Model { text, calls, at_ms };
    [
        AntigravityStep::Prompt {
            text: format!("{stay} prompt {turn}."),
            media: Vec::new(),
            at_ms,
        },
        reply(format!("{stay} look {turn}."), vec![call.clone()]),
        AntigravityStep::Tool {
            call,
            output: Some(format!("{stay} output {turn}.")),
            error: None,
            media: Vec::new(),
            at_ms,
        },
        reply(format!("{stay} answer {turn}."), Vec::new()),
    ]
}

/// One message that a read has to find: its number, its id, and words that only it has.
#[derive(Clone, Debug)]
struct Expected {
    ordinal: u64,
    mid: String,
    words: Vec<String>,
}

fn expected(ordinal: u64, mid: String, step: &AntigravityStep) -> Expected {
    let words = match step {
        AntigravityStep::Prompt { text, .. } => vec![text.clone()],
        // A call's part has its result.
        AntigravityStep::Model { text, calls, .. } => {
            let output = |call: &AntigravityCall| {
                let path = call.args["path"].as_str().unwrap();
                format!("{}.", path.replace("path", "output"))
            };
            [text.clone()]
                .into_iter()
                .chain(calls.iter().map(output))
                .collect()
        }
        AntigravityStep::Tool { .. } => Vec::new(),
    };
    Expected {
        ordinal,
        mid,
        words,
    }
}

/// The chat after its return.
struct Returned {
    rig: Rig,
    /// The new conversation, and the steps it holds.
    conversation: Conversation,
    steps: Vec<AntigravityStep>,
    names: StepNames,
    native: String,
    border: u64,
    /// The closed messages of the first stay, and the ids of the ones that closed on OpenCode 2.
    first: Vec<Expected>,
    between: Vec<String>,
}

impl Returned {
    /// The new conversation's messages.
    fn own(&self) -> Vec<Expected> {
        let steps = self.steps.iter().zip(0..);
        steps
            .map(|(step, at)| expected(self.border + 1 + at as u64, self.names.mid(at), step))
            .collect()
    }

    /// The agent has stored `steps` after the first `kept`, and the runner takes them in.
    fn stored(&mut self, kept: usize, steps: &[AntigravityStep]) {
        self.conversation.store(kept, steps);
        self.steps.truncate(kept);
        self.steps.extend_from_slice(steps);
        let read = self.rig.runner.store.read(&self.rig.key, |tx| {
            let reader = tx.content_reader()?;
            Ok(reader.transcript_after(None).unwrap().unwrap())
        });
        let rows: Vec<Value> = read.unwrap().iter().map(|row| (**row).clone()).collect();
        let ids: Vec<_> = rows.iter().map(|row| row["id"].as_str().unwrap()).collect();
        let own = self.own();
        let named: Vec<_> = own.iter().map(|own| own.mid.as_str()).collect();
        assert_eq!(ids, named, "the reader names the steps");
        *self.rig.host.rows.lock().unwrap() = rows;
        index(&self.rig, ANTIGRAVITY, None);
    }

    /// Every read answers from the message that was asked for, never from the step with the same
    /// number in the other conversation.
    async fn reads(&self, case: &str) {
        let rig = &self.rig;
        rig.runner.fill_numbers_now(&rig.key).await;
        let own = self.own();
        let numbers = |found: &[Expected]| -> Vec<String> {
            found
                .iter()
                .map(|one| one.mid.rsplit_once('-').unwrap().1.to_owned())
                .collect()
        };
        assert_eq!(
            numbers(&own)[..],
            numbers(&self.first)[..own.len()],
            "{case}: every step number is used twice"
        );

        // By id.
        let both: Vec<Expected> = self.first.iter().chain(&own).cloned().collect();
        let mut tags = Vec::new();
        for asked in both.chunks(8) {
            let mids: Vec<_> = asked.iter().map(|one| &one.mid).collect();
            let found = entries(rig, json!({"by":"mids","mids":mids}))
                .await
                .unwrap();
            let found = found["entries"].as_array().unwrap();
            assert_eq!(found.len(), asked.len(), "{case}: {mids:?}");
            for one in asked {
                let entry = found
                    .iter()
                    .find(|entry| entry["mid"] == one.mid.as_str())
                    .unwrap_or_else(|| panic!("{case}: {} is missing", one.mid));
                assert_eq!(entry["ordinal"], one.ordinal, "{case}: {}", one.mid);
                let text = entry["parts"].to_string();
                for words in &one.words {
                    assert!(text.contains(words), "{case}: {} says {text}", one.mid);
                }
                if let Some(tag) = entry["parts"][0]["tag"].as_u64() {
                    tags.push((tag, one.mid.clone()));
                }
            }
        }
        assert!(tags.len() > both.len() / 2, "{case}: {tags:?}");

        // Pages, whose messages follow each other across the border.
        let whole: Vec<String> = self
            .first
            .iter()
            .map(|one| one.mid.clone())
            .chain(self.between.iter().cloned())
            .chain(own.iter().map(|one| one.mid.clone()))
            .collect();
        let (mut paged, mut after) = (Vec::new(), Some(0));
        while let Some(at) = after {
            let page = entries(rig, json!({"by":"after","after_ordinal":at,"limit":5}))
                .await
                .unwrap();
            let rows = page["entries"].as_array().unwrap().iter();
            paged.extend(rows.map(|row| row["mid"].as_str().unwrap().to_owned()));
            after = page["next_after"].as_u64();
        }
        assert_eq!(paged, whole, "{case}: the pages of a compaction provider");
        let (mut shown, mut from) = (Vec::new(), Some(1));
        while let Some(at) = from {
            let params = json!({"from_ordinal":at,"limit":5,"include_sealed":true});
            let page = dispatch(&rig.runner, &owner_of(rig), "session.read", params)
                .await
                .unwrap();
            shown.extend(page["messages"].as_array().unwrap().iter().cloned());
            from = page["next_from_ordinal"].as_u64();
        }
        for one in both.iter().filter(|one| !one.words.is_empty()) {
            let found: Vec<_> = shown
                .iter()
                .filter(|row| row["mid"] == one.mid.as_str())
                .collect();
            assert_eq!(found.len(), 1, "{case}: {}", one.mid);
            assert_eq!(found[0]["ordinal"], one.ordinal, "{case}: {}", one.mid);
            let text = found[0]["message"].to_string();
            assert!(
                text.contains(&one.words[0]),
                "{case}: {} says {text}",
                one.mid
            );
        }

        // By a part's number: the provider's read, and a tool's while one of its calls runs.
        for asked in tags.chunks(8) {
            let numbers: Vec<_> = asked.iter().map(|(tag, _)| tag).collect();
            let found = entries(rig, json!({"by":"tags","tags":numbers}))
                .await
                .unwrap();
            let found: std::collections::BTreeSet<_> = found["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["mid"].as_str().unwrap().to_owned())
                .collect();
            let wanted = asked.iter().map(|(_, mid)| mid.clone()).collect();
            assert_eq!(found, wanted, "{case}");
        }
        let (at, call) = (0..)
            .zip(&self.steps)
            .filter_map(|(at, step)| match step {
                AntigravityStep::Model { calls, .. } => Some((at, calls.first()?)),
                _ => None,
            })
            .last()
            .unwrap();
        let key = call_key(&self.native, &self.names.mid(at), &call.id);
        called(rig, &key, rig.at_ms + 5);
        for (tag, mid) in tags {
            // A call can point only at what stands before it.
            if both
                .iter()
                .any(|one| one.mid == mid && one.ordinal > self.border + at as u64)
            {
                continue;
            }
            let params = json!({"tag":tag,"call_key":key,"window":"history"});
            let answer = dispatch(&rig.runner, &owner_of(rig), "session.read", params)
                .await
                .unwrap_or_else(|refused| panic!("{case}: {tag} of {mid}: {refused:?}"));
            assert_eq!(answer["entry"]["mid"], mid.as_str(), "{case}: {tag}");
        }
    }
}

/// A chat of six turns leaves Antigravity, takes four on OpenCode 2 and comes back.
async fn returned() -> (World, Returned) {
    let (system, tools) = surface();
    let stay: Vec<_> = (0..6).flat_map(|turn| turn_of("first", turn)).collect();
    let rows = stay.iter().zip(0..).map(|(step, at)| {
        let mut row = agy::body(&StepNames::plain().mid(at), step);
        row["status"] = json!(3);
        row["stepDigest"] = json!(format!("first-{at}"));
        row
    });
    let (mut world, mut there) = leaving(ANTIGRAVITY, rows.collect(), PER_TURN).await;
    let began_here = there.runner.step_names(&there.key, Uuid::from_u128(1));
    assert_eq!(began_here.unwrap(), StepNames::plain());
    let left = move_chat(&mut world, &mut there, "one", OPENCODE2).await;
    let closed = border_of(&left.frozen) as usize;
    let shape = Shape::Opencode2;
    let mut between = chat_at(&world, &there, shape, &left.intent, &left.view);
    between.step(&system, &tools).await;
    take_turns(&mut between, 4).await;
    between.hand_over(4).await;
    between.step(&system, &tools).await;
    let back = move_chat(&mut world, &mut between, "two", ANTIGRAVITY).await;
    let border = border_of(&back.frozen);
    assert!(
        border as usize > closed,
        "messages closed on OpenCode 2 too"
    );

    let steps = world.moves.antigravity.lock().unwrap()[&back.intent.id].clone();
    let steps: Vec<AntigravityStep> = serde_json::from_value(json!(steps)).unwrap();
    let conversation = Conversation::new(&world.root(), back.intent.id);
    // Its messages are read as the module reads them, by what the chat's record says.
    world.antigravity = None;
    let mut rig = taken_over(
        &world,
        &between,
        Shape::Pi,
        ANTIGRAVITY,
        Vec::new(),
        &back.intent,
        &back.view,
    );
    rig.rewrite(|session| session.content = Some(conversation.locator()));
    rig.runner = world.runner();
    let mut chat = Returned {
        rig,
        conversation,
        steps: Vec::new(),
        names: StepNames::after_border(back.intent.id),
        native: back.intent.native(),
        border,
        first: stay[..closed]
            .iter()
            .zip(0..)
            .map(|(step, at)| expected(at as u64 + 1, StepNames::plain().mid(at), step))
            .collect(),
        between: mids(&between)[..border as usize - closed].to_vec(),
    };
    chat.stored(0, &steps);
    chat.rig.step(&system, &tools).await;
    // What was staged for the new chat has the names that its reader gives.
    let listed: Vec<_> = list_of(&world, &back.intent)
        .messages
        .iter()
        .map(|row| row.entry.mid.clone())
        .collect();
    let own: Vec<_> = chat.own().into_iter().map(|own| own.mid).collect();
    assert_eq!(listed, own);
    let id = back.intent.id.simple().to_string();
    assert_eq!(own[0], format!("step-{}-0", &id[..8]));
    (world, chat)
}

async fn take_turn(chat: &mut Returned, stay: &str, turn: usize) {
    let (system, tools) = surface();
    for step in turn_of(stay, turn) {
        chat.stored(chat.steps.len(), &[step]);
        chat.rig.step(&system, &tools).await;
    }
}

#[tokio::test]
async fn a_chat_that_comes_back_to_antigravity_reads_both_of_its_stays() {
    let (world, mut chat) = returned().await;
    for turn in 0..2 {
        take_turn(&mut chat, "second", turn).await;
    }
    chat.reads("after the return").await;
    chat.rig.runner = world.runner();
    chat.reads("after a restart").await;
}

/// An undo takes back the newest steps of the new conversation, and the agent uses their numbers
/// again. The closed steps with those numbers stay.
#[tokio::test]
async fn an_undo_after_the_return_to_antigravity_leaves_the_first_stay_alone() {
    let (system, tools) = surface();
    let (world, mut chat) = returned().await;
    for turn in 0..2 {
        take_turn(&mut chat, "second", turn).await;
    }
    let kept = chat.steps.len() - PER_TURN;
    let gone = chat.own().split_off(kept);
    chat.conversation.store(kept, &[]);
    chat.steps.truncate(kept);
    undo(&chat.rig, PER_TURN).await;
    for restarted in [false, true] {
        if restarted {
            chat.rig.runner = world.runner();
        }
        let case = format!("after the undo, restarted: {restarted}");
        chat.reads(&case).await;
        let mids: Vec<_> = gone.iter().map(|one| &one.mid).collect();
        let found = entries(&chat.rig, json!({"by":"mids","mids":mids})).await;
        let found = found.map(|page| page["entries"].clone());
        assert!(
            found.as_ref().map_or(true, |found| *found == json!([])),
            "{case}: {found:?}"
        );
    }
    take_turn(&mut chat, "third", 7).await;
    chat.reads("after another turn").await;

    // Nothing of the new conversation is left, and the message before it is closed for good.
    chat.conversation.store(0, &[]);
    undo(&chat.rig, chat.steps.len()).await;
    let refused = chat.rig.try_step(&system, &tools).await.unwrap_err();
    assert_eq!(refused.code, "undo_past_sealed", "{refused:?}");
}
