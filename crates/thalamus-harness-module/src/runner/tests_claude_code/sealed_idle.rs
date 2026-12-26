//! The closed messages of a chat are sealed whether or not its Claude Code runs. The host answers
//! only for the sessions it has in memory, so an idle chat's messages come from its session file.
use super::*;
use crate::runner::closed::files::{ClosedFiles, ClosedKeys};
use crate::runner::host::Host;
use crate::runner::store::harness_content::HarnessContent;
use crate::runner::test_providers::{attach_to_runner, Mc};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use thalamus_harness::read_surface::ReadError;
use thalamus_harness_archive::{add_key, ClosedMessage, DeploymentKey};

const TURNS: usize = 4;
/// How many messages a turn of [`chat`] has.
const PER_TURN: usize = 4;
/// The last message that can be sealed: the one before the answer that the view cuts at, which
/// ends the last turn but one.
const BORDER: u64 = ((TURNS - 1) * PER_TURN - 1) as u64;

struct Key;

#[async_trait::async_trait]
impl ClosedKeys for Key {
    async fn load(&self, ring: &DeploymentKey, _every: bool) -> Result<(), String> {
        add_key(ring, 1, &[7; 32], true);
        Ok(())
    }
}

/// The session file of a chat whose turns are each a prompt, a reply with a call, the call's
/// result and an answer.
fn chat() -> String {
    let mut lines = Vec::new();
    let mut messages: Vec<Value> = Vec::new();
    let mut sent = 0;
    let mut previous: Option<String> = None;
    let mut second = 0;
    for turn in 1..=TURNS {
        let call = json!({"type":"tool_use","id":format!("toolu_{turn}"),"name":"echo",
            "input":{"text":format!("input {turn}")}});
        let result = json!({"role":"user","content":[{"type":"tool_result",
            "tool_use_id":format!("toolu_{turn}"),"content":format!("output {turn}")}]});
        let steps = [
            (
                says("user", &format!("prompt {turn}")),
                "look",
                vec![
                    json!({"type":"text","text":format!("looking {turn}")}),
                    call,
                ],
            ),
            (
                result,
                "answer",
                vec![json!({"type":"text","text":format!("answer {turn}")})],
            ),
        ];
        for (user, step, blocks) in steps {
            second += 1;
            let time = format!("2026-01-01T00:00:{second:02}.000Z");
            lines.push(json!({"type":"user","timestamp":time,"message":user}).to_string());
            messages.push(user);
            let id = format!("request-{step}-{turn}");
            let tail: Vec<&Value> = messages[sent..].iter().collect();
            let line = request(&id, previous.as_deref(), sent, &tail);
            // A message that isn't a reply has the time of the request that first carried it.
            let mut line: Value = serde_json::from_str(&line).unwrap();
            line["timestamp"] = json!(time);
            lines.push(line.to_string());
            sent = messages.len();
            // Claude Code writes one row per block of a reply.
            for block in &blocks {
                second += 1;
                let stop = if step == "look" {
                    "tool_use"
                } else {
                    "end_turn"
                };
                let row = facts_row(&mid(step, turn), json!([block]), second, stop, 10, 2);
                let mut row: Value = serde_json::from_str(&row).unwrap();
                row["requestRef"] = json!(id);
                lines.push(row.to_string());
            }
            messages.push(json!({"role":"assistant","content":blocks}));
            previous = Some(id);
        }
    }
    lines.join("\n") + "\n"
}

fn mid(step: &str, turn: usize) -> String {
    format!("msg_{step}_{turn}")
}

/// An agent's chat with messages to seal: its applied view cuts at the answer of the last turn
/// but one.
async fn closed_chat(name: &str) -> Rig {
    let rig = Rig::named(&chat(), Some(name)).await;
    rig.catch_up().await;
    let reference = rig.reference();
    assert_eq!(
        rig.runner.stored_mids(&reference).unwrap().len(),
        TURNS * PER_TURN
    );
    let owner = Principal::Reserved {
        module_id: "prefrontal".into(),
    };
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    session.owner.principal = owner.clone();
    session.launch.agent = Some("synthetic-agent".into());
    session.launch.scope = Some(crate::management::SessionScope {
        owner,
        scope_ref: "agent-scope".into(),
        epoch: 1,
        project_id: None,
    });
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    attach_to_runner(&rig.runner, &rig._f.store, &Arc::new(Mc::default()));
    let step = |at_ms| {
        let thinking = crate::runner::ThinkingMode::Adaptive;
        rig.host.compaction_step(&reference, at_ms, thinking, None)
    };
    step(2_000_000).await.unwrap();

    let cut = mid("answer", TURNS - 1);
    let summary = EditOp::Insert {
        at: InsertAt::Start,
        message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
    };
    let through = EditOp::Cut {
        through: cut.clone(),
    };
    let view = View::seal(1, vec![Edit::new(1, summary), Edit::new(1, through)]);
    let applied = rig
        .runner
        .compaction_serve(&provider(&rig), "session.apply_view", json!({"view": view}))
        .await
        .unwrap();
    assert_eq!(applied["answer"], "accepted", "{applied}");
    step(2_001_000).await.unwrap();
    assert_eq!(rig.runner.compaction_cut(&reference).unwrap(), Some(cut));
    rig.runner.fill_numbers_now(&reference).await;
    rig
}

/// Magic Context's route on the chat.
fn provider(rig: &Rig) -> crate::runner::Binding {
    let mut provider = rig.binding.clone();
    provider.role_versions = Some(BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider
}

/// One of the chat's messages, as the runner itself reads it.
async fn entry(rig: &Rig) -> Value {
    let select = json!({"by": "mids", "mids": [mid("look", 1)]});
    let asked = json!({"select": select, "detail": "full"});
    let answer = rig
        .runner
        .compaction_serve(&provider(rig), "session.entries", asked)
        .await
        .unwrap();
    assert_eq!(answer["entries"].as_array().unwrap().len(), 1, "{answer}");
    answer["entries"].clone()
}

/// What the host answers for one of the chat's messages.
async fn asked(rig: &Rig) -> Result<HashMap<String, Value>, ReadError> {
    let first = mid("look", 1);
    Host::transcript_rows(rig.host.as_ref(), &rig.key, &rig.handle, &[&first]).await
}

/// Seal the chat and read the sealed messages back from the files.
async fn sealed(rig: &Rig) -> Vec<ClosedMessage> {
    let reference = rig.reference();
    let folder = rig.root().join("closed-history");
    rig.runner
        .set_closed_files(ClosedFiles::new(&folder, Arc::new(Key)));
    rig.runner.queue_sealing_for_test(&reference);
    for _ in 0..2_000 {
        let Some(part) = rig.runner.test_own_closed_part(&reference) else {
            tokio::time::sleep(Duration::from_millis(5)).await;
            continue;
        };
        assert_eq!(part.through.ordinal, BORDER);
        let files = ClosedFiles::new(&folder, Arc::new(Key));
        let messages = files.reader(&part).await.unwrap().page(1, 100).await;
        return messages.unwrap();
    }
    let history = rig.runner.closed_history(&reference).await.unwrap();
    let page = rig.runner.closed_page(&history, 1, 1, usize::MAX, None);
    panic!("the chat isn't sealed: {:?}", page.await);
}

#[tokio::test]
async fn a_chat_without_its_program_is_sealed_as_one_with_it() {
    let running = closed_chat("sealed-idle").await;
    assert_eq!(asked(&running).await.unwrap().len(), 1);
    let expected_entry = entry(&running).await;
    let expected = sealed(&running).await;
    assert_eq!(expected.len() as u64, BORDER);
    let text = format!("{expected:?}");
    for words in ["prompt 1", "looking 1", "input 1", "output 1", "answer 1"] {
        assert!(text.contains(words), "{words} is missing in {text}");
    }

    let mut idle = closed_chat("sealed-idle").await;
    idle.restart_without_the_session().await;
    attach_to_runner(&idle.runner, &idle._f.store, &Arc::new(Mc::default()));
    let answer = asked(&idle).await;
    assert!(matches!(answer, Err(ReadError::SessionGone)), "{answer:?}");
    // What an answer refers to is looked up in the same way, also before a move.
    assert_eq!(entry(&idle).await, expected_entry);
    assert_eq!(sealed(&idle).await, expected);
}

/// The reader of a session file, which counts how often it is asked for messages and has none.
#[derive(Default)]
struct Counted(AtomicUsize);

impl HarnessContent for Counted {
    fn profile(&self) -> &'static str {
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
    }
    fn messages(&self, _: &[&str]) -> Result<HashMap<String, Value>, String> {
        unreachable!("the sealing reads whole rows")
    }
    fn transcript_rows(&self, _: &[&str], _: usize) -> Result<HashMap<String, Value>, String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err("the session file isn't to be read".into())
    }
}

#[tokio::test]
async fn a_host_that_answers_is_the_one_that_is_asked() {
    let rig = closed_chat("sealed-while-hosted").await;
    let reference = rig.reference();
    let file = Arc::new(Counted::default());
    rig.runner
        .store
        .install_test_reader(&reference, file.clone());
    assert_eq!(sealed(&rig).await.len() as u64, BORDER);
    assert_eq!(file.0.load(Ordering::SeqCst), 0);
    // The runner still has this reader, so it would have counted a read of the file.
    let reader = rig
        .runner
        .store
        .read(&reference, |tx| tx.content_reader())
        .unwrap();
    assert!(reader.transcript_rows(&[], 0).is_err());
    assert_eq!(file.0.load(Ordering::SeqCst), 1);
}
