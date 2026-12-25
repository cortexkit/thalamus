//! What the agent and the gateway make of moved steps that no chat of the agent's own
//! holds: several prompts in a row, and several replies in a row.
use super::*;
use crate::runner::move_hosts::AntigravityStep;

fn prompt(text: &str) -> AntigravityStep {
    AntigravityStep::Prompt {
        text: text.into(),
        media: Vec::new(),
        at_ms: 1_790_000_000_000,
    }
}

fn reply(text: &str) -> AntigravityStep {
    AntigravityStep::Model {
        text: text.into(),
        calls: Vec::new(),
        at_ms: 1_790_000_000_000,
    }
}

/// The conversation file under `folder`.
fn conversation(folder: &Path) -> Option<PathBuf> {
    std::fs::read_dir(folder).ok()?.flatten().find_map(|entry| {
        let path = entry.path();
        if entry.file_type().ok()?.is_dir() {
            return conversation(&path);
        }
        let holds_steps = path.extension().is_some_and(|name| name == "db")
            && rusqlite::Connection::open(&path)
                .and_then(|db| db.query_row("SELECT count(*) FROM steps", [], |_| Ok(())))
                .is_ok();
        holds_steps.then_some(path)
    })
}

/// Send `prompt` and wait for its run's end. The agent's start can still be changing the chat's
/// host, which the runner refuses as passing.
async fn run(
    module: &Module,
    binding: &crate::runner::Binding,
    prompt: &str,
    plan: &Value,
) -> Value {
    let request = json!({"method":"session.send","params":{"send_id":prompt,"prompt":prompt,
        "model":{"provider":"google","model":AGENT_MODEL},"plan":plan}})
    .to_string();
    for _ in 0..150 {
        match Box::pin(module.runner.dispatch(binding, request.as_bytes())).await {
            Ok(answer) => {
                let answer: Value = serde_json::from_str(&answer).unwrap();
                if answer["run_id"].is_string() {
                    return settle(&module.runner, binding, &answer["run_id"], 45).await;
                }
            }
            Err(refusal) if refusal.code == "transient" => {}
            Err(refusal) => panic!("{refusal:?}"),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("the agent never took {prompt}")
}

/// A chat with one turn of its own, then `steps` written as a move writes them, then a
/// second turn: its state and the `contents` of its last planner request.
async fn turn_after(steps: &[AntigravityStep], managed: bool) -> (Value, Vec<Value>) {
    let rig = Rig::new();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    let mut plan = plan();
    if managed {
        plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    }
    let binding = rig.binding();
    let module = rig.start().await;
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let status = run(&module, &binding, "ANTIGRAVITY_SECOND_TURN one", &plan).await;
    assert_eq!(status["state"], "completed", "{status}");
    let (_, decoder) = module.host.decoder().await.unwrap();
    let encoded: Vec<_> = steps
        .iter()
        .map(|step| crate::antigravity::steps::encode(&decoder, step).unwrap())
        .collect();
    module.stop().await;

    let file = conversation(&rig.root).expect("the agent keeps its conversation");
    let db = rusqlite::Connection::open(&file).unwrap();
    let next: i64 = db
        .query_row("SELECT max(idx)+1 FROM steps", [], |row| row.get(0))
        .unwrap();
    for (at, step) in encoded.iter().enumerate() {
        db.execute(
            "INSERT INTO steps(idx, step_type, status, has_subtrajectory, metadata, error_details, step_payload)
             VALUES (?1, ?2, ?3, 0, ?4, ?5, ?6)",
            rusqlite::params![
                next + at as i64,
                step.kind as i64,
                step.status as i64,
                step.metadata,
                step.error,
                step.payload
            ],
        )
        .unwrap();
    }
    drop(db);

    let seen = rig.requests().len();
    let module = rig.start().await;
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let status = run(&module, &binding, "ANTIGRAVITY_SECOND_TURN two", &plan).await;
    let contents = planners_from(&rig, seen)
        .last()
        .and_then(|request| request["contents"].as_array().cloned())
        .unwrap_or_default();
    module.stop().await;
    (status, contents)
}

/// Each item's role, and which of `texts` it holds.
fn holding(contents: &[Value], texts: &[&str]) -> Vec<Value> {
    contents
        .iter()
        .filter_map(|item| {
            let body = item["parts"].to_string();
            let held: Vec<_> = texts.iter().filter(|text| body.contains(*text)).collect();
            (!held.is_empty()).then(|| json!([item["role"], held]))
        })
        .collect()
}

/// A moved message with several texts becomes several prompts. The agent sends each as an item
/// of its own, and the gateway gives each its own number.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_neighbouring_moved_prompts() {
    let texts = ["MOVED one", "MOVED two", "MOVED three", "MOVED answer"];
    let steps = [
        prompt(texts[0]),
        prompt(texts[1]),
        prompt(texts[2]),
        reply(texts[3]),
    ];
    for managed in [false, true] {
        let (status, contents) = turn_after(&steps, managed).await;
        assert_eq!(status["state"], "completed", "managed={managed}: {status}");
        assert_eq!(
            holding(&contents, &texts),
            [
                json!(["user", [texts[0]]]),
                json!(["user", [texts[1]]]),
                json!(["user", [texts[2]]]),
                json!(["model", [texts[3]]]),
            ],
            "managed={managed}"
        );
        if managed {
            let numbered: Vec<_> = contents
                .iter()
                .filter_map(|item| item["parts"][0]["text"].as_str())
                .filter(|text| texts.iter().any(|moved| text.contains(moved)))
                .map(|text| text.split(' ').next().unwrap())
                .collect();
            assert_eq!(numbered, ["§3§", "§4§", "§5§", "§6§"]);
        }
    }
}

/// Two replies in a row reach the gateway as two items. Google wants the roles to alternate, so
/// the gateway sends them as one reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_joins_neighbouring_moved_replies() {
    let texts = ["MOVED ask", "MOVED first half", "MOVED second half"];
    let steps = [prompt(texts[0]), reply(texts[1]), reply(texts[2])];
    let (_, contents) = turn_after(&steps, false).await;
    assert_eq!(
        holding(&contents, &texts),
        [
            json!(["user", [texts[0]]]),
            json!(["model", [texts[1]]]),
            json!(["model", [texts[2]]]),
        ],
        "the agent sends two items"
    );
    let (status, contents) = turn_after(&steps, true).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        holding(&contents, &texts),
        [
            json!(["user", [texts[0]]]),
            json!(["model", [texts[1], texts[2]]]),
        ]
    );
}

/// Moved words after a slash are stored as the agent would have been given them, and read back
/// as they were moved. The agent repeats them in its next request, which goes out under a
/// compaction view too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_moved_words_after_a_slash() {
    use crate::antigravity::prompt_text;
    let texts = [
        "MOVED /learn one",
        "/plan MOVED two",
        "my own \u{E000}/usage MOVED",
    ];
    let rig = Rig::new();
    let module = rig.start().await;
    let (_, decoder) = module.host.decoder().await.unwrap();
    for text in texts {
        let payload = crate::antigravity::steps::encode(&decoder, &prompt(text))
            .unwrap()
            .payload;
        let given = prompt_text::to_agent(text);
        assert_ne!(given, text);
        assert!(
            payload
                .windows(given.len())
                .any(|bytes| bytes == given.as_bytes()),
            "{text:?}"
        );
        let read = history::read_step(&payload, &decoder);
        assert_eq!(read["parts"][0]["text"], text);
    }
    module.stop().await;

    let steps = [
        prompt(texts[0]),
        reply("MOVED answer"),
        prompt(texts[2]),
        reply("MOVED answer"),
    ];
    for managed in [false, true] {
        let (status, contents) = turn_after(&steps, managed).await;
        assert_eq!(status["state"], "completed", "managed={managed}: {status}");
        assert_eq!(
            holding(&contents, &[texts[0], "my own /usage MOVED"]),
            [
                json!(["user", [texts[0]]]),
                json!(["user", ["my own /usage MOVED"]])
            ],
            "managed={managed}"
        );
    }
}
