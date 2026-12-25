//! Message numbers: what a number meant to the model when it made a call.
use super::*;
use crate::antigravity::steps;
use crate::runner::move_hosts::AntigravityStep;
use cortexkit_role_compaction::view::{Edit, EditOp, View};

/// Enough history for the agent to write a checkpoint and empty its oldest steps.
const FILLED: i64 = 3300;
const FILLED_BYTES: usize = 8192;

fn fill(file: &Path, decoder: &descriptor::Decoder) -> i64 {
    let mut agent = rusqlite::Connection::open(file).unwrap();
    let tx = agent.transaction().unwrap();
    let first: i64 = tx
        .query_row("SELECT max(idx)+1 FROM steps", [], |row| row.get(0))
        .unwrap();
    for n in 0..FILLED {
        let mut text = format!("{n:08} {}", "sample words ".repeat(FILLED_BYTES / 13));
        text.truncate(FILLED_BYTES);
        let at_ms = 1_700_000_000_000 + n as u64 * 1000;
        let step = if n % 2 == 0 {
            AntigravityStep::Prompt {
                text,
                media: Vec::new(),
                at_ms,
            }
        } else {
            AntigravityStep::Model {
                text,
                calls: Vec::new(),
                at_ms,
            }
        };
        let row = steps::encode(decoder, &step).unwrap();
        tx.execute(
            "INSERT INTO steps(idx, step_type, status, has_subtrajectory, metadata, step_payload)
             VALUES (?1, ?2, ?3, 0, ?4, ?5)",
            rusqlite::params![
                first + n,
                row.kind as i64,
                row.status as i64,
                row.metadata,
                row.payload
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    first
}

/// The number `request` shows in front of the text or result that contains `words`.
pub(super) fn number(request: &Value, words: &str) -> u64 {
    request["contents"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|item| item["parts"].as_array().unwrap())
        .filter_map(|part| {
            part["text"]
                .as_str()
                .or(part["functionResponse"]["response"]["output"].as_str())
        })
        .filter(|text| text.contains(words))
        .find_map(|text| text.strip_prefix('§')?.split_once('§')?.0.parse().ok())
        .unwrap_or_else(|| panic!("no numbered part says {words}"))
}

pub(super) async fn call_key(module: &Module, owner: &Binding, run: &Value) -> String {
    let page = module
        .call(owner, "run.tool_calls", json!({"run_id": run}))
        .await;
    page["calls"][0]["call_key"].as_str().unwrap().to_owned()
}

/// A long chat under a Magic Context view whose oldest steps the agent has emptied. A call
/// cites the person's prompt, an earlier call and a message far below the cut: each number
/// names the message and part the call's own request showed, the emptied message with its
/// original words. A number the request didn't show, one given out later, and a call of
/// another chat are refused; so is every number of a chat nobody numbers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_calls_numbers_name_their_messages() {
    let rig = Rig::new();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    let start = async || {
        let module = rig.start().await;
        crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
        module
    };
    let owner = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let module = start().await;
    let seed = module
        .start_run_planned(&owner, "seed", "List two labels.", managed.clone())
        .await;
    let ended = settle(&module.runner, &owner, &seed, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let session = module
        .host
        .open_session(&owner.session_ref().unwrap())
        .unwrap();
    let file = history::path(&process::home(&session.folder), session.native);
    let decoder = module.host.decoder().await.unwrap().1.clone();
    drop(session);
    module.stop().await;
    let first = fill(&file, &decoder);

    let module = start().await;
    module.runner.background_recovery().await;
    module.runner.catch_up(&owner.session_ref().unwrap()).await;
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: history::mid(first + FILLED - 5),
            },
        )],
    );
    let answer = module
        .call(
            &provider(&owner),
            "session.apply_view",
            json!({ "view": view }),
        )
        .await;
    assert_eq!(answer["answer"], "accepted", "{answer}");
    let labels = module
        .start_run_planned(&owner, "labels", "Please list the labels.", managed.clone())
        .await;
    let ended = settle(&module.runner, &owner, &labels, 90).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let emptied: i64 =
        rusqlite::Connection::open_with_flags(&file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
            .query_row(
                "SELECT max(idx) FROM steps WHERE status=5 AND step_type=14",
                [],
                |row| row.get(0),
            )
            .unwrap();
    assert!(emptied > first, "the agent emptied no step");

    let from = rig.requests().len();
    let one = go_on(&module, &owner, "one", PROMPT).await;
    settle(&module.runner, &owner, &one, 60).await;
    let two = go_on(&module, &owner, "two", &format!("{PROMPT} Once more.")).await;
    settle(&module.runner, &owner, &two, 60).await;
    let planners = planners_from(&rig, from);
    assert_eq!(planners.len(), 4, "{planners:?}");
    let (key_one, key_two) = (
        call_key(&module, &owner, &one).await,
        call_key(&module, &owner, &two).await,
    );
    let read = async |params: Value| module.call(&owner, "session.read", params).await;
    let unknown = async |caller: &Binding, params: Value, code: &str| {
        let refusal = refused(&module, caller, "session.read", params.clone()).await;
        assert_eq!(refusal.code, code, "{params}: {refusal:?}");
    };

    // The prompt that started the call's own run.
    let prompt = number(&planners[0], PROMPT);
    let cited = read(json!({"tag": prompt, "call_key": key_one})).await;
    assert_eq!(cited["part"], 0, "{cited}");
    assert_eq!(cited["entry"]["message"]["parts"][0]["text"], PROMPT);
    assert_eq!(cited["entry"]["send_id"], "one", "{cited}");
    // An earlier call, by the number in front of its result.
    let call = number(&planners[2], "ECHO_RECOVERED");
    let cited = read(json!({"tag": call, "call_key": key_two})).await;
    let part = cited["part"].as_u64().unwrap() as usize;
    let made = &cited["entry"]["message"]["parts"][part]["functionCall"];
    assert_eq!(made["name"], "mcp_thalamus_echo", "{cited}");
    assert!(part > 0, "the reply's words come first: {cited}");
    // The first call's request couldn't show what came after it.
    let later = number(&planners[2], "Once more.");
    unknown(
        &owner,
        json!({"tag": later, "call_key": key_one}),
        "unknown_tag",
    )
    .await;

    // Every filled step holds one number, so a visible one tells an emptied one's.
    let last = number(&planners[0], &format!("{:08} ", FILLED - 1));
    let below = last - u64::try_from(first + FILLED - 1 - emptied).unwrap();
    unknown(
        &owner,
        json!({"tag": below, "call_key": key_two}),
        "unknown_tag",
    )
    .await;
    let cited = read(json!({"tag": below, "call_key": key_two, "window": "history"})).await;
    assert_eq!(cited["entry"]["mid"], history::mid(emptied), "{cited}");
    let words = cited["entry"]["message"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    assert!(
        words.starts_with(&format!("{:08} sample words", emptied - first)),
        "{words}"
    );
    assert_eq!(cited["part"], 0);

    // Only the owner asks, and only about calls of this chat.
    unknown(
        &as_module(&owner, PHONE),
        json!({"tag": prompt, "call_key": key_one}),
        "scope_owner_mismatch",
    )
    .await;
    let native = module
        .host
        .open_session(&owner.session_ref().unwrap())
        .unwrap()
        .native
        .to_string();
    let foreign = key_one.replace(&native, &Uuid::new_v4().to_string());
    assert_ne!(foreign, key_one);
    for key in [foreign.as_str(), "step-1", "step-1/missing"] {
        unknown(
            &owner,
            json!({"tag": prompt, "call_key": key}),
            "unknown_call",
        )
        .await;
    }

    let mut other = owner.clone();
    other.identity = BindIdentity::new(HARNESS, "antigravity-unnumbered");
    let run = module.start_run(&other, "plain", PROMPT).await;
    settle(&module.runner, &other, &run, 60).await;
    let key = call_key(&module, &other, &run).await;
    unknown(&other, json!({"tag": 1, "call_key": key}), "unknown_tag").await;
    module.stop().await;
}
