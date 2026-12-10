use super::*;
use crate::tests::payer_refusal::{self, Replay, Shape};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi 1.7.0 in PI_BIN and python3; loopback Anthropic stream"]
async fn real_pi_records_payer_refusal_fallback() {
    for case in payer_refusal::CASES {
        replay_case(payer_refusal::NEXT_RELEASE, case).await;
    }
}

/// The same cases in the shape the released Anthropic Auth 2.18.0 reports them, with no
/// `fallback` member.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi 1.7.0 in PI_BIN and python3; loopback Anthropic stream"]
async fn real_pi_records_payer_refusal_fallback_2_18_0() {
    for case in payer_refusal::CASES {
        replay_case(payer_refusal::RELEASED_2_18_0, case).await;
    }
}

async fn replay_case(shape: Shape, case: &str) {
    let replay = Replay::start(shape, "pi", case);
    let f = fixture();
    // The reporter reads the runner's queue to send each report after the last one landed.
    std::fs::write(
        replay.folder.path().join("payer-queue-path"),
        f._dir.path().join("store.db").to_str().unwrap(),
    )
    .unwrap();
    let payer_root = tempfile::tempdir().unwrap();
    let payer =
        crate::payer::Payer::open_declaring(payer_root.path(), None, ["pi"].into()).unwrap();
    f.endpoint.runner.enable_payer(payer.clone()).unwrap();
    let reporter = replay.reporter("pi");
    let mut pi = start_real_pi_configured(
        &f,
        &["--extension".into(), reporter.into()],
        None,
        ("anthropic", "claude-opus-5-5"),
        false,
        |models| {
            let configured = models["providers"].as_object_mut().unwrap();
            let mut anthropic = configured.remove("claude").unwrap();
            anthropic["baseUrl"] = json!(format!("http://127.0.0.1:{}", replay.port));
            configured.insert("anthropic".into(), anthropic);
        },
    )
    .await;
    let runner = &f.endpoint.runner;
    let core = head_binding(&pi.session, "prefrontal-core");
    let reference = core.session_ref().unwrap();
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    for n in 0..replay.turns.len() {
        core_turn(
            runner,
            &core,
            &mut pi,
            &format!("payer-{n}"),
            &Replay::prompt(n),
        )
        .await;
    }
    let record = runner.session(&reference).unwrap().unwrap();
    let native = record.host.as_ref().unwrap().native_id.0.as_str();
    let rows = replay.payer_rows(&payer, native).await;
    let journal: Vec<Value> = std::fs::read_to_string(session_file(pi.root.path()))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let replies: Vec<_> = journal
        .iter()
        .filter(|entry| entry["type"] == "message" && entry["message"]["role"] == "assistant")
        .map(|entry| {
            let message = &entry["message"];
            let id = message["responseId"]
                .as_str()
                .unwrap_or_else(|| panic!("no responseId: {entry}"));
            let usage = &message["usage"];
            (
                format!("pi:response:{id}"),
                json!({"input":usage["input"], "output":usage["output"],
            "cache_read":usage["cacheRead"], "cache_write":usage["cacheWrite"]}),
            )
        })
        .collect();
    replay.verify(&rows, &replies);
    payer_refusal::record(
        shape,
        "pi",
        case,
        &json!({"payer_record": rows, "journal": journal}),
        &[pi.root.path(), payer_root.path(), replay.folder.path()],
    );
}
