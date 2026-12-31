//! Each trip starts in OpenCode, visits two other programs, then retraces its steps.
//! The three trips together use every ordered pair once. Read the original messages
//! after each switch and check the new request at the stand-in, not just the reply.
//! Before each switch a person stops three turns, so the chat moves with two prompts that
//! nobody answered, and one whose call never finished.
use super::super::{harness_move_agy as agy, harness_move_pi as pi};
use super::*;
use crate::management::OpenModel;
use crate::pi_head::{open::tests as open_tests, PiHeadHost};
use crate::pi_hosted;
use crate::runner::host::{Host, ANTIGRAVITY, OPENCODE2, PI};
use claude_code::HARNESS as CLAUDE;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2, Pi, Claude Code, Antigravity and the holder image; loopback models"]
async fn real_switch_via_claude_and_pi() {
    trip(CLAUDE, PI).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2, Pi, Claude Code, Antigravity and the holder image; loopback models"]
async fn real_switch_via_pi_and_antigravity() {
    trip(PI, ANTIGRAVITY).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2, Pi, Claude Code, Antigravity and the holder image; loopback models"]
async fn real_switch_via_antigravity_and_claude() {
    trip(ANTIGRAVITY, CLAUDE).await;
}

/// Send `prompt` and stop its turn once the model `has` it. The words around it make the
/// stand-ins of Claude Code and Antigravity hold their answers.
async fn stop_before_the_answer(
    runner: &Runner,
    binding: &Binding,
    prompt: &str,
    has: impl Fn() -> bool,
) {
    let words = format!("[[script:stopped]] ANTIGRAVITY_HOLD {prompt}");
    let send = json!({"send_id": prompt, "prompt": words});
    let run = started(runner, binding, &send).await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while !has() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{prompt} never reached the model"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    call(runner, binding, "run.cancel", json!({"run_id": run}))
        .await
        .unwrap();
    let ended = settle(runner, binding, &run, 60).await;
    assert_eq!(ended["state"], "cancelled", "{prompt}: {ended}");
    let own = entries(runner, binding, 0).await;
    // A program can note the stop in a message of its own, which no request carries.
    let last = own.iter().rev().find(|entry| entry["role"] != "system");
    let last = last.unwrap();
    assert!(
        last["role"] == "user" && last.to_string().contains(prompt),
        "{prompt} isn't the newest message: {last}"
    );
}

/// Send `prompt` and stop its turn while the call that the model makes for it runs.
async fn stop_during_the_call(rig: &Rig, runner: &Runner, binding: &Binding, prompt: &str) {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    // The gate holds only a call whose answer is scripted.
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "knowhow".into()),
        json!({"content": [{"type": "text", "text": "Too late."}]}),
    );
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let before = rig.provider.requests.lock().unwrap().len();
    let words = format!("[[script:stopped-call]] STOPPED_CALL {prompt}");
    let run = started(
        runner,
        binding,
        &json!({"send_id": prompt, "prompt": words}),
    )
    .await;
    let called = || {
        let requests = rig.provider.requests.lock().unwrap();
        let mut new = requests[before..].iter();
        new.any(|(_, request)| request["name"] == "knowhow")
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while !called() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{prompt}: the call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    call(runner, binding, "run.cancel", json!({"run_id": run}))
        .await
        .unwrap();
    let ended = settle(runner, binding, &run, 60).await;
    gate.add_permits(1);
    *rig.provider.tool_gate.lock().unwrap() = None;
    assert_eq!(ended["state"], "cancelled", "{prompt}: {ended}");
    let own = entries(runner, binding, 0).await;
    let asked = own
        .iter()
        .rposition(|entry| entry["role"] == "user" && entry.to_string().contains(prompt));
    let after = &own[asked.unwrap() + 1..];
    assert!(
        after
            .iter()
            .any(|entry| entry.to_string().contains("knowhow")),
        "{prompt}: no call after it: {after:?}"
    );
}

/// The holder's record of the Pi that runs the chat of `binding`.
fn pi_record(runner: &Runner, pi: &PiHeadHost, binding: &Binding) -> std::path::PathBuf {
    let reference = binding.session_ref().unwrap();
    let key = runner.session(&reference).unwrap().unwrap().key;
    let launches = runner.private_host_launches(PI).unwrap();
    let paths = launches[&key].private_host_paths.as_ref().unwrap();
    let supervisor = pi.session_supervisor().unwrap();
    let record = thalamus_holder::record::record_path(
        &thalamus_holder::holders_dir(supervisor.data()),
        &paths.holder_id,
    );
    assert!(record.exists(), "{}", record.display());
    record
}

async fn trip(first: &str, second: &str) {
    let Source {
        mut rig,
        mc,
        binding: mut source,
        mut plan,
        mut covered,
    } = Box::pin(source_chat(&format!("via-{first}-{second}"), false, false)).await;
    plan.as_object_mut().unwrap().remove("model");
    let opencode = Arc::new(crate::opencode2::Opencode2Host::new(
        rig.ledger.clone(),
        rig.config.clone(),
        &rig.root,
    ));
    opencode.set_generation(rig.generation + 1);
    opencode.set_secrets(rig.secrets.clone());
    let claude = claude_at(&rig.root, &rig.ledger);
    let agent = agy::antigravity_host(&rig, std::env::var_os("THALAMUS_ANTIGRAVITY_BIN").unwrap());
    let pi = Arc::new(PiHeadHost::new(rig.ledger.clone()).unwrap());
    let runner = Runner::with_hosts(
        rig.store.clone(),
        crate::high_water::test_handle(&rig.store),
        rig.ledger.clone(),
        BTreeMap::from([
            (OPENCODE2.into(), opencode.clone() as Arc<dyn Host>),
            (PI.into(), pi.clone() as Arc<dyn Host>),
            (CLAUDE.into(), claude.clone() as Arc<dyn Host>),
            (ANTIGRAVITY.into(), agent.clone() as Arc<dyn Host>),
        ]),
        Some(Arc::new(ProviderHandle(rig.provider.clone()))),
    )
    .unwrap();
    crate::runner::test_providers::attach_with_moved_views(
        &runner,
        &rig.store,
        &mc,
        Some(rig.root.join("translated-moved-views")),
    );
    runner.set_harness_move_root(rig.root.clone());
    seal_under(&runner, &rig.root);
    rig.running = Box::pin(crate::opencode2::start(&runner, opencode.clone()))
        .await
        .unwrap();
    Box::pin(opencode.start_server()).await.unwrap();
    let capture = rig.root.join("claude-live");
    let stopped = json!({
        "stopped": [{"text": "Too late.", "hold": 60, "hold_file": "{out}/release"}],
        "stopped-call": [{"tools": [{"name": "knowhow", "input": {}}]}, {"text": "Too late."}],
    });
    let (_upstream, port) = standin(&capture, &stopped);
    let _claude = Box::pin(serve_claude(&runner, &rig.ledger, &claude, port)).await;
    let out = rig.root.join("agy-upstream");
    let (_model, addr) = agy::upstream(&out);
    let _agent = Box::pin(agy::start_antigravity(&runner, &rig, &agent, addr)).await;
    let home = tempfile::tempdir().unwrap();
    pi::person_settings(home.path());
    let (_pi_model, pi_port) =
        stand_in_model(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."), false);
    let commit = pi_hosted::build_commit().unwrap_or_else(|| "012345678".to_owned());
    let config = pi::pi_config(&rig.root, pi_port, &commit);
    let endpoint = open_tests::endpoint_of(&runner, &pi);
    let hosted = pi_hosted::start_for_move_test(
        &endpoint,
        rig.generation + 1,
        &rig.root,
        home.path(),
        commit,
        config,
        rig.secrets.clone(),
    );
    Box::pin(runner.background_recovery()).await;
    let _watcher = runner.spawn_watcher();
    let probe: OpenModel =
        serde_json::from_value(json!({"provider":"probe","id":"probe"})).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(90), async {
        while pi.catalog_limits(&probe) != Ok(Some((32_768, 1_024))) {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("Pi's catalog was never read");

    // The messages of every request that the model of `harness` got.
    let opencode_port = rig.port;
    let asked = |harness: &str| -> Vec<String> {
        let (requests, field): (Vec<Value>, _) = match harness {
            CLAUDE => (claude_requests(&capture), "messages"),
            ANTIGRAVITY => (
                std::fs::read_to_string(out.join("requests.jsonl"))
                    .unwrap_or_default()
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap()["request"].clone())
                    .filter(|r| r["tools"].is_array())
                    .collect(),
                "contents",
            ),
            _ => {
                let port = if harness == PI {
                    pi_port
                } else {
                    opencode_port
                };
                let captures = open_tests::captures(port).into_iter();
                (captures.map(|r| r["body"].clone()).collect(), "messages")
            }
        };
        requests.iter().map(|r| r[field].to_string()).collect()
    };
    // The next answer of `harness`'s model waits, or goes on.
    let hold = |harness: &str, held: bool| {
        let file = match harness {
            CLAUDE => capture.join("release"),
            ANTIGRAVITY => out.join("release"),
            _ => {
                let port = if harness == PI {
                    pi_port
                } else {
                    opencode_port
                };
                let path = if held { "hold-next" } else { "release" };
                let url = format!("http://127.0.0.1:{port}/{path}");
                let mut curl = std::process::Command::new("curl");
                let output = curl.args(["-fsS", &url]).output().unwrap();
                assert!(output.status.success(), "{output:?}");
                return;
            }
        };
        if held {
            let _ = std::fs::remove_file(file);
        } else {
            std::fs::write(file, "").unwrap();
        }
    };

    let mut unanswered: Vec<String> = Vec::new();
    let mut archived: Vec<Value> = Vec::new();
    let mut previous = OPENCODE2;
    let mut last_closed = 0;
    let mut kept = "SOURCE-TURN-2".to_owned();
    for (visit, to) in [first, second, first, OPENCODE2].into_iter().enumerate() {
        let edge = format!("{previous}-to-{to}");
        eprintln!("Starting {edge}");
        for n in 1..=2 {
            let prompt = format!("visit-{visit}-stopped-{n}");
            hold(previous, true);
            Box::pin(stop_before_the_answer(&runner, &source, &prompt, || {
                let requests = asked(previous);
                requests.iter().any(|request| request.contains(&prompt))
            }))
            .await;
            hold(previous, false);
            unanswered.push(prompt);
        }
        let prompt = format!("visit-{visit}-stopped-call");
        Box::pin(stop_during_the_call(&rig, &runner, &source, &prompt)).await;
        unanswered.push(prompt);
        let target = match to {
            CLAUDE => claude_model(),
            ANTIGRAVITY => json!({"provider":"google", "model":agy::MODEL}),
            _ => model(),
        };
        // The active tail was translated to this host's native IDs on the
        // previous switch. Compare it with this host as it enters the archive;
        // every row already archived must keep its original ID on every hop.
        let (_, native) = read_span(&runner, &source, last_closed + 1, covered).await;
        assert_eq!(native.len() as u64, covered - last_closed, "{edge}");
        for row in &native {
            let mid = row["mid"].as_str().unwrap();
            assert!(!mid.is_empty());
            if let Some(old) = archived.iter().find(|old| old["mid"] == mid) {
                panic!(
                    "{edge}: repeated ID {mid} at {} and {}; original {:?}; new {:?}",
                    old["ordinal"], row["ordinal"], old["message"], row["message"]
                );
            }
        }
        let record = (previous == PI).then(|| pi_record(&runner, &pi, &source));
        let moved = Box::pin(switch(&runner, &source, to, &target, &plan, covered)).await;
        assert_eq!(moved.list.source_harness, previous);
        if let Some(record) = record {
            // After an update is undone, version 0.1.4 finds the record at its start, and new Pi
            // chats then have to wait.
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                while record.exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{edge}: the record of the stopped Pi stayed"));
        }
        assert_eq!(moved.list.session.harness, to);
        let border = moved.list.sealed_through.ordinal;
        assert!(border > last_closed, "{edge} did not seal any new messages");
        let (shape, old) = read_through(&runner, &moved.binding, border).await;
        assert_eq!(shape.as_deref(), Some("broca"));
        assert_eq!(old.len() as u64, border);
        archived.extend(native.into_iter().take((border - last_closed) as usize));
        assert_eq!(archived.len(), old.len(), "{edge}");
        for (row, was) in old.iter().zip(&archived) {
            assert_eq!(row["mid"], was["mid"], "{edge}");
            assert_eq!(row["ordinal"], was["ordinal"], "{edge}");
        }
        assert!(json!(old).to_string().contains("SOURCE-PROMPT-0"), "{edge}");
        let prompt = format!("visit-{visit}-first");
        Box::pin(turn(&runner, &moved.binding, &prompt)).await;
        let sent: Vec<_> = asked(to)
            .into_iter()
            .filter(|r| r.contains(&prompt))
            .collect();
        assert_eq!(sent.len(), 1, "{edge}: {sent:?}");
        let text = &sent[0];
        assert_eq!(text.matches(&prompt).count(), 1, "{edge}: {text}");
        assert_eq!(text.matches(&kept).count(), 1, "{edge}: {text}");
        for prompt in unanswered.drain(..) {
            assert_eq!(text.matches(&prompt).count(), 1, "{edge}: {prompt}: {text}");
        }
        assert!(
            text.contains(SUMMARY) && !text.contains("SOURCE-PROMPT-0"),
            "{edge}: {text}"
        );
        eprintln!("Verified {edge}: {border} closed rows, one first request and a completed turn");
        if to == OPENCODE2 {
            break;
        }
        for n in 2..=4 {
            Box::pin(turn(&runner, &moved.binding, &format!("visit-{visit}-{n}"))).await;
        }
        kept = format!("visit-{visit}-last");
        covered = Box::pin(packaged::cover_older_turns(
            &runner,
            &moved.binding,
            2,
            border,
            &kept,
        ))
        .await;
        if to == CLAUDE {
            let reference = moved.binding.session_ref().unwrap();
            assert!(
                !crate::claude_code::host::UNMATCHED_PROMPTS
                    .lock()
                    .unwrap()
                    .contains(&reference),
                "{edge}: the gateway timed out matching a prompt in the translated journal"
            );
        }
        previous = to;
        last_closed = border;
        source = moved.binding;
    }
    hosted.shutdown().await;
    rig.running.shutdown().await;
}
