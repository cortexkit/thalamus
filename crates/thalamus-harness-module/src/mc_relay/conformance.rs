//! Replays the transport part of MC's adapter vectors. Snapshot application is
//! deliberately delegated to the plugin: this module cannot interpret MC pages.
use super::{tests::*, *};
use serde::Deserialize;
use serde_json::Value;
use std::{process::Command, sync::atomic::Ordering, time::Duration};

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/testdata/mc-relay-v1/relay-v1.json"
);
const SHA256: &str = "e0e9c8b3ee8d25d58fb6d5a986275141f6ae007f13de0692d15d5e8d656e9e8c";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Vectors {
    schema: String,
    generator: Value,
    cases: Vec<Case>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    id: String,
    steps: Vec<Step>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    action: Value,
    exchanges: Vec<Exchange>,
    expected: Value,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Exchange {
    method: String,
    request_bytes: String,
    answer_bytes: String,
    delivery: String,
}

// These are host-adapter operations, not extra module RPCs. Explicitly classify
// each action rather than treating an unknown action as an empty exchange list.
fn action_owner(action: &Value) -> Result<&'static str, &'static str> {
    match action["kind"].as_str() {
        Some("bootstrap") => Ok("plugin subscription/setup and initial status"),
        Some("serve") => Ok("plugin admission, operation application and whole-message raw freeze"),
        Some("retry") => Ok("plugin exact persisted operation-version replay"),
        Some("restart") if action["target"] == "relay" => Ok("plugin record/alias hydration"),
        Some("restart") if action["target"] == "module" => {
            Ok("MC store restart; transport remains opaque")
        }
        Some("status") => Ok("plugin paging, cursor/receipt acknowledgement and view admission"),
        Some("publish") => Ok("MC oracle-only compartment publication"),
        Some("pi") => Ok("plugin native entry/branch projection"),
        Some("alias") => Ok("plugin stable entry aliases without ordinal/tag renumbering"),
        // The host reports how the carrying provider response ended. Only the
        // adapter's receipt store reads that report, and the step makes no module call.
        Some("delivery") => Ok("plugin carrying-request completion receipt"),
        Some("delete") => Ok("adapter permanent conversation deletion"),
        Some("step_deleted") => Ok("oracle confirms deleted conversation cannot step"),
        _ => Err("unhandled conformance action"),
    }
}

fn snapshot_requirements(expected: &Value) -> Result<(), String> {
    let object = expected.as_object().ok_or("snapshot is not an object")?;
    let fields = [
        "receipt",
        "served_bytes",
        "lineage_id",
        "served_through_ordinal",
        "after_ordinal",
        "unserved_subjects",
        "last_applied",
        "last_not_applied",
        "coverage",
        "entries",
        "aliases",
    ];
    if object.len() != fields.len() || fields.iter().any(|field| !object.contains_key(*field)) {
        return Err("unclassified snapshot expectation".into());
    }
    Ok(())
}

async fn replay(case: &Case) -> (usize, usize) {
    let script = case
        .steps
        .iter()
        .flat_map(|step| &step.exchanges)
        .map(|exchange| match exchange.delivery.as_str() {
            "answer" if is_module_error(exchange) => {
                Delivery::Module(exchange.answer_bytes.as_bytes().to_vec())
            }
            "answer" => Delivery::Answer(exchange.answer_bytes.as_bytes().to_vec()),
            "transport" => Delivery::Lost,
            "timeout" => Delivery::Late(exchange.answer_bytes.as_bytes().to_vec()),
            mode => panic!("unhandled delivery {mode}"),
        });
    let fake = Fake::new(script);
    let relay = fake.relay(GLOBAL_LIMIT);
    let session = session(&relay, true);
    let mut exchanges = 0;
    for (index, step) in case.steps.iter().enumerate() {
        let owner = action_owner(&step.action).expect("every step must have an explicit handler");
        snapshot_requirements(&step.expected).unwrap();
        if step.action["kind"] == "delivery" {
            assert!(
                step.exchanges.is_empty(),
                "{} step {index}: a delivery report must not reach the module",
                case.id
            );
        }
        eprintln!("{} step {index}: {} => {owner}; {} opaque exchanges; snapshot expectations delegated to plugin", case.id, step.action["kind"], step.exchanges.len());
        for exchange in &step.exchanges {
            assert!(matches!(
                exchange.method.as_str(),
                "transform.declare"
                    | "compaction.setup"
                    | "transform.hook"
                    | "compaction.step"
                    | "compaction.delete"
            ));
            let id = exchanges.to_string();
            let deadline = Instant::now()
                + if exchange.delivery == "timeout" {
                    Duration::from_millis(10)
                } else {
                    Duration::from_secs(3)
                };
            let actual = session
                .request(
                    "session",
                    &id,
                    exchange.request_bytes.as_bytes().to_vec(),
                    deadline,
                )
                .await;
            match exchange.delivery.as_str() {
                "answer" => assert_eq!(
                    actual,
                    Ok(if is_module_error(exchange) {
                        Reply::Module(exchange.answer_bytes.as_bytes().to_vec())
                    } else {
                        Reply::Answer(exchange.answer_bytes.as_bytes().to_vec())
                    }),
                    "{} step {index}",
                    case.id
                ),
                "transport" => assert_eq!(actual, Err(Code::RelayUnavailable)),
                "timeout" => {
                    assert_eq!(actual, Err(Code::Deadline));
                    tokio::time::timeout(Duration::from_secs(1), fake.cancelled.notified())
                        .await
                        .unwrap();
                }
                _ => unreachable!("delivery validated before replay"),
            }
            assert_eq!(
                fake.seen.lock().unwrap()[exchanges],
                exchange.request_bytes.as_bytes(),
                "{} step {index}: request bytes changed",
                case.id
            );
            exchanges += 1;
        }
    }
    assert!(
        fake.script.lock().unwrap().is_empty(),
        "all exchanges consumed"
    );
    assert!(fake.opens.load(Ordering::SeqCst) > 0);
    if case.id == "session-delete-idempotent-and-terminal-step" {
        // Reuse the recorded declaration/setup bytes after the terminal step.
        // This checks relay reuse, not MC's store transaction (recorded upstream).
        let fresh = &case.steps[0].exchanges[..2];
        for (i, exchange) in fresh.iter().enumerate() {
            fake.script
                .lock()
                .unwrap()
                .push_back(Delivery::Answer(exchange.answer_bytes.as_bytes().to_vec()));
            let reply = session
                .request(
                    "session",
                    &format!("fresh-{i}"),
                    exchange.request_bytes.as_bytes().to_vec(),
                    Instant::now() + Duration::from_secs(3),
                )
                .await;
            assert_eq!(
                reply,
                Ok(Reply::Answer(exchange.answer_bytes.as_bytes().to_vec()))
            );
            assert_eq!(
                fake.seen.lock().unwrap()[exchanges + i],
                exchange.request_bytes.as_bytes()
            );
        }
    }
    (case.steps.len(), exchanges)
}

fn is_module_error(exchange: &Exchange) -> bool {
    serde_json::from_str::<Value>(&exchange.answer_bytes)
        .is_ok_and(|answer| answer.get("oracle_error").is_some())
}

#[tokio::test]
async fn mc_vectors_replay_all_steps_and_exact_transport_bytes() {
    let hash = Command::new("python3")
        .args([
            "-c",
            "import hashlib,sys; print(hashlib.sha256(open(sys.argv[1], 'rb').read()).hexdigest())",
            FIXTURE,
        ])
        .output()
        .expect("python3 SHA256 verifier");
    assert!(hash.status.success());
    assert_eq!(
        String::from_utf8(hash.stdout).unwrap().trim(),
        SHA256,
        "fixture SHA256 before parsing"
    );
    let vectors: Vectors = serde_json::from_slice(&std::fs::read(FIXTURE).unwrap()).unwrap();
    assert_eq!(
        vectors.schema, "mc-relay/v1",
        "unknown schemas are not replayable"
    );
    assert_eq!(vectors.generator["version"], 1);
    assert_eq!(vectors.cases.len(), 11);
    let mut steps = 0;
    let mut exchanges = 0;
    for case in &vectors.cases {
        let (s, e) = replay(case).await;
        steps += s;
        exchanges += e;
    }
    assert_eq!((steps, exchanges), (69, 82));
}

#[test]
fn conformance_rejects_unhandled_steps() {
    assert!(action_owner(&serde_json::json!({"kind":"unimplemented-step"})).is_err());
    assert!(action_owner(&serde_json::json!({"kind":"restart","target":"unknown"})).is_err());
    assert!(snapshot_requirements(&serde_json::json!({"new_expectation":true})).is_err());
}

#[tokio::test]
async fn rust_delete_sender_replays_both_pinned_adapter_vectors() {
    struct Script {
        exchanges: std::sync::Mutex<std::collections::VecDeque<(Vec<u8>, Vec<u8>)>>,
    }
    #[async_trait]
    impl Provider for Script {
        async fn open(
            &self,
            _: &SessionScope,
            _: &std::path::Path,
            _: &str,
            _: &str,
        ) -> Result<Arc<dyn Route>, Failure> {
            unreachable!("the conformance route is pre-bound")
        }
    }
    #[async_trait]
    impl Route for Script {
        async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Failure> {
            let (request, reply) = self
                .exchanges
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected delete");
            assert_eq!(bytes, request, "Rust must send the adapter's exact bytes");
            Ok(Reply::Answer(reply))
        }
        fn close(&self) {}
    }
    for (harness, source) in [
        (
            "opencode",
            include_str!("../../testdata/mc-relay-v1/relay-v1.json"),
        ),
        (
            "pi",
            include_str!("../../testdata/mc-relay-pi-v1/relay-pi-v1.json"),
        ),
    ] {
        let vectors: Value = serde_json::from_str(source).unwrap();
        let exchanges: Vec<_> = vectors["cases"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|case| case["steps"].as_array().unwrap())
            .filter(|step| step["action"]["kind"] == "delete")
            .flat_map(|step| step["exchanges"].as_array().unwrap())
            .collect();
        assert_eq!(exchanges.len(), 2);
        let script = Arc::new(Script {
            exchanges: std::sync::Mutex::new(
                exchanges
                    .iter()
                    .map(|e| {
                        (
                            e["request_bytes"].as_str().unwrap().as_bytes().to_vec(),
                            e["answer_bytes"].as_str().unwrap().as_bytes().to_vec(),
                        )
                    })
                    .collect(),
            ),
        });
        let relay = Relay::new(Some(script.clone()), 1);
        let session = relay.session(Some(scope()), "/relay-test".into(), harness.into());
        *session.route.lock().await = Some(script.clone());
        for exchange in exchanges {
            let request: Value =
                serde_json::from_str(exchange["request_bytes"].as_str().unwrap()).unwrap();
            session
                .delete_state(request["params"]["session"].as_str().unwrap())
                .await
                .unwrap();
        }
        assert!(script.exchanges.lock().unwrap().is_empty());
        session.close();
    }
}

#[tokio::test]
async fn deletion_rejects_errors_malformed_answers_and_missing_scope() {
    for delivery in [
        Delivery::Answer(b"{}".to_vec()),
        Delivery::Module(b"secret upstream error".to_vec()),
        Delivery::Lost,
    ] {
        let fake = Fake::new([delivery]);
        let bound = session(&fake.relay(GLOBAL_LIMIT), true);
        assert_eq!(bound.delete_state("session").await, Err("mc_delete_failed"));
        bound.close();
    }
    let fake = Fake::new([]);
    let unscoped = session(&fake.relay(GLOBAL_LIMIT), false);
    assert_eq!(
        unscoped.delete_state("session").await,
        Err("mc_delete_failed")
    );
    assert_eq!(fake.opens.load(Ordering::SeqCst), 0);
}
