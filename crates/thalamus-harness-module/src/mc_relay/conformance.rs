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
const SHA256: &str = "e01149344fbe2df85d0a78bf4d5b63edfb7c6ef5c4628926a48d68e25094aaad";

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
                "transform.declare" | "compaction.setup" | "transform.hook" | "compaction.step"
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
                    Ok(Reply::Answer(exchange.answer_bytes.as_bytes().to_vec())),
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
    (case.steps.len(), exchanges)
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
    assert_eq!(vectors.cases.len(), 10);
    let mut steps = 0;
    let mut exchanges = 0;
    for case in &vectors.cases {
        let (s, e) = replay(case).await;
        steps += s;
        exchanges += e;
    }
    assert_eq!((steps, exchanges), (64, 72));
}

#[test]
fn conformance_rejects_unhandled_steps() {
    assert!(action_owner(&serde_json::json!({"kind":"unimplemented-step"})).is_err());
    assert!(action_owner(&serde_json::json!({"kind":"restart","target":"unknown"})).is_err());
    assert!(snapshot_requirements(&serde_json::json!({"new_expectation":true})).is_err());
}
