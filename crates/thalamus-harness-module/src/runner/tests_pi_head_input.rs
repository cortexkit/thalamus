//! Pinned `session.head` bodies for Pi models with different input facts.
//!
//! Three scratch Pi sessions on one runner with a real [`PiHeadHost`](crate::pi_head::PiHeadHost),
//! driven by the RPC stand-in ([`FakePi`](crate::pi_hosted::rpc::tests::FakePi)): a model Pi
//! lists with `image` input, one Pi lists as text-only, and one Pi lists no input facts for
//! at all. Each `session.head` runs through the real dispatch path. The test checks the
//! default speed separately and pins the rest byte for byte to `test-vectors/pi-head-input-v1`.
//! It also asserts each `input` member's facts outright so a semantic change fails by name,
//! not just by bytes.
//!
//! The sessions are transplanted from one scratch stand-in admission, with fixed
//! incarnations and a fixed clock, so the bodies are byte-stable and hold no personal
//! data. Recording is opt-in: `THALAMUS_RECORD_PI_HEAD_INPUT_DIR` names a directory,
//! relative to the repository root, to write the bodies, README and SHA256SUMS to
//! instead of comparing them.
use crate::RunnerAssembly;

use super::*;
use crate::management::OpenModel;
use crate::pi_head::{Model as PiModel, PiHeadHost};
use crate::pi_hosted::rpc::tests::{model as pi_model, FakePi};
use cortexkit_role_llm_runner::read::HeadMeta;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thalamus_harness::contract::{HarnessIdentity, NativeSessionId, SessionId};

/// The published vectors this test pins.
const VECTORS: &str = concat!(
    concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
    "/test-vectors/pi-head-input-v1"
);
/// Opt into recording: names a directory, relative to the repository root, to write the
/// bodies, README and SHA256SUMS to instead of comparing them.
const RECORD_DIR: &str = "THALAMUS_RECORD_PI_HEAD_INPUT_DIR";

/// One pinned case: the scratch session, the Pi model it runs, and the `input` facts its
/// head must carry.
struct Case {
    /// Scratch session name; the file is `pi-<stem>-session-head.json`.
    session: &'static str,
    /// The Pi model the session runs, listed in the stand-in's inventory unless `input`
    /// is `None`.
    model: &'static str,
    /// The `input` facts Pi's model record lists, `None` for a model Pi knows nothing about.
    input: Option<Value>,
    /// The head's `input` member.
    expected: Value,
}

/// The image types a Pi model with `image` input takes, as `session.head` serves them.
fn image_mime_types() -> Value {
    json!([
        "image/png",
        "image/jpeg",
        "image/jpg",
        "image/gif",
        "image/webp",
    ])
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            session: "pi-head-image",
            model: "vision-model",
            input: Some(json!(["text", "image"])),
            expected: json!({
                "attachments": "yes",
                "modalities": ["text", "image"],
                "mime_types": image_mime_types(),
            }),
        },
        Case {
            session: "pi-head-text",
            model: "text-model",
            input: Some(json!(["text"])),
            expected: json!({
                "attachments": "no",
                "modalities": ["text"],
                "mime_types": [],
            }),
        },
        Case {
            session: "pi-head-unknown",
            model: "mystery-model",
            input: None,
            expected: json!({"attachments": "unknown"}),
        },
    ]
}

#[tokio::test]
async fn pi_head_input_bodies_are_pinned() {
    // Admit one seed session on a scratch stand-in; its record is the template each Pi
    // session is transplanted from, so no installed session or live host is needed. The
    // admission's run stays in the template's store and is never transplanted.
    let template = crate::runner::stand_in::fixture();
    template
        .call(
            &crate::runner::stand_in::owner(),
            "session.send",
            json!({"prompt": "seed", "send_id": "pi-head-input-seed"}),
        )
        .await
        .unwrap();
    let seed: SessionRecord = template
        .runner
        .session(&crate::runner::stand_in::owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    drop(template);

    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = Arc::new(PiHeadHost::new(ledger.clone()).unwrap());
    let runner = Runner::with_hosts_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        BTreeMap::from([(
            crate::runner::host::PI.into(),
            host.clone() as Arc<dyn crate::runner::host::Host>,
        )]),
        None,
        Arc::new(|| 1_000_000),
    )
    .unwrap();

    // The stand-in Pi lists the cases' input facts that Pi knows; the unknown case's
    // model stays unlisted. Listed before the first bind, so the background inventory
    // read each bind starts sees them too.
    let pi = FakePi::start();
    {
        let mut state = pi.state.lock().unwrap();
        for case in cases() {
            if let Some(input) = case.input {
                let mut listed = pi_model("test", case.model);
                listed["input"] = input;
                state.models.push(listed);
            }
        }
    }

    const TOKEN: &str = "pi-head-input";
    let _attached = host.host_pi(
        TOKEN,
        PathBuf::from("/pi/sessions/head-input.jsonl"),
        pi.rpc.clone(),
    );
    let mut heads = Vec::new();
    for case in cases() {
        let mut binding = crate::runner::stand_in::owner();
        binding.identity = subc_protocol::BindIdentity::new(crate::runner::host::PI, case.session);
        let reference = binding.session_ref().unwrap();
        let stem = case.session.strip_prefix("pi-head-").unwrap();
        let mut record = seed.clone();
        record.harness = crate::runner::host::PI.into();
        record.session = case.session.into();
        record.key = format!("pi-head-input-{stem}");
        record.launch.session_ref = reference.clone();
        let handle = record.host.as_mut().expect("admission records a host");
        handle.id = SessionId(case.session.into());
        handle.host.harness = HarnessIdentity::Pi;
        handle.native_id = NativeSessionId(case.session.into());
        record.host_model = Some(OpenModel {
            provider: "test".into(),
            id: case.model.into(),
        });
        record.frozen = crate::runner::Shared::new(
            [(
                "model".to_owned(),
                json!({"provider": "test", "model": case.model}),
            )]
            .into_iter()
            .collect(),
        );
        // Fixed so the bodies are byte-stable across runs.
        record.incarnation = format!("inc_pi_head_input_{stem}");
        runner
            .store
            .write(&reference, |tx| tx.put_session(&record, runner.now()))
            .unwrap();
        host.attach(
            &record.key,
            &reference,
            SessionId(case.session.into()),
            PiModel {
                model: OpenModel {
                    provider: "test".into(),
                    id: case.model.into(),
                },
                context_window: 1_000_000,
                max_output_tokens: Some(4096),
            },
        )
        .unwrap();
        host.bind_launch(
            TOKEN,
            &record.key,
            &SessionId(case.session.into()),
            "/project",
        )
        .unwrap();
        heads.push((case, binding));
    }
    pi.until_busy(Some(false)).await;
    pi.rpc.available_models().await.unwrap();

    let record_dir = std::env::var_os(RECORD_DIR).map(|dir| {
        Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../..")
        .join(dir)
    });
    let mut bodies = Vec::new();
    for (case, binding) in &heads {
        let request = json!({"method": "session.head", "params": {}}).to_string();
        let body = runner
            .dispatch(binding, request.as_bytes())
            .await
            .unwrap_or_else(|refusal| panic!("session.head refused: {refusal:?}"));
        let mut head: Value = serde_json::from_str(&body).unwrap();
        // The body is a real head: it decodes through the wire type, and its `input`
        // member is the case's facts outright, not just bytes that happen to match.
        let _: HeadMeta = serde_json::from_value(head.clone()).unwrap();
        assert_eq!(
            head["input"], case.expected,
            "{}: input facts changed",
            case.session
        );
        assert_eq!(
            head["service_tier"], "standard",
            "{}: default speed changed",
            case.session
        );
        // Speed declaration was switched on after v1 was published. Compare the rest
        // to v1 without changing what the recording path captures.
        if record_dir.is_none() {
            head.as_object_mut().unwrap().remove("service_tier");
        }
        let stem = case.session.strip_prefix("pi-head-").unwrap();
        let name = format!("pi-{stem}-session-head.json");
        let pretty = serde_json::to_string_pretty(&head).unwrap() + "\n";
        bodies.push((name, pretty));
    }

    let published = Path::new(VECTORS);
    if let Some(dir) = &record_dir {
        std::fs::create_dir_all(dir).unwrap();
    }
    let mut sums = String::new();
    for (name, pretty) in &bodies {
        if let Some(dir) = &record_dir {
            std::fs::write(dir.join(name), pretty).unwrap();
        } else {
            assert_eq!(
                std::fs::read(published.join(name)).unwrap(),
                pretty.as_bytes(),
                "{name} differs from dispatch; publish a new sample version"
            );
        }
        sums.push_str(&format!(
            "{:x}  {name}\n",
            Sha256::digest(pretty.as_bytes())
        ));
    }
    let readme = std::fs::read(published.join("README.md")).unwrap();
    sums.push_str(&format!("{:x}  README.md\n", Sha256::digest(&readme)));
    if let Some(dir) = record_dir {
        std::fs::write(dir.join("README.md"), readme).unwrap();
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(published.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}
