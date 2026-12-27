use super::*;

fn request(account: &Choice) -> ForkAccountRequest<'_> {
    ForkAccountRequest {
        fork_id: "synthetic-fork",
        run_id: "synthetic-fork-run",
        head_session: "synthetic-head",
        provider: "anthropic",
        model: "synthetic-model",
        conversation_key: "synthetic-fork-session",
        admission_id: "synthetic-fork-admission",
        requested: Some(account),
    }
}

async fn admit_head(relay: &Arc<Relay>, id: &str, head: bool) {
    let selection = relay
        .select_with_hint_until(
            "synthetic-head",
            "synthetic-run",
            "anthropic",
            "synthetic-model",
            None,
            None,
            None,
            None,
            Some(id.into()),
            head,
            None,
            tokio::time::Instant::now() + TIMEOUT,
            || 100,
        )
        .await;
    assert!(matches!(selection.admission, Admission::Chosen(_)));
}

fn last_request(fake: &Fake) -> Value {
    fake.calls
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(_, method, _)| method == "route.account_for")
        .unwrap()
        .2
        .clone()
}

#[tokio::test]
async fn fork_of_uses_the_newest_parent_and_inherits_its_head_turn() {
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() =
        Some(["account_fork_of".into(), "account_head_turn".into()].into());
    let relay = Relay::new(fake.clone());
    admit_head(&relay, "old-parent", true).await;
    admit_head(&relay, "new-parent", true).await;
    let account = relay.latest_admission("synthetic-head").unwrap().0;
    assert!(matches!(
        relay.fork_account_for(request(&account)).await,
        ForkAdmission::Admitted(_)
    ));
    let params = last_request(&fake);
    assert_eq!(
        params,
        json!({
            "provider": "anthropic", "model": "synthetic-model",
            "conversation_key": "synthetic-fork-session",
            "admission_id": "synthetic-fork-admission", "hold_wait_max_s": 0,
            "fork_of": {"admission_id": "new-parent"}, "head_turn": true,
        })
    );
    cortexkit_role_routing::account::parse_account_for_request_serving(
        &params,
        &["account_fork_of", "account_head_turn"],
    )
    .unwrap();
    for field in [
        "requested_account",
        "warm_credential",
        "parent_conversation_key",
        "candidates",
    ] {
        assert!(params.get(field).is_none(), "{field}");
    }
    assert!(relay.latest_admission("synthetic-fork-session").is_none());
    let hold = json!({"code": "account_hold", "detail": {
        "reason": "fork_parent_account_unavailable", "until_ms": 900100
    }});
    *fake.answer.lock().unwrap() = Err(hold.clone());
    assert_eq!(
        relay.fork_account_for(request(&account)).await,
        ForkAdmission::Refused(hold.clone())
    );
    if let Some(directory) = std::env::var_os("THALAMUS_ROUTE_FORK_SAMPLE_DIR") {
        use sha2::{Digest, Sha256};
        let root = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&root).unwrap();
        let mut sums = String::new();
        for (name, value) in [
            ("request.json", params),
            ("hold-answer.json", json!({"error": hold})),
        ] {
            let bytes = serde_json::to_vec(&value).unwrap();
            sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
            std::fs::write(root.join(name), bytes).unwrap();
        }
        std::fs::write(root.join("SHA256SUMS"), sums).unwrap();
    }
}

#[tokio::test]
async fn fork_of_falls_back_to_identical_legacy_bytes_without_a_resolvable_parent() {
    let legacy = br#"{"admission_id":"synthetic-fork-admission","conversation_key":"synthetic-fork-session","hold_wait_max_s":0,"model":"synthetic-model","provider":"anthropic","requested_account":{"account_id":"a","credential_id":"c"}}"#;
    for scenario in [
        "undeclared",
        "unknown",
        "no-parent",
        "other-model",
        "other-provider",
        "other-router",
    ] {
        let fake = Fake::new();
        *fake.capabilities.lock().unwrap() =
            Some(["account_fork_of".into(), "account_head_turn".into()].into());
        let relay = Relay::new(fake.clone());
        admit_head(&relay, "parent", true).await;
        match scenario {
            "undeclared" => *fake.capabilities.lock().unwrap() = Some(BTreeSet::new()),
            "unknown" => *fake.capabilities.lock().unwrap() = None,
            "no-parent" => {
                relay.latest.lock().unwrap().clear();
            }
            "other-model" => {
                relay
                    .latest
                    .lock()
                    .unwrap()
                    .get_mut("synthetic-head")
                    .unwrap()
                    .model = "other".into();
            }
            "other-provider" => {
                relay
                    .latest
                    .lock()
                    .unwrap()
                    .get_mut("synthetic-head")
                    .unwrap()
                    .provider = "other".into();
            }
            "other-router" => *fake.module.lock().unwrap() = Some("other".into()),
            _ => unreachable!(),
        }
        let account = Choice {
            account_id: "a".into(),
            credential_id: "c".into(),
            paid_credits: false,
            method: None,
            provider: None,
        };
        relay.fork_account_for(request(&account)).await;
        assert_eq!(
            serde_json::to_vec(&last_request(&fake)).unwrap(),
            legacy,
            "{scenario}"
        );
    }
}

#[derive(Clone, Default)]
struct ForkLog(Arc<Mutex<Vec<Line>>>);

impl crate::test_tracing::Capture for ForkLog {
    fn event(&self, event: &tracing::Event<'_>) {
        let fields = fields_of(event);
        if fields.get("fork").map(String::as_str) == Some("synthetic-fork") {
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields));
        }
    }
}

#[tokio::test]
async fn fork_of_invalid_parent_warns_with_the_fork_and_answer_code() {
    let log = ForkLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let fake = Fake::new();
    *fake.capabilities.lock().unwrap() = Some(["account_fork_of".into()].into());
    let relay = Relay::new(fake.clone());
    admit_head(&relay, "parent", false).await;
    let account = relay.latest_admission("synthetic-head").unwrap().0;
    let refused = json!({"code": "invalid_request", "detail": {"field": "fork_of"}});
    *fake.answer.lock().unwrap() = Err(refused.clone());
    assert_eq!(
        relay.fork_account_for(request(&account)).await,
        ForkAdmission::Refused(refused)
    );
    assert!(last_request(&fake).get("head_turn").is_none());
    let lines = log.0.lock().unwrap();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].0, tracing::Level::WARN);
    assert_eq!(lines[0].1["fork"], "synthetic-fork");
    assert_eq!(lines[0].1["fork_of"], "true");
    assert_eq!(lines[0].1["routing_answer"], "invalid_request");
}
