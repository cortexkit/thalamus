use super::*;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use std::sync::Arc;
fn ledger() -> (tempfile::TempDir, Ledger) {
    let root = tempfile::tempdir().unwrap();
    let descriptor = StorageDescriptor {
        module_id: "agent-data-tests".into(),
        storage_namespace: "agent-data-tests".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: root.path().join("ledger.db").display().to_string(),
        },
    };
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    let ledger = Ledger::open(store, HoldLimit(100)).unwrap();
    (root, ledger)
}
struct NoHost;
impl HostReader for NoHost {
    fn read(&self, _: &SessionRecord, _: Option<&Path>) -> HostView {
        HostView::missing()
    }
}
fn vectors(file: &str) -> Value {
    serde_json::from_str(role::vectors::file(file).unwrap()).unwrap()
}
fn op(name: &Value) -> Op {
    Op::from_method(&format!("agent_data.{}", name.as_str().unwrap())).unwrap()
}
fn decode(case: &Value) -> std::result::Result<Request, ErrorBody> {
    let mut params = case["params"].clone();
    if let Some(n) = case["expand_refs"].as_u64() {
        params["refs"] = json!((0..n)
            .map(|i| Ref::new("fixture", format!("ref-{i}")))
            .collect::<Vec<_>>());
    }
    Request::decode(case["method"].as_str().unwrap(), &params)
}
#[test]
fn published_request_reply_and_checksum_vectors() {
    for (name, contents) in role::vectors::FILES {
        let expected = role::vectors::SHA256SUMS
            .lines()
            .find(|line| line.ends_with(name))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap();
        assert_eq!(digest(contents.as_bytes()), expected, "{name}");
    }
    let (_root, mut ledger) = ledger();
    let cases = vectors("requests.json");
    for case in cases["requests"].as_array().unwrap() {
        let request = decode(case).unwrap();
        if let Err(error) = ledger.agent_data(&request, &NoHost, &UnwiredDoor) {
            assert_ne!(error.code, RefusalCode::InvalidRequest, "{}", case["name"]);
            assert!(may_refuse(request.op(), &error.code));
        }
    }
    for case in cases["refused"].as_array().unwrap() {
        assert_eq!(
            decode(case).unwrap_err().code.as_str(),
            case["code"].as_str().unwrap(),
            "{}",
            case["name"]
        );
    }
    let cases = vectors("replies.json");
    for case in cases["replies"].as_array().unwrap() {
        let op = Op::from_method(case["method"].as_str().unwrap()).unwrap();
        assert_eq!(
            validate_reply(op, case["reply"].clone()).unwrap(),
            case["reply"],
            "{}",
            case["name"]
        );
    }
    for case in cases["refused"].as_array().unwrap() {
        assert!(
            validate_reply(
                Op::from_method(case["method"].as_str().unwrap()).unwrap(),
                case["reply"].clone()
            )
            .is_err(),
            "{}",
            case["name"]
        );
    }
    for case in vectors("session-refs.json")["cases"].as_array().unwrap() {
        assert_eq!(
            cortexkit_role_llm_runner::session_ref(
                case["harness"].as_str().unwrap(),
                case["project_root"].as_str().unwrap(),
                case["session"].as_str().unwrap()
            ),
            case["sessionRef"]
        );
    }
}
#[test]
fn published_step_vectors_run_through_durable_participant() {
    for case in vectors("steps.json")["transitions"].as_array().unwrap() {
        let (_root, mut ledger) = ledger();
        let cut = CutId::new("0123456789abcdef0123456789abcdef").unwrap();
        let from: Step = serde_json::from_value(case["from"].clone()).unwrap();
        ledger
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO harness_agent_move VALUES (?1,?2,'[]')",
                    params![cut.as_str(), from.as_str()],
                )?;
                Ok(())
            })
            .unwrap();
        let op = op(&case["op"]);
        let params = if op == Op::Describe {
            json!({})
        } else if op == Op::Busy {
            json!({"refs":[]})
        } else if op == Op::Release {
            json!({"refs":[],"cutId":cut,"holder":"other-mac"})
        } else {
            json!({"refs":[],"cutId":cut})
        };
        let request = Request::decode(op.method(), &params).unwrap();
        let result = ledger.agent_data(&request, &NoHost, &UnwiredDoor);
        if let Some(code) = case["refused"].as_str() {
            assert_eq!(result.unwrap_err().code.as_str(), code, "{case}");
        } else {
            result.unwrap();
            let actual = ledger
                .store
                .with_conn(|c| Ok(state(c, &cut)))
                .unwrap()
                .unwrap()
                .0;
            assert_eq!(json!(actual), case["to"], "{case}");
        }
    }
}
#[test]
fn published_ref_sets_and_repeat_vectors_use_persisted_state() {
    for case in vectors("ref-sets.json")["cases"].as_array().unwrap() {
        let (_root, ledger) = ledger();
        let op = op(&case["op"]);
        let cut = CutId::new("0123456789abcdef0123456789abcdef").unwrap();
        let step: Step = serde_json::from_value(case["step"].clone()).unwrap();
        ledger
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO harness_agent_move VALUES (?1,?2,?3)",
                    params![
                        cut.as_str(),
                        step.as_str(),
                        if case["started_with"].is_null() {
                            None
                        } else {
                            Some(case["started_with"].to_string())
                        }
                    ],
                )?;
                Ok(())
            })
            .unwrap();
        let mut params = json!({"refs":case["refs"],"cutId":cut});
        if op == Op::Release {
            params["holder"] = json!("other");
        }
        let request = Request::decode(op.method(), &params).unwrap();
        let result = ledger
            .store
            .with_conn(|c| Ok(preflight(c, &request)))
            .unwrap();
        if case["outcome"] == "ok" {
            assert!(result.unwrap().is_none(), "{case}");
        } else {
            let error = result.unwrap_err().0;
            assert_eq!(json!(error.code), case["outcome"]["code"], "{case}");
            assert_eq!(error.detail.unwrap(), case["outcome"]["detail"], "{case}");
        }
    }
    for case in vectors("idempotency.json")["cases"].as_array().unwrap() {
        let (_root, ledger) = ledger();
        let first = decode(&case["first"]).unwrap();
        let again = decode(&case["again"]).unwrap();
        if let Some((cut, op)) = role::idempotency::key(&first) {
            ledger
                .store
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "INSERT INTO harness_agent_reply VALUES (?1,?2,?3,'{}')",
                        params![cut.as_str(), op.method(), first.params().to_string()],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        let result = ledger
            .store
            .with_conn(|c| Ok(preflight(c, &again)))
            .unwrap();
        match case["outcome"].as_str().unwrap() {
            "replay" => assert_eq!(result.unwrap(), Some(json!({}))),
            "id_reused" => assert_eq!(result.unwrap_err().0.code, RefusalCode::IdReused),
            "new_key" | "exempt" => {
                /* An out-of-order op does not imply it reused another op's request key. */
                assert_ne!(result.err().map(|e| e.0.code), Some(RefusalCode::IdReused));
            }
            outcome => panic!("unexpected outcome {outcome}"),
        }
    }
}
#[test]
fn published_refusal_vectors_and_step_rows() {
    let cases = vectors("op-refusals.json");
    for row in cases["ops"].as_array().unwrap() {
        assert_eq!(json!(allowed_refusals(op(&row["op"]))), row["codes"]);
    }
    for case in cases["cases"].as_array().unwrap() {
        assert_eq!(
            may_refuse(
                op(&case["op"]),
                &RefusalCode::from_code(case["code"].as_str().unwrap())
            ),
            case["allowed"].as_bool().unwrap()
        );
    }
    let cases = vectors("refusals.json");
    for case in cases["refusals"].as_array().unwrap() {
        let body: ErrorBody = serde_json::from_value(case["body"].clone()).unwrap();
        assert_eq!(body.code.is_known(), case["named"].as_bool().unwrap());
        assert_eq!(body.code.retryable(), case["retryable"].as_bool().unwrap());
        assert_eq!(
            format!("{:?}", body.code.driver_action())
                .to_lowercase()
                .replace('_', ""),
            case["driver"].as_str().unwrap().replace('_', "")
        );
        body.typed_detail().unwrap();
    }
    for case in cases["tolerated"].as_array().unwrap() {
        let _: ErrorBody = serde_json::from_value(case["body"].clone()).unwrap();
    }
    for case in cases["detail_refused"].as_array().unwrap() {
        let body: ErrorBody = serde_json::from_value(case["body"].clone()).unwrap();
        assert!(body.typed_detail().is_err());
    }
}
#[test]
fn harness_kinds_and_verbatim_bind_tuple_share_the_contract_hash() {
    for (harness, name, kind) in [
        (HarnessIdentity::Opencode, "opencode", "opencode-session"),
        (HarnessIdentity::Pi, "pi", "pi-session"),
        (
            HarnessIdentity::ClaudeCode,
            "claude-code",
            "claude-code-session",
        ),
    ] {
        let record = SessionRecord {
            harness,
            native_id: NativeSessionId("native".into()),
            project_root: "/work/./project/".into(),
            lane: "fixture".into(),
        };
        let reference = record.reference().unwrap();
        assert_eq!(reference.ref_kind, kind);
        assert_eq!(
            reference.r#ref,
            cortexkit_role_llm_runner::session_ref(name, "/work/./project/", "native")
        );
        assert_ne!(
            reference.r#ref,
            cortexkit_role_llm_runner::session_ref(name, "/work/project", "native")
        );
    }
    let (_root, mut ledger) = ledger();
    let reply = ledger
        .agent_data(
            &Request::decode(role::ops::DESCRIBE, &json!({})).unwrap(),
            &NoHost,
            &UnwiredDoor,
        )
        .unwrap();
    assert_eq!(reply["ref_kinds"], json!(REF_KINDS));
    assert_eq!(reply["stores"][0]["sync_class"], STORE_SYNC_CLASS);
}
