use super::*;
use cortexkit_role_agent_data::{
    errors::{may_refuse, RefusalCode},
    Op,
};
use serde_json::{json, Value};
use subc_protocol::{Flags, Principal, Priority};

#[test]
fn manifest_offers_the_exact_internal_agent_data_role_only_in_test_support() {
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    assert_eq!(
        manifest["capabilities"]["provides"]
            .as_array()
            .unwrap()
            .contains(&json!(role::PROVIDES)),
        cfg!(feature = "test-support")
    );
    let service = manifest["provides"]
        .as_array()
        .unwrap()
        .iter()
        .find(|role| role["service_id"] == "agent-data");
    assert_eq!(
        matches!(
            data::STREAM_NAMING,
            crate::agent_streams::ContainerNaming::SessionRef
        ),
        service.is_some()
    );
    if cfg!(feature = "test-support") {
        assert_eq!(
            service.unwrap(),
            &json!({"role":"internal_service","service_id":"agent-data",
            "transport":"bulk", "agent_facing":false,"operations":role::REQUIRED_OPS})
        );
    } else {
        assert!(service.is_none());
    }
}

#[test]
fn stamped_principal_is_the_only_agent_data_caller() {
    let reserved = |module_id: &str| Principal::Reserved {
        module_id: module_id.into(),
    };
    assert!(data::admit(Some(&reserved("entorhinal"))).is_ok());
    for other in [
        None,
        Some(Principal::Direct),
        Some(Principal::Unverified),
        Some(reserved("prefrontal")),
    ] {
        assert_eq!(
            data::admit(other.as_ref()).unwrap_err().code,
            RefusalCode::CallerForbidden
        );
    }
}

#[tokio::test]
async fn agent_data_decodes_published_requests_and_returns_contract_frames() {
    let fixture = crate::runner::stand_in::fixture();
    let (_state, serving) = tokio::sync::watch::channel(Serving::Ready {
        runner: fixture.runner.clone(),
        events: None,
        restorer: None,
        #[cfg(feature = "test-support")]
        opencode2: None,
    });
    let vectors: Value =
        serde_json::from_str(role::vectors::file("requests.json").unwrap()).unwrap();
    let mut seen = std::collections::BTreeSet::new();
    for (valid, cases) in [(true, &vectors["requests"]), (false, &vectors["refused"])] {
        for case in cases.as_array().unwrap() {
            let method = case["method"].as_str().unwrap();
            let mut params = case["params"].clone();
            if let Some(size) = case["expand_refs"].as_u64() {
                params["refs"] = json!((0..size)
                    .map(|i| json!({"ref_kind":"pi-session","ref": i.to_string()}))
                    .collect::<Vec<_>>());
            }
            let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
            let request = data::decode(&body);
            if !valid {
                assert_eq!(
                    request.unwrap_err().code.as_str(),
                    case["code"],
                    "{}",
                    case["name"]
                );
                continue;
            }
            seen.insert(method);
            let request = request.unwrap_or_else(|err| panic!("{}: {err:?}", case["name"]));
            let op = request.op();
            let frame = Frame::build(
                FrameType::Request,
                Flags::new(false, Priority::Passive, false),
                1,
                1,
                1,
                body,
            )
            .unwrap();
            let response = answer(serving.clone(), &frame, request).await.unwrap();
            let response_body: Value = serde_json::from_slice(&response.body).unwrap();
            match response.header.ty {
                FrameType::Response => {
                    assert_eq!(response_body.as_object().unwrap().len(), 1);
                    let result = response_body["result"].clone();
                    match op {
                        Op::Describe => {
                            let _: role::describe::DescribeReply =
                                serde_json::from_value(result).unwrap();
                        }
                        Op::Busy => {
                            let _: role::busy::BusyReply = serde_json::from_value(result).unwrap();
                        }
                        Op::Status => {
                            let _: role::status::StatusReply =
                                serde_json::from_value(result).unwrap();
                        }
                        Op::Abort => {
                            let _: role::EmptyReply = serde_json::from_value(result).unwrap();
                        }
                        _ => panic!("unexpected successful {op:?}: {result}"),
                    }
                }
                FrameType::Error => {
                    let refusal: ErrorBody = serde_json::from_value(response_body).unwrap();
                    assert!(may_refuse(op, &refusal.code), "{op:?}: {refusal:?}");
                    refusal.typed_detail().unwrap();
                }
                other => panic!("unexpected {op:?} frame {other:?}"),
            }
        }
    }
    assert_eq!(seen, role::REQUIRED_OPS.iter().copied().collect());
}
