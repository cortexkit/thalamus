use super::*;
use cortexkit_role_agent_data::{
    errors::{may_refuse, RefusalCode},
    Op,
};
use serde_json::{json, Value};
use subc_protocol::{Flags, Principal, Priority};

#[test]
fn manifest_offers_the_exact_internal_agent_data_role_in_shipping_builds() {
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    assert!(manifest["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&json!(role::PROVIDES)));
    let service = manifest["provides"]
        .as_array()
        .unwrap()
        .iter()
        .find(|role| role["service_id"] == "agent-data");
    assert!(matches!(
        data::STREAM_NAMING,
        crate::agent_streams::ContainerNaming::SessionRef
    ));
    assert_eq!(
        service.unwrap(),
        &json!({"role":"internal_service","service_id":"agent-data",
        "transport":"bulk", "agent_facing":false,"operations":role::REQUIRED_OPS})
    );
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

/// The reference kinds in these requests are other modules'. Whether this module has such a
/// reference is for `prepare` to say, not for the decoder.
#[test]
fn prepare_requests_of_agents_and_projects_decode() {
    #[derive(serde::Deserialize)]
    struct Case<'a> {
        case: String,
        op: String,
        features: Option<Vec<String>>,
        #[serde(borrow)]
        request: &'a serde_json::value::RawValue,
    }
    const FILE: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/agent-data-refs-v1/prepare-others.json"
    ));
    const SUMS: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/agent-data-refs-v1/SHA256SUMS"
    ));
    let digest = format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(FILE));
    assert!(SUMS.contains(&format!("{digest}  prepare-others.json")));

    let named = |refs: &role::refs::Refs| -> Vec<(String, String)> {
        let refs = refs.iter();
        refs.map(|one| (one.ref_kind.clone(), one.r#ref.clone()))
            .collect()
    };
    let pair = |kind: &str, name: &str| (kind.to_owned(), name.to_owned());
    let mut others = std::collections::BTreeMap::new();
    for case in serde_json::from_str::<Vec<Case>>(FILE).unwrap() {
        assert_eq!(case.op, "agent_data.prepare", "{}", case.case);
        // The bytes of the request as they stand in the file.
        let body = format!(
            "{{\"method\":\"{}\",\"params\":{}}}",
            case.op,
            case.request.get()
        );
        let decoded = data::decode(body.as_bytes())
            .unwrap_or_else(|error| panic!("{}: {error:?}", case.case));
        let role::request::Request::Prepare(request) = &decoded else {
            panic!("{}: not a prepare", case.case)
        };
        let sent: Value = serde_json::from_str(case.request.get()).unwrap();
        assert_eq!(request.cut_id.as_str(), sent["cutId"], "{}", case.case);
        assert_eq!(json!(request.refs), sent["refs"], "{}", case.case);
        assert_eq!(
            request.others.is_some(),
            case.features.is_some(),
            "{}: others goes to those that ask for it",
            case.case
        );
        others.insert(case.case, request.others.as_ref().map(named));
    }
    assert_eq!(
        others,
        std::collections::BTreeMap::from([
            (
                "whole-cut-harness".to_owned(),
                Some(vec![
                    pair("runner-part", "p-1"),
                    pair("runner-part", "p-2"),
                    pair("session", "session-1"),
                ])
            ),
            (
                "whole-cut-runner".to_owned(),
                Some(vec![pair("harness-part", "h-1")])
            ),
            // Not told what else is in the cut, and told that nothing else is.
            ("whole-cut-optional".to_owned(), None),
            ("nothing-else-runner".to_owned(), Some(Vec::new())),
        ])
    );

    for (params, why) in [
        (
            json!({"cutId": "1".repeat(32), "refs": [], "others": null}),
            "null",
        ),
        (
            json!({"cutId": "1".repeat(32), "refs": [{"ref_kind": "session", "ref": "s"}],
                "others": [{"ref_kind": "session", "ref": "s"}]}),
            "a reference in both lists",
        ),
        (
            json!({"cutId": "1".repeat(32), "refs": [], "others": [
                {"ref_kind": "session", "ref": "s"}, {"ref_kind": "session", "ref": "s"}]}),
            "a reference twice",
        ),
    ] {
        let body = json!({"method": "agent_data.prepare", "params": params}).to_string();
        let refused = data::decode(body.as_bytes()).unwrap_err();
        assert_eq!(refused.code, RefusalCode::InvalidRequest, "{why}");
    }
    let elsewhere = json!({"method": "agent_data.export",
        "params": {"cutId": "1".repeat(32), "refs": [], "others": []}});
    let refused = data::decode(elsewhere.to_string().as_bytes()).unwrap_err();
    assert_eq!(refused.code, RefusalCode::InvalidRequest);
}

/// This module lists no `carried_import`. A caller that sends such a request all the same must
/// not have it taken for an ordinary import.
#[test]
fn carried_streams_are_refused_and_never_read_as_a_move() {
    for op in ["diverged", "import", "activate"] {
        let mut body = json!({"method": format!("agent_data.{op}"),
            "params": {"cutId": "1".repeat(32), "refs": []}});
        let plain = data::decode(body.to_string().as_bytes());
        assert!(plain.is_ok(), "{op}: {plain:?}");
        body["params"]["carried"] = json!({"kind": "late", "agent_id": "agent-1", "streams": []});
        let refused = data::decode(body.to_string().as_bytes()).unwrap_err();
        assert_eq!(refused.code, RefusalCode::InvalidRequest, "{op}");
        assert!(refused.message.contains("carried"), "{op}: {refused:?}");
    }
}
