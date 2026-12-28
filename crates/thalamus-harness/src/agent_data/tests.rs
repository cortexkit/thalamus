use cortexkit_role_agent_data::{self as role, errors::*, refs::Ref, request::Request, Op};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

fn validate_reply(op: Op, value: Value) -> Result<Value, ErrorBody> {
    fn typed<T: serde::de::DeserializeOwned + Serialize>(v: Value) -> Result<Value, ErrorBody> {
        serde_json::from_value::<T>(v)
            .and_then(serde_json::to_value)
            .map_err(|e| ErrorBody::new(RefusalCode::InvalidRequest, e.to_string()))
    }
    match op {
        Op::Describe => typed::<role::describe::DescribeReply>(value),
        Op::Busy => typed::<role::busy::BusyReply>(value),
        Op::Status => typed::<role::status::StatusReply>(value),
        Op::Prepare => typed::<role::prepare::PrepareReply>(value),
        Op::Export => typed::<role::export::ExportReply>(value),
        Op::Diverged => typed::<role::diverged::DivergedReply>(value),
        Op::Import => typed::<role::import::ImportReply>(value),
        Op::Activate | Op::Abort => typed::<role::EmptyReply>(value),
        Op::Release => typed::<role::release::ReleaseReply>(value),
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
        assert_eq!(
            format!("{:x}", Sha256::digest(contents.as_bytes())),
            expected,
            "{name}"
        );
    }
    let cases = vectors("requests.json");
    for case in cases["requests"].as_array().unwrap() {
        decode(case).unwrap();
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
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: case["runner"].as_str().unwrap(),
                harness: case["harness"].as_str().unwrap(),
                session: case["session"].as_str().unwrap(),
            }),
            case["sessionRef"]
        );
    }
}
#[test]
fn published_refusal_vectors() {
    let cases = vectors("op-refusals.json");
    let additive = [
        vectors("digest-mismatch.json"),
        vectors("participant-failed.json"),
        vectors("carried-streams.json"),
    ];
    let additions: Vec<_> = additive
        .iter()
        .flat_map(|file| file["op_additions"].as_array().unwrap())
        .collect();
    for row in cases["ops"].as_array().unwrap() {
        let mut codes = row["codes"].as_array().unwrap().clone();
        codes.extend(
            additions
                .iter()
                .filter(|extra| extra["op"] == row["op"])
                .flat_map(|extra| extra["codes"].as_array().unwrap().iter().cloned()),
        );
        assert_eq!(json!(allowed_refusals(op(&row["op"]))), json!(codes));
    }
    for case in cases["cases"].as_array().unwrap() {
        assert_eq!(
            may_refuse(
                op(&case["op"]),
                &RefusalCode::from_code(case["code"].as_str().unwrap())
            ),
            case["allowed"].as_bool().unwrap()
                || additions.iter().any(|extra| {
                    extra["op"] == case["op"]
                        && extra["codes"].as_array().unwrap().contains(&case["code"])
                })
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
