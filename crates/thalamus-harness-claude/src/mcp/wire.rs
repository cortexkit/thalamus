//! Wire snapshots taken from the adapter's real loopback listener, not response helpers.

use super::*;
use std::collections::BTreeMap;

#[tokio::test]
async fn wire_characterization() {
    let (server, owners, _) = bind_server(Duration::ZERO).await;
    owners.insert("known", "head");
    let mut cases = Vec::new();
    for version in ["2024-11-05", "2025-03-26", "2025-06-18", "unknown"] {
        cases.push((
            format!("initialize/{version}"),
            post(&server, "initialize", json!({"protocolVersion":version})),
        ));
    }
    for (label, method, params) in [
        ("catalog", "tools/list", json!({})),
        ("ping", "ping", json!({})),
        ("unknown-method", "absent", json!({})),
        ("call", "tools/call", call("known", "wire")),
        ("unattributed", "tools/call", call("missing", "wire")),
        ("missing-name", "tools/call", json!({})),
        ("unselected", "tools/call", json!({"name":"absent"})),
        (
            "bad-arguments",
            "tools/call",
            json!({"name":"echo","arguments":[]}),
        ),
    ] {
        cases.push((label.into(), post(&server, method, params)));
    }
    for (label, body) in [
        ("parse-error", "{"),
        ("invalid-request", r#"{"id":7,"method":"ping"}"#),
        ("invalid-id", r#"{"jsonrpc":"2.0","id":[],"method":"ping"}"#),
        (
            "notification",
            r#"{"jsonrpc":"2.0","method":"tools/call","params":{"name":"echo"}}"#,
        ),
        ("null-id", r#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#),
    ] {
        let mut req = post(&server, "ping", json!({}));
        *req.body_mut() = Full::new(Bytes::from_static(body.as_bytes()));
        cases.push((label.into(), req));
    }
    for label in [
        "wrong-secret",
        "missing-secret",
        "duplicate-secret",
        "path",
        "method",
        "session",
        "oversize",
    ] {
        let mut req = post(&server, "tools/list", json!({}));
        match label {
            "wrong-secret" => {
                req.headers_mut()
                    .insert("authorization", "Bearer wrong".parse().unwrap());
            }
            "missing-secret" => {
                req.headers_mut().remove("authorization");
            }
            "duplicate-secret" => {
                req.headers_mut()
                    .append("authorization", server.authorization().parse().unwrap());
            }
            "path" => {
                *req.uri_mut() = "/elsewhere".parse().unwrap();
            }
            "method" => {
                *req.method_mut() = Method::GET;
            }
            "session" => {
                req.headers_mut()
                    .insert("mcp-session-id", "another-session".parse().unwrap());
            }
            "oversize" => {
                *req.body_mut() = Full::new(Bytes::from(vec![b' '; 1024 * 1024 + 1]));
            }
            _ => unreachable!(),
        }
        cases.push((label.into(), req));
    }
    let mut captured = BTreeMap::new();
    for (label, req) in cases {
        captured.insert(label, snapshot(request(&server, req).await));
    }
    // Calls now isolate owner panics and enforce catalog-derived execution deadlines.
    // These named failures replace a dropped connection or an indefinitely pending call.
    use thalamus_harness::mcp_front::test_support::{ControlledCarrier, Reply};
    for (label, reply) in [
        ("call-panic", Reply::Panic),
        ("call-owner-down", Reply::OwnerDown),
        ("call-deadline", Reply::Pending),
    ] {
        let carrier = ControlledCarrier::new(Some(Duration::from_millis(20)), reply);
        let failure = McpServer::bind(catalog(), owners.clone(), carrier, Duration::ZERO)
            .await
            .unwrap();
        captured.insert(
            label.into(),
            snapshot(
                request(
                    &failure,
                    post(&failure, "tools/call", call("known", "wire")),
                )
                .await,
            ),
        );
    }
    assert_eq!(
        serde_json::to_value(captured).unwrap(),
        serde_json::from_str::<Value>(include_str!("wire.json")).unwrap()
    );
}

fn snapshot((status, headers, body): (StatusCode, hyper::HeaderMap, Bytes)) -> Value {
    let headers: BTreeMap<_, _> = headers
        .iter()
        .map(|(name, value)| {
            let value = match name.as_str() {
                "date" => {
                    assert!(value.to_str().unwrap().ends_with(" GMT"));
                    "<http-date>"
                }
                "mcp-session-id" => {
                    assert!(!value.is_empty());
                    "<session>"
                }
                _ => value.to_str().unwrap(),
            };
            (name.as_str().to_owned(), value.to_owned())
        })
        .collect();
    json!({"status":status.as_u16(), "headers":headers, "body":String::from_utf8(body.to_vec()).unwrap()})
}
