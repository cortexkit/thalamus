use super::*;
use crate::bridge::tests::post;

const SESSION: &str = "ses_shim";

fn admit(session: &str) -> Value {
    json!({"protocol_version":2,"request_id":uuid::Uuid::new_v4().to_string(),"session_id":session,
        "plugin_version":"0.1.0","bridge_protocols":crate::bridge::bridge_protocols(),"opencode_version":"1.18.35","capabilities":{"model_send_gate":true,"tool_gate":true,"observe_hooks":["event","chat.message","tool.execute.after"],"native_tools":false}})
}

fn envelope(session: &str) -> Value {
    json!({"protocol_version":3,"request_id":uuid::Uuid::new_v4().to_string(),"session_id":session})
}

#[tokio::test]
async fn admission_reports_runner_management_only_when_set() {
    let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
    let launch = bridge.launch().unwrap();
    let (_, reply) = post(
        &bridge.url,
        &launch.token,
        "/bridge/v2/admit",
        admit(SESSION),
    )
    .await;
    assert_eq!(reply["decision"], "allow");
    assert!(
        reply.get("runner_managed").is_none(),
        "unmanaged admission carried the flag"
    );
}

#[tokio::test]
async fn shim_routes_are_fenced_to_the_bound_runner_managed_session() {
    let path = crate::tests::scratch::scratch("shim-fence").join("store.sqlite");
    let (store, _) = crate::tests::open(&path);
    let bridge = Bridge::with_shim_store_for_tests(Arc::new(Health::default()), store).unwrap();
    let launch = bridge.launch().unwrap();
    // Admitted, but not runner-managed.
    post(
        &bridge.url,
        &launch.token,
        "/bridge/v2/admit",
        admit(SESSION),
    )
    .await;
    assert_eq!(
        post(&bridge.url, &launch.token, SYSTEM, envelope(SESSION))
            .await
            .0,
        StatusCode::UNAUTHORIZED,
        "an unmanaged session reached the system route"
    );
    launch.set_runner_managed(true);
    // Past the fence, a request naming no model is refused as invalid, not unauthorized.
    assert_eq!(
        post(&bridge.url, &launch.token, SYSTEM, envelope(SESSION))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        post(&bridge.url, &launch.token, SYSTEM, envelope("ses_other"))
            .await
            .0,
        StatusCode::UNAUTHORIZED,
        "another session used the credential"
    );
    assert_eq!(
        post(&bridge.url, "wrong-token", SYSTEM, envelope(SESSION))
            .await
            .0,
        StatusCode::UNAUTHORIZED,
        "wrong credential accepted"
    );
    // The v3 handshake and step routes were removed with the plugin's full-array step;
    // only the system route remains, since the plugin still composes system text
    // through it.
    for route in ["/bridge/v3/shim/handshake", "/bridge/v3/shim/step"] {
        assert_eq!(
            post(&bridge.url, &launch.token, route, envelope(SESSION))
                .await
                .0,
            StatusCode::NOT_FOUND,
            "{route} still answered"
        );
    }
    bridge.revoke(&launch);
    assert_eq!(
        post(&bridge.url, &launch.token, SYSTEM, envelope(SESSION))
            .await
            .0,
        StatusCode::UNAUTHORIZED,
        "revoked launch accepted"
    );
}

#[tokio::test]
async fn a_refused_large_upload_still_gets_its_reply() {
    // The refusal is decided before the body is read; the bridge drains the upload
    // so the client sees the 401 instead of a reset connection.
    let path = crate::tests::scratch::scratch("shim-drain").join("store.sqlite");
    let (store, _) = crate::tests::open(&path);
    let bridge = Bridge::with_shim_store_for_tests(Arc::new(Health::default()), store).unwrap();
    let mut body = envelope(SESSION);
    body["host_system"] = json!("x".repeat(900_000));
    assert_eq!(
        post(&bridge.url, "wrong-token", SYSTEM, body).await.0,
        StatusCode::UNAUTHORIZED
    );
}

#[test]
fn arbitrary_part_and_insertion_edits_round_trip() {
    for value in [
        json!({"op":"replace_part","mid":"m1","part":2,"value":{"type":"tool","callID":"c1","state":{"output":"short"}}}),
        json!({"op":"insert","anchor_mid":"m1","position":"before","messages":[]}),
        json!({"op":"insert","anchor_mid":"m1","position":"after","messages":[]}),
    ] {
        let edit: Edit = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(edit).unwrap(), value);
    }
    assert!(serde_json::from_value::<Edit>(
        json!({"op":"insert","anchor_mid":"m1","position":"around","messages":[]})
    )
    .is_err());
}
