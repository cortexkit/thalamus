use super::*;

#[test]
fn scoped_ui_route_names_the_admitted_session_and_module_identity() {
    let scope: SessionScope = serde_json::from_value(
        serde_json::json!({"owner":"reserved:prefrontal-core","ref":"relay-agent","epoch":11}),
    )
    .unwrap();
    let body = subc::open_body(&scope, "pi", "session", "nonce");
    assert_eq!(
        body["scope"],
        serde_json::json!({"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"relay-agent","scope_epoch":11})
    );
    assert_eq!(
        body["target"],
        serde_json::json!({"kind":"tool_provider","module_id":"magic-context"})
    );
    assert_eq!(body["consumer_identity"]["module_id"], crate::MODULE_ID);
    assert_eq!(body["consumer_identity"]["launch_nonce"], "nonce");
    assert_eq!(body["identity"]["harness"], "pi");
    assert_eq!(body["role_versions"]["tool-provider"], "v1");
}

#[test]
/// A route's binding names no project: Magic Context learns the session's project from
/// the scope the route opens under, so a scope's project changes neither the binding
/// nor the scope the route names.
fn ui_route_binding_names_no_project_and_the_scope_is_unchanged() {
    let mut scope: SessionScope = serde_json::from_value(
        serde_json::json!({"owner":"reserved:prefrontal-core","ref":"relay-agent","epoch":11}),
    )
    .unwrap();
    let plain = subc::open_body(&scope, "opencode", "session", "nonce");
    scope.project_id = Some("opaque-project".into());
    let attributed = subc::open_body(&scope, "opencode", "session", "nonce");
    for body in [&plain, &attributed] {
        assert!(body["identity"].get("project_id").is_none(), "{body}");
        assert!(body["identity"].get("project_root").is_none(), "{body}");
    }
    assert_eq!(attributed["scope"], plain["scope"]);
}

#[test]
fn diagnostic_warning_sanitizes_upstream_code_and_never_logs_the_message() {
    let warnings = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = warnings.clone();
    let diagnostics = Diagnostics::with_warning(move |event| sink.lock().unwrap().push(event));
    diagnostics.record(Failure::upstream(
        "route_open_refused",
        br#"{"code":"unsafe\nsecret/path","message":"PRIVATE_PAYLOAD"}"#,
    ));
    assert_eq!(
        *warnings.lock().unwrap(),
        vec![serde_json::json!({
            "level":"warn",
            "reason":"route_open_refused",
            "code":"invalid_upstream_code"
        })]
    );
    assert!(!diagnostics.snapshot().to_string().contains("PRIVATE"));
}
