use super::*;
use serde_json::json;
use subc_protocol::config::{ConfigLayerSnapshot, ConfigStatus, ConfigView};

pub(crate) fn request(bytes: Option<&str>) -> ConfigReviewRequest {
    ConfigReviewRequest::new(
        0,
        vec![ConfigLayerSnapshot::file(
            MODULE_ID,
            ConfigLayer::User,
            "/unused/settings.jsonc",
            bytes.map(|s| s.as_bytes().to_vec()),
        )],
        None,
    )
}

#[test]
fn review_applies_user_overlay_to_defaults_without_reading_the_snapshot_path() {
    let reviewed = candidate(&request(Some(
        r#"{
        // False, zero, and empty values are not omissions.
        "pi": {"enabled": false, "drain_max_minutes": 0, "env": {"EXTRA": ""}},
        "opencode2": {"enabled_providers": ["z-provider", "a-provider"], "env": {}},
        "payer": {"declare": []},
    }"#,
    )))
    .unwrap();
    assert_eq!(
        reviewed.effective,
        json!({
            "carry_containment": true,
            "claude_code": {"enabled": true, "fork_tools": true},
            "antigravity": {"enabled": true, "fork_tools": true},
            "opencode2": {"enabled": true, "fork_tools": true, "drain_max_minutes": 10,
                          "env": {}, "enabled_providers": ["z-provider", "a-provider"],
                          "worker_server": false},
            "payer": {"declare": []},
            "pi": {"enabled": false, "fork_tools": true, "drain_max_minutes": 0,
                   "sessions_max": 6, "idle_stop_minutes": 2, "env": {"EXTRA": ""}},
            "personal_apps": {},
        })
    );
    for (path, layer) in [
        ("/pi/drain_max_minutes", Layer::User),
        ("/pi/env/EXTRA", Layer::User),
        ("/pi/fork_tools", Layer::Default),
        ("/payer/declare", Layer::User),
        ("/opencode2/enabled_providers", Layer::User),
        ("/opencode2/worker_server", Layer::Default),
    ] {
        assert_eq!(reviewed.sources[path], layer, "{path}");
    }
    let absent = candidate(&request(None)).unwrap();
    assert_eq!(
        absent,
        candidate(&request(Some(r#"{"pi":{},"opencode2":{"env":{}}}"#))).unwrap()
    );
    assert!(absent
        .effective
        .pointer("/opencode2/enabled_providers")
        .is_none());
    assert_eq!(
        absent.effective["payer"]["declare"],
        json!(["antigravity", "claude_code", "opencode", "pi"])
    );
}

#[test]
fn review_uses_the_immutable_base_and_reports_source_only_changes() {
    let mut input = request(Some(
        r#"{"carry_containment":true,"pi":{"env":{"EXTRA":""}}}"#,
    ));
    let mut old = candidate(&request(None)).unwrap();
    old.effective["pi"]["sessions_max"] = json!(8);
    input.base_generation = 9;
    input.base = Some(ConfigView::new(
        9,
        old.effective,
        old.sources,
        vec![],
        ConfigStatus::Active,
    ));
    let reply = review(input);
    assert!(reply.refusals.is_empty());
    assert_eq!(
        reply
            .fields
            .iter()
            .map(|f| f.path.as_str())
            .collect::<Vec<_>>(),
        [
            "/carry_containment",
            "/pi/env",
            "/pi/env/EXTRA",
            "/pi/sessions_max"
        ]
    );
    let contain = &reply.fields[0];
    assert_eq!(contain.old, contain.new);
    assert_eq!(
        (contain.old_source, contain.new_source),
        (Layer::Default, Layer::User)
    );
    assert_eq!(
        reply.fields[1].new,
        RecordedValue::new(json!({"EXTRA": ""}))
    );
    assert_eq!(reply.fields[1].new_source, Layer::User);
    assert_eq!(reply.fields[2].old, RecordedValue::new(Value::Null));
    assert_eq!(reply.fields[3].old, RecordedValue::new(json!(8)));
    assert_eq!(reply.fields[3].new, RecordedValue::new(json!(6)));
    assert!(reply
        .fields
        .iter()
        .all(|field| field.apply == ApplyKind::ModuleRestart));
}

#[test]
fn a_change_of_a_persons_own_apps_applies_without_a_new_start() {
    let mut input = request(Some(
        r#"{"personal_apps": {"prof-1": {"guidance": false, "projects": {"pj-1": {"guidance": true}}}}}"#,
    ));
    let old = candidate(&request(None)).unwrap();
    input.base = Some(ConfigView::new(
        9,
        old.effective,
        old.sources,
        vec![],
        ConfigStatus::Active,
    ));
    let reply = review(input);
    assert!(reply.refusals.is_empty());
    assert!(!reply.fields.is_empty());
    for field in &reply.fields {
        assert_eq!(field.apply, ApplyKind::Live, "{}", field.path);
    }
}

fn refuses(text: &str, pointer: &str, reason: &str) {
    let reply = review(request(Some(text)));
    assert!(reply.fields.is_empty());
    assert_eq!(
        reply.refusals,
        [ConfigReviewRefusal::new(
            "value_invalid",
            vec![pointer.into()],
            vec![reason.into()]
        )]
    );
}

#[test]
fn review_refuses_null_and_section_type_conflicts() {
    for (value, path) in [
        ("null", "/pi"),
        ("false", "/pi"),
        (r#"{"enabled":null}"#, "/pi/enabled"),
        (r#"{"drain_max_minutes":61}"#, "/pi/drain_max_minutes"),
    ] {
        refuses(
            &format!(r#"{{"pi":{value}}}"#),
            path,
            "does not match the settings schema",
        );
    }
}

#[test]
fn review_refuses_undeclared_keys_in_sections_and_maps() {
    refuses(
        r#"{"pi":{"other":1}}"#,
        "/pi/other",
        "this version doesn't know this setting",
    );
    refuses(
        r#"{"opencode2":{"env":{"lower":"value"}}}"#,
        "/opencode2/env/lower",
        "invalid variable name",
    );
}

#[test]
fn review_refuses_duplicate_map_entries_instead_of_using_the_last_value() {
    refuses(
        r#"{"pi":{"env":{"EXTRA":"first","EXTRA":"last"}}}"#,
        "",
        "invalid or repeated settings field",
    );
}

#[test]
fn review_refuses_variables_that_select_code() {
    refuses(
        r#"{"opencode2":{"env":{"LD_PRELOAD":"value"}}}"#,
        "/opencode2/env/LD_PRELOAD",
        "variable selects executable code",
    );
}

#[test]
fn review_refuses_variables_owned_by_either_launcher() {
    refuses(
        r#"{"pi":{"env":{"THALAMUS_PI_EXAMPLE":"value"}}}"#,
        "/pi/env/THALAMUS_PI_EXAMPLE",
        "variable belongs to the host launcher",
    );
    refuses(
        r#"{"opencode2":{"env":{"OPENCODE_CONFIG":"value"}}}"#,
        "/opencode2/env/OPENCODE_CONFIG",
        "variable belongs to the host launcher",
    );
}

#[test]
fn review_refuses_both_kinds_of_expansion_token() {
    for token in ["{env:HOME}", "{file:secret}"] {
        refuses(
            &format!(r#"{{"pi":{{"env":{{"EXTRA":"{token}"}}}}}}"#),
            "/pi/env/EXTRA",
            "variable value contains an expansion token",
        );
    }
}

#[test]
fn review_refuses_credential_shaped_variables() {
    refuses(
        r#"{"pi":{"env":{"MY_API_KEY":"not echoed"}}}"#,
        "/pi/env/MY_API_KEY",
        "variable name looks like a credential",
    );
}

#[test]
fn review_refuses_vault_connection_and_enrollment_variables() {
    refuses(
        r#"{"pi":{"env":{"CLAUSTRUM_SUBC_CONNECTION":"value"}}}"#,
        "/pi/env/CLAUSTRUM_SUBC_CONNECTION",
        "variable names a vault connection or enrollment",
    );
    refuses(
        r#"{"opencode2":{"env":{"AUTH_CLAUSTRUM_ENROLLMENT_FILE":"value"}}}"#,
        "/opencode2/env/AUTH_CLAUSTRUM_ENROLLMENT_FILE",
        "variable names a vault connection or enrollment",
    );
}

#[test]
fn review_refuses_workspace_and_project_even_when_the_file_is_missing() {
    for layer in [ConfigLayer::Workspace, ConfigLayer::Project] {
        let result = review(ConfigReviewRequest::new(
            0,
            vec![ConfigLayerSnapshot::file(
                MODULE_ID,
                layer,
                "/unused/settings.jsonc",
                None,
            )],
            None,
        ));
        assert_eq!(result.refusals[0].code, "layer_not_permitted");
        assert!(result.fields.is_empty());
    }
}
