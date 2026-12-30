use super::*;

#[test]
fn host_settings_visibility_has_exact_conditions() {
    fn collect(node: &Value, path: &str, found: &mut BTreeMap<String, Value>) {
        match node {
            Value::Object(object) => {
                for (key, value) in object {
                    if key == "x-ck-shown-when" {
                        found.insert(path.to_owned(), value.clone());
                    } else {
                        collect(value, &pointer(path, key), found);
                    }
                }
            }
            Value::Array(values) => {
                for (index, value) in values.iter().enumerate() {
                    collect(value, &pointer(path, &index.to_string()), found);
                }
            }
            _ => {}
        }
    }

    let mut found = BTreeMap::new();
    collect(&schema(), "", &mut found);
    let expected = [
        ("opencode2", "worker_server"),
        ("opencode2", "fork_tools"),
        ("opencode2", "drain_max_minutes"),
        ("opencode2", "enabled_providers"),
        ("opencode2", "env"),
        ("pi", "fork_tools"),
        ("pi", "drain_max_minutes"),
        ("pi", "sessions_max"),
        ("pi", "idle_stop_minutes"),
        ("pi", "env"),
        ("claude_code", "fork_tools"),
        ("antigravity", "fork_tools"),
    ]
    .into_iter()
    .map(|(host, field)| {
        (
            format!("/properties/{host}/properties/{field}"),
            json!({"setting": format!("/{host}/enabled"), "equals": true}),
        )
    })
    .collect();
    assert_eq!(found, expected);
    subc_config::Schema::new(schema()).unwrap();
}

#[test]
fn pi_on_demand_limits_are_optional_positive_settings() {
    let defaults = parse(r#"{"pi":{}}"#).unwrap().pi;
    assert_eq!((defaults.sessions_max, defaults.idle_stop_minutes), (6, 2));
    let override_both = parse(r#"{"pi":{"sessions_max":1,"idle_stop_minutes":1}}"#)
        .unwrap()
        .pi;
    assert_eq!(
        (override_both.sessions_max, override_both.idle_stop_minutes),
        (1, 1)
    );
    for field in ["sessions_max", "idle_stop_minutes"] {
        let error = parse(&format!(r#"{{"pi":{{"{field}":0}}}}"#)).unwrap_err();
        assert_eq!(
            error,
            Problem::new(format!("/pi/{field}"), "does not match the settings schema")
        );
    }
}

#[test]
fn generated_schema_matches_the_committed_schema_and_subc_accepts_it() {
    let generated = schema();
    if let Some(output) = std::env::var_os("THALAMUS_WRITE_SETTINGS_SCHEMA") {
        std::fs::write(
            output,
            format!("{}\n", serde_json::to_string_pretty(&generated).unwrap()),
        )
        .unwrap();
    }
    let file = include_bytes!("../../settings/thalamus-harness.schema.json");
    let committed: Value = serde_json::from_slice(file).unwrap();
    assert_eq!(generated, committed);
    let vocabulary: Value = serde_json::from_str(subc_config::VOCABULARY_META_SCHEMA).unwrap();
    let vocabulary = jsonschema::draft202012::new(&vocabulary).unwrap();
    check_annotations(&generated, &vocabulary);
    let managed = subc_config::Schema::new(generated).unwrap();
    let defaults = managed.defaults();
    assert_eq!(defaults["opencode2"]["worker_server"], false);
    assert_eq!(from_effective(&defaults).unwrap(), Settings::default());
    assert_eq!(
        subc_config::raw_digest(file).as_str(),
        "sha256:1b0aca25f536e09759cc7a9ee8361e1782e64b42ee7fe2f6571071966ff94b96"
    );
    assert_eq!(
        managed.digest().unwrap().as_str(),
        "sha256:ae9d05cba9b7760e42f4b1d3b87a5616486035bea703eceeba735031c904ad2e"
    );
}

#[test]
fn module_page_has_one_heading_per_setting() {
    let page = include_str!("../../../../docs/module/thalamus-harness.md");
    let coverage = subc_config::settings_coverage(&schema(), page).unwrap();
    assert!(
        coverage.section_found,
        "the module page has no Settings section"
    );
    assert!(
        coverage.missing.is_empty() && coverage.unknown.is_empty() && coverage.duplicate.is_empty(),
        "module settings headings do not match the schema: {coverage:?}"
    );

    // The coverage checker allows groups without headings. Treat the groups as
    // leaves in a second pass so the page must introduce each group as well.
    let groups = json!({"properties": {"payer": {}, "opencode2": {}, "pi": {}, "claude_code": {}, "antigravity": {}, "personal_apps": {}}});
    let missing_groups = subc_config::settings_coverage(&groups, page)
        .unwrap()
        .missing;
    assert!(
        missing_groups.is_empty(),
        "missing settings group headings: {missing_groups:?}"
    );
}

#[test]
fn settings_levels_match_the_desktop_switch_map() {
    // The desktop Settings screen files each setting under its effective level:
    // the nearest `x-ck-level` on the setting or a group above it, or Advanced
    // when no group above is tagged. `Schema::new` (run by the golden test
    // above) already refuses a union or array with tagged branches or items, a
    // tagged root, and a child simpler than its group; this test pins the exact
    // map the switch reads, so a mistagged setting fails here by name.
    let schema = schema();
    let mut declared = BTreeMap::new();
    collect_levels(&schema, "", &mut declared);
    let expected: BTreeMap<String, String> = [
        ("/carry_containment", "expert"),
        ("/payer", "expert"),
        ("/opencode2", "simple"),
        ("/opencode2/enabled", "simple"),
        ("/opencode2/worker_server", "expert"),
        ("/opencode2/fork_tools", "advanced"),
        ("/opencode2/drain_max_minutes", "advanced"),
        ("/opencode2/enabled_providers", "advanced"),
        ("/opencode2/env", "expert"),
        ("/pi", "simple"),
        ("/pi/enabled", "simple"),
        ("/pi/fork_tools", "advanced"),
        ("/pi/drain_max_minutes", "advanced"),
        ("/pi/sessions_max", "advanced"),
        ("/pi/idle_stop_minutes", "advanced"),
        ("/pi/env", "expert"),
        ("/claude_code", "simple"),
        ("/claude_code/enabled", "simple"),
        ("/claude_code/fork_tools", "advanced"),
        ("/antigravity", "simple"),
        ("/antigravity/enabled", "simple"),
        ("/antigravity/fork_tools", "advanced"),
        ("/personal_apps", "advanced"),
    ]
    .into_iter()
    .map(|(path, level)| (path.to_owned(), level.to_owned()))
    .collect();
    // Exact match: no missing tags, and no stray tags on branches, items, or
    // the schema root.
    assert_eq!(declared, expected);
    // `/payer/declare` carries no tag and inherits the payer group's level.
    let mut effective = expected.clone();
    effective.insert("/payer/declare".to_owned(), "expert".to_owned());
    for (path, want) in &effective {
        let mut cursor = path.as_str();
        let mut found = "advanced";
        loop {
            if let Some(level) = expected.get(cursor) {
                found = level.as_str();
                break;
            }
            match cursor.rsplit_once('/') {
                Some((parent, _)) => cursor = parent,
                None => break,
            }
        }
        assert_eq!(found, want.as_str(), "effective level of {path}");
        // No setting may be simpler than the nearest tagged group above it.
        let mut ancestor = path.as_str();
        while let Some((parent, _)) = ancestor.rsplit_once('/') {
            ancestor = parent;
            if let Some(group) = expected.get(ancestor) {
                assert!(
                    rank(found) >= rank(group),
                    "{path} is simpler than its group {ancestor}"
                );
                break;
            }
        }
    }
}

fn collect_levels(node: &Value, path: &str, declared: &mut BTreeMap<String, String>) {
    if let Some(level) = node.get("x-ck-level").and_then(Value::as_str) {
        assert!(
            ["simple", "advanced", "expert"].contains(&level),
            "unknown level for {path}"
        );
        declared.insert(path.to_owned(), level.to_owned());
    }
    // Skip the `properties` keyword so collected pointers read like settings
    // paths (`/pi/env`), matching the diagnostics the module reports.
    match node {
        Value::Object(object) => {
            for (key, child) in object {
                if key == "properties" {
                    let Some(fields) = child.as_object() else {
                        continue;
                    };
                    for (name, field) in fields {
                        collect_levels(field, &pointer(path, name), declared);
                    }
                } else {
                    collect_levels(child, &pointer(path, key), declared);
                }
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                collect_levels(child, &pointer(path, &index.to_string()), declared);
            }
        }
        _ => {}
    }
}

fn rank(level: &str) -> u8 {
    match level {
        "simple" => 0,
        "advanced" => 1,
        "expert" => 2,
        _ => panic!("unknown level {level}"),
    }
}

fn check_annotations(node: &Value, vocabulary: &jsonschema::Validator) {
    vocabulary.validate(node).unwrap();
    assert!(node["description"]
        .as_str()
        .is_some_and(|text| !text.is_empty()));
    let live = ["live", "module_restart"].contains(&node["x-ck-apply"].as_str().unwrap());
    assert!(live, "{node}");
    assert_eq!(node["x-ck-layers"], json!(["user"]));
    if node["type"] == "object" {
        assert_eq!(node["unevaluatedProperties"], false);
    }
    if node.get("properties").is_none() {
        assert!(node.get("default").is_some() || node["x-ck-required"] == false);
    }
    for key in ["properties", "patternProperties"] {
        if let Some(properties) = node[key].as_object() {
            for (name, property) in properties {
                if key == "properties" {
                    assert!(
                        property["title"]
                            .as_str()
                            .is_some_and(|text| !text.is_empty()),
                        "missing title for {name}"
                    );
                    assert!(
                        property["description"]
                            .as_str()
                            .is_some_and(|text| text.chars().count() <= 120),
                        "missing or long description for {name}"
                    );
                }
                check_annotations(property, vocabulary);
            }
        }
    }
    if let Some(items) = node.get("items") {
        check_annotations(items, vocabulary);
    }
}

#[test]
fn missing_empty_and_sparse_jsonc_settings_resolve_without_writing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("user.jsonc");
    assert_eq!(read(&path).unwrap(), Settings::default());
    assert!(!path.exists());
    std::fs::write(&path, "{}").unwrap();
    assert_eq!(read(&path).unwrap(), Settings::default());
    std::fs::write(
        &path,
        "{ /* stop on restart */ \"carry_containment\": false, }",
    )
    .unwrap();
    assert_eq!(
        read(&path).unwrap(),
        Settings {
            carry_containment: false,
            ..Settings::default()
        }
    );
}

#[test]
fn a_setting_this_version_does_not_know_is_left_out_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("user.jsonc");
    let write = |text: &str| std::fs::write(&path, text).unwrap();
    write(
        r#"{
            // A newer version wrote these two.
            "a_later_part": {"on": true},
            "pi": {"enabled": false, "a/later~one": 1}
        }"#,
    );
    let (settings, left_out) = read_known(&path).unwrap();
    assert!(!settings.pi.enabled);
    assert_eq!(settings.opencode2, Settings::default().opencode2);
    let mut left_out: Vec<_> = left_out.into_iter().map(|p| p.pointer).collect();
    left_out.sort();
    assert_eq!(left_out, ["/a_later_part", "/pi/a~1later~0one"]);
    // Whoever says what is wrong with the file still names it.
    assert!(read(&path).is_err());

    // A wrong value of a known setting isn't unknown, also beside one that is.
    for wrong in [
        r#"{"pi":{"drain_max_minutes":61}}"#,
        r#"{"a_later_part":1,"pi":{"drain_max_minutes":61}}"#,
        r#"{"pi":{"env":{"lower":"value"}}}"#,
        r#"{"a_later_part":1,"pi":{"env":{"NODE_OPTIONS":"value"}}}"#,
    ] {
        write(wrong);
        let error = read_known(&path).unwrap_err();
        assert!(
            error.problem.pointer.starts_with("/pi/"),
            "{wrong}: {error}"
        );
    }
}

#[test]
fn malformed_and_null_settings_never_resolve_as_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("user.jsonc");
    for (text, at) in [
        ("{", ""),
        ("null", ""),
        (r#"{"opencode2":null}"#, "/opencode2"),
        (
            r#"{"opencode2":{"enabled_providers":null}}"#,
            "/opencode2/enabled_providers",
        ),
        (
            r#"{"pi":{"drain_max_minutes":61}}"#,
            "/pi/drain_max_minutes",
        ),
        (r#"{"pi":{"env":{"lower":"sentinel"}}}"#, "/pi/env/lower"),
        (r#"{"payer":{"declare":["pi","pi"]}}"#, "/payer/declare"),
        (
            r#"{"payer":{"declare":["claude-code"]}}"#,
            "/payer/declare/0",
        ),
    ] {
        std::fs::write(&path, text).unwrap();
        let error = read(&path).unwrap_err();
        assert_eq!(error.path, path);
        assert_eq!(error.problem.pointer, at, "{text}: {error}");
        assert!(!error.to_string().contains("sentinel"));
    }
    assert_eq!(
        read(Path::new("relative/settings.jsonc"))
            .unwrap_err()
            .problem
            .reason,
        "user settings path must be absolute"
    );
}

fn refuses(name: &str, value: &str, reason: &str) {
    for pi in [false, true] {
        let mut settings = Settings::default();
        let vars = if pi {
            &mut settings.pi.env
        } else {
            &mut settings.opencode2.env
        };
        vars.insert(name.into(), value.into());
        let error = check(&settings).unwrap_err();
        assert_eq!(
            error.pointer,
            format!("/{}/env/{name}", if pi { "pi" } else { "opencode2" })
        );
        assert_eq!(error.reason, reason);
    }
}

#[test]
fn refuses_names_that_select_code() {
    for name in [
        "DYLD_INSERT_LIBRARIES",
        "LD_PRELOAD",
        "NODE_OPTIONS",
        "NODE_PATH",
        "PYTHONPATH",
        "PYTHONHOME",
        "PYTHONSTARTUP",
        "PERL5LIB",
        "RUBYOPT",
        "RUBYLIB",
        "BASH_ENV",
        "ENV",
    ] {
        refuses(name, "sentinel", "variable selects executable code");
    }
}

#[test]
fn refuses_names_owned_by_the_launchers() {
    for name in ["PATH", "HOME", "THALAMUS_EXTRA"] {
        refuses(name, "sentinel", "variable belongs to the host launcher");
    }
    let mut settings = Settings::default();
    for name in [
        "OPENCODE_CONFIG",
        "OPENCODE_DISABLE_SETTINGS",
        "XDG_CONFIG_HOME",
        "GIT_DIR",
        "CORTEXKIT_VAULT_HOST",
        "SUBC_LAUNCH_NONCE",
    ] {
        settings
            .opencode2
            .env
            .insert(name.into(), "sentinel".into());
        assert_eq!(
            check(&settings).unwrap_err().pointer,
            format!("/opencode2/env/{name}")
        );
        settings.opencode2.env.clear();
    }
    for name in ["PI_CODING_AGENT_DIR", "PI_ANTHROPIC_AUTH_FILE"] {
        settings.pi.env.insert(name.into(), "sentinel".into());
        assert_eq!(
            check(&settings).unwrap_err().pointer,
            format!("/pi/env/{name}")
        );
        settings.pi.env.clear();
    }
}

#[test]
fn refuses_credential_shaped_names() {
    for name in ["KEY", "MY_TOKEN", "MY_DEEP_SECRET", "DATABASE_PASSWORD"] {
        refuses(name, "sentinel", "variable name looks like a credential");
    }
}

#[test]
fn refuses_vault_connection_and_enrollment_names() {
    for name in [
        "CLAUSTRUM_SUBC_CONNECTION",
        "SUBC_CONNECTION_FILE",
        "AUTH_CLAUSTRUM_CONNECTION_FILE",
        "AUTH_CLAUSTRUM_ENROLLMENT_FILE",
    ] {
        refuses(
            name,
            "sentinel",
            "variable names a vault connection or enrollment",
        );
    }
}

#[test]
fn refuses_nul_in_values() {
    refuses("MY_DIR", "sentinel\0suffix", "variable value contains NUL");
}

#[test]
fn refuses_environment_expansion_tokens_in_values() {
    refuses(
        "MY_DIR",
        "sentinel{env:HOME}",
        "variable value contains an expansion token",
    );
}

#[test]
fn refuses_file_expansion_tokens_in_values() {
    refuses(
        "MY_DIR",
        "prefix{file:sentinel}",
        "variable value contains an expansion token",
    );
}
