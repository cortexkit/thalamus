use super::*;

fn fixture() -> (tempfile::TempDir, SealedConfig, Value, Value) {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let config = SealedConfig::create(
        &temp.path().join("sealed"),
        "http://127.0.0.1:41234/v1",
        &test_front(),
    )
    .unwrap();
    let audit = crate::config::clean_audit(&config);
    let skills = json!({"data":[{"cwd":config.workspace(),"skills":[],"errors":[]}]});
    (temp, config, audit, skills)
}

#[test]
fn private_config_has_no_ambient_auth_mcp_or_user_environment() {
    let (_temp, config, audit, skills) = fixture();
    config.audit_effective(&audit, &skills).unwrap();
    let env = config.environment();
    assert_eq!(env["CODEX_HOME"], config.home().display().to_string());
    assert_eq!(
        env["HOME"],
        config.root().join("home").display().to_string()
    );
    assert_ne!(env["HOME"], std::env::var("HOME").unwrap_or_default());
    assert_eq!(env[TOKEN_ENV], "dummy-not-a-user-credential");
    assert_eq!(env.len(), 8);
    for name in [
        "OPENAI_API_KEY",
        "CODEX_API_KEY",
        "OPENAI_BASE_URL",
        "CODEX_PROFILE",
        "HTTP_PROXY",
        "HTTPS_PROXY",
    ] {
        assert!(!env.contains_key(name));
    }
    for line in [
        "supports_websockets = false",
        "requires_openai_auth = false",
        "wire_api = \"responses\"",
        "env_key = \"THALAMUS_CODEX_DUMMY_TOKEN\"",
        "project_doc_max_bytes = 0",
        "plugins = false",
        // Codex keeps its own shell and apply_patch, under the workspace-write sandbox with
        // network access off; the goal tools are switched off.
        "shell_tool = true",
        "goals = false",
        "sandbox_mode = \"workspace-write\"",
        "network_access = false",
        "exclude_tmpdir_env_var = true",
        "exclude_slash_tmp = true",
        "web_search = \"disabled\"",
        // The module front is the only MCP server, and its tools never stop on approval.
        "[mcp_servers.thalamus]\nurl = \"http://127.0.0.1:41235/mcp\"",
        "default_tools_approval_mode = \"approve\"",
        "enabled_tools = [\"echo\"]",
        "required = true",
    ] {
        assert!(config.text().contains(line), "missing {line}");
    }
    assert_eq!(config.text().matches("[mcp_servers.").count(), 1);
    assert!(!config.text().contains("bearer_token_env_var"));
    for forbidden in ["auth.json", "api_key", "profile =", "~/.codex"] {
        assert!(!config.text().contains(forbidden));
    }
    assert!(!config.home().join("auth.json").exists());
    assert!(
        SealedConfig::create(config.root(), "http://127.0.0.1:41234/v1", &test_front()).is_err()
    );
}

#[test]
fn layer_audit_refuses_poisoned_fixtures() {
    let (_temp, config, clean, clean_skills) = fixture();
    config.audit_effective(&clean, &clean_skills).unwrap();
    let fixtures: Value =
        serde_json::from_str(include_str!("../../fixtures/audit-poisons.json")).unwrap();
    let mut checked = 0;
    for poison in fixtures["poisons"].as_array().unwrap() {
        let mut audit = clean.clone();
        let mut skills = clean_skills.clone();
        if let Some(layer) = poison.get("layer") {
            audit["layers"].as_array_mut().unwrap().push(layer.clone());
        }
        if let Some(effective) = poison.get("effective") {
            for (key, value) in effective.as_object().unwrap() {
                audit["config"][key] = value.clone();
            }
        }
        if let Some(skill) = poison.get("skill") {
            skills["data"][0]["skills"] = json!([skill]);
        }
        if let Some(sources) = poison.get("instructionSources") {
            assert!(config
                .audit_instruction_sources(&json!({"instructionSources":sources}))
                .is_err());
        } else {
            assert!(
                config.audit_effective(&audit, &skills).is_err(),
                "accepted poison {}",
                poison["name"]
            );
        }
        checked += 1;
    }
    assert_eq!(checked, 17);
    for key in ["layers", "config"] {
        let mut audit = clean.clone();
        audit.as_object_mut().unwrap().remove(key);
        assert!(config.audit_effective(&audit, &clean_skills).is_err());
    }
    assert!(config.audit_effective(&clean, &json!({"data":[]})).is_err());
}

#[test]
fn filesystem_poison_cannot_hide_behind_suppression_flags() {
    for (base, name) in [
        ("codex", "AGENTS.md"),
        ("codex", "auth.json"),
        ("codex", "skills"),
        ("codex", "plugins"),
        ("codex", "rules"),
        ("workspace", ".agents"),
        ("workspace", ".codex"),
        ("workspace", "AGENTS.md"),
        ("home", ".codex"),
        ("xdg-data", "plugins"),
    ] {
        let (_temp, config, audit, skills) = fixture();
        let poison = config.root().join(base).join(name);
        fs::write(&poison, "POISON").unwrap();
        assert!(
            config.audit_files().is_err(),
            "accepted {}",
            poison.display()
        );
        assert!(config.audit_effective(&audit, &skills).is_err());
    }
    let (_temp, config, _, _) = fixture();
    fs::write(
        config.home().join("config.toml"),
        format!("{}\n[profiles.poison]\nmodel='poison'", config.text()),
    )
    .unwrap();
    assert!(config.audit_files().is_err());
}
#[test]
fn provider_url_refuses_reserved_port_and_non_loopback_routes() {
    validate_url("http://127.0.0.1:41234/v1").unwrap();
    for url in [
        "http://127.0.0.1:9999/v1",
        "http://127.0.0.1:0/v1",
        "https://api.openai.com/v1",
        "http://127.0.0.1:1234/v1\"\nenv_key=\"secret",
        "http://127.0.0.1:1234@evil/v1",
    ] {
        assert!(validate_url(url).is_err());
    }
}

#[cfg(unix)]
#[test]
fn replaced_private_directory_and_config_symlink_are_refused() {
    use std::os::unix::fs::symlink;
    let (_temp, config, _, _) = fixture();
    let path = config.home().join("config.toml");
    let copy = config.root().join("config-copy");
    fs::rename(&path, &copy).unwrap();
    symlink(&copy, &path).unwrap();
    assert!(config.audit_files().is_err());
}

#[cfg(unix)]
#[test]
fn reopening_requires_the_same_private_root_and_config_bytes() {
    use std::os::unix::fs::PermissionsExt;
    let url = "http://127.0.0.1:41234/v1";
    let front = test_front();
    let (temp, config, audit, skills) = fixture();
    let reopened = SealedConfig::open_existing(config.root(), url, &front).unwrap();
    assert_eq!(reopened.root(), config.root());
    assert_eq!(reopened.text(), config.text());
    assert_eq!(reopened.environment(), config.environment());
    reopened.audit_effective(&audit, &skills).unwrap();

    // A different provider means different config bytes than this root was created with.
    assert!(
        SealedConfig::open_existing(config.root(), "http://127.0.0.1:41236/v1", &front).is_err()
    );
    assert!(SealedConfig::open_existing(&temp.path().join("absent"), url, &front).is_err());
    let link = temp.path().join("link");
    std::os::unix::fs::symlink(config.root(), &link).unwrap();
    assert!(SealedConfig::open_existing(&link, url, &front).is_err());

    let file = config.home().join("config.toml");
    let mode = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    mode(&file, 0o644);
    assert!(SealedConfig::open_existing(config.root(), url, &front).is_err());
    mode(&file, 0o600);
    mode(&config.root().join("tmp"), 0o750);
    assert!(SealedConfig::open_existing(config.root(), url, &front).is_err());
    mode(&config.root().join("tmp"), 0o700);
    std::fs::write(&file, format!("{}\n# appended", config.text())).unwrap();
    assert!(SealedConfig::open_existing(config.root(), url, &front).is_err());
    // A second MCP server smuggled in after the front's section is not an earlier front.
    std::fs::write(
        &file,
        format!(
            "{}[mcp_servers.extra]\nurl = \"http://127.0.0.1:1/mcp\"\n",
            config.text()
        ),
    )
    .unwrap();
    assert!(SealedConfig::open_existing(config.root(), url, &front).is_err());
    std::fs::write(&file, config.text()).unwrap();
    SealedConfig::open_existing(config.root(), url, &front).unwrap();
    std::fs::write(config.home().join("AGENTS.md"), "ambient").unwrap();
    assert!(SealedConfig::open_existing(config.root(), url, &front).is_err());
}

/// A new app-server for a resumed session gets a new front: the reopened config names the
/// new endpoint and bearer, every other byte is unchanged, and the old bearer is gone.
#[cfg(unix)]
#[test]
fn reopening_rebinds_the_module_front() {
    let url = "http://127.0.0.1:41234/v1";
    let (_temp, config, _, _) = fixture();
    let next = ToolFrontBinding {
        endpoint: "http://127.0.0.1:41299/mcp".into(),
        authorization: format!("Bearer {}", "f".repeat(64)),
        tools: vec!["echo".into(), "second_tool".into()],
        tool_timeout_sec: 70,
    };
    let reopened = SealedConfig::open_existing(config.root(), url, &next).unwrap();
    let on_disk = fs::read_to_string(config.home().join("config.toml")).unwrap();
    assert_eq!(on_disk, reopened.text());
    assert!(on_disk.contains("url = \"http://127.0.0.1:41299/mcp\""));
    assert!(on_disk.contains("enabled_tools = [\"echo\", \"second_tool\"]"));
    assert!(!on_disk.contains(&test_front().authorization));
    assert_eq!(
        on_disk.split("[mcp_servers.thalamus]").next(),
        config.text().split("[mcp_servers.thalamus]").next()
    );
    assert_eq!(reopened.front(), &next);
    assert!(!config.home().join(".config.toml.new").exists());
    // The config still has to be one `create` could have written.
    SealedConfig::open_existing(config.root(), url, &test_front()).unwrap();
}

#[test]
fn front_binding_refuses_unsafe_values() {
    test_front().validate().unwrap();
    let mut cases = Vec::new();
    for endpoint in [
        "http://127.0.0.1:9999/mcp",
        "http://127.0.0.1:0/mcp",
        "http://127.0.0.1:041235/mcp",
        "http://localhost:41235/mcp",
        "https://127.0.0.1:41235/mcp",
        "http://127.0.0.1:41235/mcp\"\nrequired = false",
    ] {
        let mut front = test_front();
        front.endpoint = endpoint.into();
        cases.push(front);
    }
    for authorization in [
        "Bearer short",
        "Basic 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "Bearer 0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef",
    ] {
        let mut front = test_front();
        front.authorization = authorization.into();
        cases.push(front);
    }
    for tools in [
        vec!["echo", "echo"],
        vec!["bad name"],
        vec!["x\"]"],
        vec![""],
    ] {
        let mut front = test_front();
        front.tools = tools.into_iter().map(String::from).collect();
        cases.push(front);
    }
    let mut front = test_front();
    front.tool_timeout_sec = 0;
    cases.push(front);
    for front in cases {
        assert!(front.validate().is_err(), "accepted {front:?}");
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        assert!(
            SealedConfig::create(&temp.path().join("s"), "http://127.0.0.1:41234/v1", &front)
                .is_err()
        );
    }
}

/// The effective-layer audit records the sandbox and tool set Codex reports, and refuses the
/// launch when either differs from the sealed config.
#[test]
fn audit_refuses_unexpected_sandbox_or_extra_builtin() {
    let (_temp, config, clean, skills) = fixture();
    let policy = config.audit_effective(&clean, &skills).unwrap();
    assert_eq!(
        policy,
        EffectiveToolPolicy {
            sandbox_mode: "workspace-write".into(),
            network_access: false,
            writable_roots: vec![],
            tmpdir_writable: false,
            slash_tmp_writable: false,
            allowed_builtins: vec![
                "apply_patch".into(),
                "exec_command".into(),
                "write_stdin".into()
            ],
            disabled_builtins: vec![
                "web_search".into(),
                "get_goal".into(),
                "create_goal".into(),
                "update_goal".into()
            ],
            module_namespace: "mcp__thalamus".into(),
            module_endpoint: "http://127.0.0.1:41235/mcp".into(),
            module_tools: vec!["echo".into()],
            module_tool_approval: "approve".into(),
        }
    );
    let refused = |edit: &dyn Fn(&mut Value)| {
        let mut audit = clean.clone();
        edit(&mut audit["config"]);
        config.audit_effective(&audit, &skills).unwrap_err()
    };
    assert!(refused(&|c| c["sandbox_mode"] = json!("read-only")).starts_with("unexpected sandbox"));
    assert!(
        refused(&|c| c["sandbox_mode"] = json!("danger-full-access"))
            .starts_with("unexpected sandbox")
    );
    assert!(
        refused(&|c| c["sandbox_workspace_write"]["network_access"] = json!(true))
            .starts_with("unexpected sandbox")
    );
    assert!(
        refused(&|c| c["sandbox_workspace_write"]["exclude_slash_tmp"] = json!(false))
            .starts_with("unexpected sandbox")
    );
    assert!(refused(&|c| c["web_search"] = json!("live")).starts_with("unexpected built-in"));
    for (flag, value) in [
        ("image_generation", json!(true)),
        ("goals", json!(true)),
        ("shell_tool", json!(false)),
        ("tool_suggest", json!(false)),
    ] {
        let error = refused(&|c| c["features"][flag] = value.clone());
        assert!(
            error.starts_with("unexpected built-in feature"),
            "{flag}: {error}"
        );
    }
    assert!(refused(&|c| {
        c["features"].as_object_mut().unwrap().remove("goals");
    })
    .starts_with("feature pin missing"));
    assert!(refused(
        &|c| c["mcp_servers"]["thalamus"]["default_tools_approval_mode"] = json!("prompt")
    )
    .starts_with("unexpected MCP servers"));
    assert!(
        refused(&|c| c["mcp_servers"]["thalamus"]["enabled_tools"] = json!(["echo", "extra"]))
            .starts_with("unexpected MCP servers")
    );
    assert!(
        refused(&|c| c["mcp_servers"]["other"] = json!({"command": "x"}))
            .starts_with("unexpected MCP servers")
    );
    assert!(refused(&|c| c["tools"] = json!({"web_search": true})).starts_with("unexpected tools"));
}
