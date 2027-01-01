use super::*;
use serde_json::Value;

pub(crate) fn at(root: &Path) -> std::sync::Arc<LaunchConfig> {
    std::sync::Arc::new(
        LaunchConfig::read(root, &root.join("config.json"), &root.join("user.jsonc")).unwrap(),
    )
}

#[test]
fn format_two_refuses_non_deployment_keys_at_any_depth_without_values() {
    for (value, expected) in [
        (
            json!({"format":2,"carry_containment":"sentinel"}),
            "/carry_containment",
        ),
        (json!({"format":2,"vault_relay":"sentinel"}), "/vault_relay"),
        (
            json!({"format":2,"agent_streams":"sentinel"}),
            "/agent_streams",
        ),
        (
            json!({"format":2,"opencode2":{"executable":"/o","plugin":"/p","providers":{"enabled_providers":"sentinel"}}}),
            "/opencode2/providers/enabled_providers",
        ),
        (
            json!({"format":2,"opencode2":{"executable":"/o","plugin":"/p","hosts":{"auth":{"bad":"sentinel"}}}}),
            "/opencode2/hosts/auth",
        ),
        (
            json!({"format":2,"pi":{"hosted_heads":{"pi":"/p","node":"/n","a/b~":"sentinel"}}}),
            "/pi/hosted_heads/a~1b~0",
        ),
        (
            json!({"format":2,"claude_code":{"executable":"/c","version":"sentinel","fork_tools":true}}),
            "/claude_code/fork_tools",
        ),
    ] {
        let problem = Deployment::parse(value.to_string().as_bytes())
            .err()
            .unwrap();
        assert_eq!(problem.pointer, expected, "{problem:?}");
        assert!(!format!("{problem:?}").contains("sentinel"));
    }
}

fn installed() -> serde_json::Value {
    json!({"format":2,
        "opencode2":{"executable":crate::tests::absolute_path("/o"),"plugin":crate::tests::absolute_path("/p")},
        "pi":{},
        "claude_code":{"executable":crate::tests::absolute_path("/c"),"version":crate::claude_code::process::PINNED_VERSION}
    })
}

#[test]
fn deployment_uses_bundled_plugins_when_paths_are_omitted() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut card = installed();
    card["opencode2"].as_object_mut().unwrap().remove("plugin");
    std::fs::write(root.join("config.json"), card.to_string()).unwrap();
    let config = at(root);
    assert_eq!(
        config.opencode2.as_ref().unwrap().plugin,
        RuntimeTree::OpenCode2.folder(root)
    );
    assert_eq!(
        config.claude_code.as_ref().unwrap().plugin,
        Some(RuntimeTree::ClaudeCode.folder(root))
    );
    assert!(config.plugin_fallbacks.is_empty());
}

#[test]
fn deployment_reports_missing_plugin_overrides_without_degrading_health() {
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut card = installed();
    let open = root.join("open-override");
    let claude = root.join("claude-override");
    card["opencode2"]["plugin"] = json!(open);
    card["claude_code"]["plugin"] = json!(claude);
    fs::write(root.join("config.json"), card.to_string()).unwrap();

    let config = at(root);
    assert_eq!(
        config.opencode2.as_ref().unwrap().plugin,
        RuntimeTree::OpenCode2.folder(root)
    );
    assert_eq!(
        config.claude_code.as_ref().unwrap().plugin,
        Some(RuntimeTree::ClaudeCode.folder(root))
    );
    let health = crate::health::Health::default();
    health.connected(true);
    health.storage(None);
    health.plugin_fallbacks(config.plugin_fallbacks.clone());
    let (status, _, metrics) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Ok);
    for (component, path) in [("opencode2_plugin", &open), ("claude_code_plugin", &claude)] {
        let report = &metrics["components"][component];
        assert_eq!(report["ready"], true);
        assert!(report["reason"]
            .as_str()
            .unwrap()
            .contains(path.to_str().unwrap()));
        fs::create_dir(path).unwrap();
    }

    let config = at(root);
    assert_eq!(config.opencode2.as_ref().unwrap().plugin, open);
    assert_eq!(config.claude_code.as_ref().unwrap().plugin, Some(claude));
    assert!(config.plugin_fallbacks.is_empty());
}

#[test]
fn claude_code_deployment_accepts_only_supported_releases() {
    for version in [
        "2.1.330", "2.1.331", "2.1.332", "2.1.335", "2.1.336", "2.1.337", "2.1.341", "2.1.346",
        "2.1.347", "2.1.348", "2.1.349", "2.1.350", "2.1.351", "2.1.352", "2.1.353", "2.1.354",
        "2.1.355", "2.1.356", "2.1.357", "2.1.358",
    ] {
        let mut card = installed();
        card["claude_code"]["version"] = json!(version);
        assert!(Deployment::parse(card.to_string().as_bytes()).is_ok());
    }
    let mut card = installed();
    card["claude_code"]["version"] = json!("2.1.333");
    assert_eq!(
        Deployment::parse(card.to_string().as_bytes())
            .err()
            .unwrap()
            .pointer,
        "/claude_code/version"
    );
}

#[test]
fn deployment_sections_cannot_be_positional_arrays() {
    for (value, expected) in [
        (json!([2]), ""),
        (json!({"format":2, "pi":[]}), "/pi"),
        (
            json!({"format":2, "opencode2":{"executable":"/o", "plugin":"/p", "hosts":{"logins":[["anthropic","vault"]]}}}),
            "/opencode2/hosts/logins/0",
        ),
    ] {
        let problem = Deployment::parse(value.to_string().as_bytes())
            .err()
            .unwrap();
        assert_eq!(problem.pointer, expected, "{problem:?}");
    }
}

fn resolve(card: &serde_json::Value, settings: Settings) -> LaunchConfig {
    LaunchConfig::resolve(
        Path::new(""),
        Deployment::parse(card.to_string().as_bytes()).unwrap(),
        settings,
    )
}

#[test]
#[cfg(not(windows))]
fn legacy_closed_history_does_not_change_deployment() {
    let default = resolve(&json!({"format": 2}), Settings::default());
    for section in [
        json!({"enabled": true, "sessions": ["one-chat"]}),
        json!({"enabled": false}),
        json!({"ignored": [null, 1]}),
    ] {
        let legacy = resolve(
            &json!({"format": 2, "closed_history": section}),
            Settings::default(),
        );
        assert!(legacy.same_settings(&default));
    }
}

#[test]
fn pi_sign_in_plugins_are_deployment_paths_in_order() {
    let exe = std::env::current_exe().unwrap();
    let mut card = json!({"format": 2, "pi": {"hosted_heads": {
        "pi": exe.with_file_name("cli.js"), "node": exe.parent().unwrap()
    }}});
    let resolved = |card: &Value| {
        resolve(card, Settings::default())
            .pi
            .unwrap()
            .hosted_heads
            .unwrap()
            .plugins
    };
    assert_eq!(resolved(&card), None);
    let plugins = ["pi-openai-auth", "pi-anthropic-auth", "pi-antigravity-auth"]
        .map(|name| exe.with_file_name(name));
    card["pi"]["plugins"] = json!(plugins);
    assert_eq!(resolved(&card), Some(plugins.into()));
    card["pi"]["plugins"] = json!([]);
    assert_eq!(resolved(&card), Some(vec![]));

    for (invalid, pointer) in [
        (Value::Null, "/pi/plugins"),
        (json!(["relative"]), "/pi/plugins/0"),
    ] {
        card["pi"]["plugins"] = invalid;
        let problem = Deployment::parse(card.to_string().as_bytes())
            .err()
            .unwrap();
        assert_eq!(problem.pointer, pointer);
    }
    card["pi"].as_object_mut().unwrap().remove("plugins");
    card["pi"]["hosted_heads"]["plugins"] = json!([]);
    let problem = Deployment::parse(card.to_string().as_bytes())
        .err()
        .unwrap();
    assert_eq!(problem.pointer, "/pi/hosted_heads/plugins");
}

#[test]
fn personal_chats_open_when_asked_unless_the_deployment_says_otherwise() {
    let default = resolve(&json!({"format":2}), Settings::default());
    let disabled = resolve(
        &json!({"format":2,"personal_chats":{"enabled":false}}),
        Settings::default(),
    );
    let enabled = resolve(
        &json!({"format":2,"personal_chats":{"enabled":true}}),
        Settings::default(),
    );
    assert_eq!(default.personal_chats, None);
    assert_eq!(disabled.personal_chats, Some(false));
    assert_eq!(enabled.personal_chats, Some(true));
    #[cfg(not(windows))]
    {
        assert!(!default.same_settings(&disabled));
        assert!(!default.same_settings(&enabled));
    }
    assert!(Deployment::parse(br#"{"format":2,"personal_chats":{"enabled":"true"}}"#).is_err());
}

#[test]
fn installed_hosts_use_defaults_without_creating_a_user_file() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("config.json"), installed().to_string()).unwrap();
    let config = at(dir.path());
    assert!(config.settings.carry_containment);
    assert!(config.opencode2.as_ref().unwrap().fork_tools);
    assert!(config.claude_code.as_ref().unwrap().fork_tools);
    assert!(config.pi.as_ref().unwrap().fork_tools);
    assert!(!dir.path().join("user.jsonc").exists());
    let vacant = resolve(&json!({"format":2}), Settings::default());
    assert!(vacant.opencode2.is_none() && vacant.claude_code.is_none());
    // Claude Code needs no section: its program is looked for on this computer. A section
    // wins, and the setting switches off both.
    assert!(vacant.finds_claude_code && !config.finds_claude_code);
    assert!(vacant.finds_opencode2 && !config.finds_opencode2);
    assert!(vacant.finds_pi() && !config.finds_pi());
    // Where the settings file lies is no setting: a daemon upgrade restarts nothing for it.
    #[cfg(not(windows))]
    assert!(vacant.same_settings(&vacant.clone().beside(&dir.path().join("user.jsonc"))));
    // The model facts come with an OpenCode that has no model list of its own.
    assert!(vacant.model_facts_enabled && !config.model_facts_enabled);
    let mut settings = Settings::default();
    settings.opencode2.enabled = false;
    settings.pi.enabled = false;
    settings.claude_code.enabled = false;
    let disabled = resolve(&installed(), settings);
    assert!(
        disabled.opencode2.is_none() && disabled.pi.is_none() && disabled.claude_code.is_none()
    );
    let mut settings = Settings::default();
    settings.claude_code.enabled = false;
    settings.opencode2.enabled = false;
    let off = resolve(&json!({"format":2}), settings);
    assert!(!off.hosts_claude_code() && !off.hosts_opencode2());
    assert!(!off.model_facts_enabled);
}

#[test]
fn antigravity_requires_both_configuration_switches_and_an_accepted_release() {
    let exe = std::env::current_exe().unwrap();
    let mut card = json!({"format":2,"antigravity":{
        "enabled":true,"version":"1.5.29","executable":exe,
    }});
    let off = crate::settings::parse(r#"{"antigravity":{"enabled":false}}"#).unwrap();
    assert!(!resolve(&card, off.clone()).hosts_antigravity());
    // Without a section the program is looked for on this computer.
    let vacant = json!({"format":2});
    assert!(resolve(&vacant, Settings::default()).finds_antigravity);
    assert!(!resolve(&vacant, off).hosts_antigravity());
    let settings = Settings::default();
    for version in ["1.5.29", "1.5.32", "1.6.1", "1.6.7"] {
        card["antigravity"]["version"] = json!(version);
        let launch = resolve(&card, settings.clone()).antigravity.unwrap();
        assert_eq!(launch.executable, exe);
        assert_eq!(launch.version, version);
        assert!(launch.gateway);
        assert!(!resolve(&card, settings.clone()).finds_antigravity);
    }
    card["antigravity"]["enabled"] = json!(false);
    assert!(!resolve(&card, settings).hosts_antigravity());
    card["antigravity"]["version"] = json!("1.5.30");
    assert_eq!(
        Deployment::parse(card.to_string().as_bytes())
            .err()
            .unwrap()
            .pointer,
        "/antigravity/version"
    );
}

#[test]
fn providers_follow_the_explicit_list_then_first_seen_logins_then_launcher_default() {
    let mut card = installed();
    let mut settings = Settings::default();
    let provider = json!({"stand-in":{"options":{"baseURL":"http://localhost"}}});
    card["opencode2"]["providers"] = json!({"provider":provider, "model":"stand-in/model"});
    assert!(resolve(&card, settings.clone())
        .opencode2
        .unwrap()
        .server_providers()
        .get("enabled_providers")
        .is_none());
    card["opencode2"]["hosts"] = json!({"logins":[
        {"provider":"zeta","method":"one"},
        {"provider":"alpha","method":"one"},
        {"provider":"zeta","method":"two"},
    ]});
    assert_eq!(
        resolve(&card, settings.clone())
            .opencode2
            .unwrap()
            .server_providers()["enabled_providers"],
        json!(["zeta", "alpha"])
    );
    settings.opencode2.enabled_providers = Some(Vec::new());
    assert_eq!(
        resolve(&card, settings.clone())
            .opencode2
            .unwrap()
            .server_providers()["enabled_providers"],
        json!([])
    );
    settings.opencode2.enabled_providers = Some(vec!["alpha".into(), "beta".into()]);
    let resolved = resolve(&card, settings);
    let providers = resolved.opencode2.unwrap().server_providers();
    assert_eq!(providers["enabled_providers"], json!(["alpha", "beta"]));
    assert_eq!(providers["provider"], provider);
    assert_eq!(providers["model"], "stand-in/model");
    assert_eq!(resolved.warnings.len(), 1);
    assert_eq!(
        resolved.warnings[0].pointer,
        "/opencode2/enabled_providers/1"
    );
    assert!(!format!("{:?}", resolved.warnings).contains("beta"));
}

#[test]
fn card_wins_collisions_and_neither_host_gets_direct_vault_variables() {
    let mut card = installed();
    let env = json!({"SHARED_DIR":"card", "CLAUSTRUM_SUBC_CONNECTION":"sentinel",
        "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE":"sentinel",
        "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE":"sentinel"});
    card["opencode2"]["hosts"] = json!({"env":env});
    card["pi"]["hosted_heads"] = json!({"node":crate::tests::absolute_path("/n"), "pi":crate::tests::absolute_path("/cli.js"), "env":env});
    let mut settings = Settings::default();
    settings.pi.env = [
        ("SHARED_DIR".into(), "loser".into()),
        ("USER_DIR".into(), "user".into()),
    ]
    .into();
    settings.opencode2.env = settings.pi.env.clone();
    let resolved = resolve(&card, settings);
    for env in [
        resolved.opencode2.unwrap().hosts.env,
        resolved.pi.unwrap().hosted_heads.unwrap().env,
    ] {
        assert_eq!(
            env,
            [
                ("SHARED_DIR".into(), "card".into()),
                ("USER_DIR".into(), "user".into())
            ]
            .into()
        );
    }
    assert_eq!(
        resolved
            .warnings
            .iter()
            .map(|p| p.pointer.as_str())
            .collect::<Vec<_>>(),
        ["/opencode2/env/SHARED_DIR", "/pi/env/SHARED_DIR"]
    );
    assert!(!format!("{:?}", resolved.warnings).contains("loser"));
}
