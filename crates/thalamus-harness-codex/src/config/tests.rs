use super::*;

fn fixture() -> (tempfile::TempDir, SealedConfig, Value, Value) {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let config =
        SealedConfig::create(&temp.path().join("sealed"), "http://127.0.0.1:41234/v1").unwrap();
    let mut audit: Value =
        serde_json::from_str(include_str!("../../fixtures/effective-clean.json")).unwrap();
    audit["layers"][0]["name"]["file"] = json!(config.home().join("config.toml"));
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
        "shell_tool = false",
    ] {
        assert!(config.text().contains(line), "missing {line}");
    }
    for forbidden in [
        "mcp_servers",
        "auth.json",
        "api_key",
        "profile =",
        "~/.codex",
    ] {
        assert!(!config.text().contains(forbidden));
    }
    assert!(!config.home().join("auth.json").exists());
    assert!(SealedConfig::create(config.root(), "http://127.0.0.1:41234/v1").is_err());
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
    assert_eq!(checked, 9);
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
    let (temp, config, audit, skills) = fixture();
    let reopened = SealedConfig::open_existing(config.root(), url).unwrap();
    assert_eq!(reopened.root(), config.root());
    assert_eq!(reopened.text(), config.text());
    assert_eq!(reopened.environment(), config.environment());
    reopened.audit_effective(&audit, &skills).unwrap();

    // A different provider means different config bytes than this root was created with.
    assert!(SealedConfig::open_existing(config.root(), "http://127.0.0.1:41235/v1").is_err());
    assert!(SealedConfig::open_existing(&temp.path().join("absent"), url).is_err());
    let link = temp.path().join("link");
    std::os::unix::fs::symlink(config.root(), &link).unwrap();
    assert!(SealedConfig::open_existing(&link, url).is_err());

    let file = config.home().join("config.toml");
    let mode = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    mode(&file, 0o644);
    assert!(SealedConfig::open_existing(config.root(), url).is_err());
    mode(&file, 0o600);
    mode(&config.root().join("tmp"), 0o750);
    assert!(SealedConfig::open_existing(config.root(), url).is_err());
    mode(&config.root().join("tmp"), 0o700);
    std::fs::write(&file, format!("{}\n# appended", config.text())).unwrap();
    assert!(SealedConfig::open_existing(config.root(), url).is_err());
    std::fs::write(&file, config.text()).unwrap();
    SealedConfig::open_existing(config.root(), url).unwrap();
    std::fs::write(config.home().join("AGENTS.md"), "ambient").unwrap();
    assert!(SealedConfig::open_existing(config.root(), url).is_err());
}
