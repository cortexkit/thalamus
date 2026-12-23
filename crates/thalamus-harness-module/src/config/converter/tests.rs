use super::*;

const FORMAT_TWO: &[u8] = br#"{"format":2,"claude_code":{"some_unknown_key":true}}"#;
const LIVE: &[u8] =
    include_bytes!("../../../tests/fixtures/managed-settings-live-config-redacted.json");
const DEPLOYMENT: &[u8] =
    include_bytes!("../../../tests/fixtures/managed-settings-live-deployment-expected.json");
const USER: &[u8] =
    include_bytes!("../../../tests/fixtures/managed-settings-live-user-expected.jsonc");

struct Rig {
    root: tempfile::TempDir,
    deployment: std::path::PathBuf,
    backup: std::path::PathBuf,
    user: std::path::PathBuf,
}

impl Rig {
    fn new(input: &[u8]) -> Self {
        let root = tempfile::tempdir().unwrap();
        let deployment = root.path().join("config.json");
        fs::write(&deployment, input).unwrap();
        let backup = root.path().join(BACKUP_NAME);
        let user = root.path().join("xdg/cortexkit/thalamus-harness.jsonc");
        Self {
            root,
            deployment,
            backup,
            user,
        }
    }

    fn run(&self) -> Result<(), FileProblem> {
        convert(self.root.path(), &self.deployment, &self.user)
    }

    fn run_with(
        &self,
        boundary: impl FnMut(WriteBoundary) -> Result<(), FileProblem>,
    ) -> Result<(), FileProblem> {
        convert_between_writes(&self.deployment, &self.backup, &self.user, boundary)
    }

    fn place_user(&self, bytes: &[u8]) {
        fs::create_dir_all(self.user.parent().unwrap()).unwrap();
        fs::write(&self.user, bytes).unwrap();
    }

    fn assert_converted_live(&self) {
        assert_eq!(fs::read(&self.deployment).unwrap(), DEPLOYMENT);
        assert_eq!(fs::read(&self.backup).unwrap(), LIVE);
        assert_eq!(fs::read(&self.user).unwrap(), USER);
    }
}

#[test]
fn converter_splits_the_owner_fixture_exactly_and_keeps_rollback_bytes_private() {
    let rig = Rig::new(LIVE);
    rig.run().unwrap();
    rig.assert_converted_live();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [&rig.backup, &rig.user, &rig.deployment] {
            assert_eq!(
                fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }
    fs::copy(&rig.backup, &rig.deployment).unwrap();
    assert_eq!(fs::read(&rig.deployment).unwrap(), LIVE);
    rig.run().unwrap();
    rig.assert_converted_live();
}

fn partial_config() -> Value {
    json!({
        "agent_streams": {"enabled": false},
        "payer": {"declare": ["pi", "claude-code", "pi", "claude_code", "opencode"]},
        "opencode2": {
            "executable": "/bin/opencode", "plugin": "/plugin",
            "providers": {"enabled_providers": [], "model": "fixture/example", "provider": {"fixture": {"option": 3}}},
            "hosts": {"env": {"OPENCODE_OPENAI_AUTH_FILE": "kept", "CUSTOM_OUTPUT_DIR": "/custom", "CLAUSTRUM_SUBC_CONNECTION": "removed"}}
        },
        "pi": {
            "fork_tools": true, "drain_max_minutes": null,
            "hosted_heads": {"pi": "/bin/pi", "node": "/bin", "env": {
                "STATE_DIR": "/state",
                "CLAUSTRUM_SUBC_CONNECTION": "remove 1",
                "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE": "remove 2",
                "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE": "remove 3"
            }}
        }
    })
}

#[test]
fn converter_of_partial_config_writes_old_effective_values_and_preserves_card_facts() {
    let rig = Rig::new(document(&partial_config()).as_bytes());
    rig.run().unwrap();
    let deployment: Value = serde_json::from_slice(&fs::read(&rig.deployment).unwrap()).unwrap();
    assert_eq!(
        deployment,
        json!({
            "format": 2,
            "opencode2": {
                "executable": "/bin/opencode", "plugin": "/plugin",
                "providers": {"model": "fixture/example", "provider": {"fixture": {"option": 3}}},
                "hosts": {"env": {"OPENCODE_OPENAI_AUTH_FILE": "kept"}}
            },
            "pi": {"hosted_heads": {"pi": "/bin/pi", "node": "/bin", "env": {}}}
        })
    );
    let user: Value = serde_json::from_slice(&fs::read(&rig.user).unwrap()).unwrap();
    assert_eq!(
        user,
        json!({
            "carry_containment": false,
            "payer": {"declare": ["pi", "claude_code", "opencode"]},
            "opencode2": {"enabled": true, "enabled_providers": [], "env": {"CUSTOM_OUTPUT_DIR": "/custom"}},
            "pi": {"enabled": true, "fork_tools": true, "drain_max_minutes": 10, "env": {"STATE_DIR": "/state"}},
            "claude_code": {"enabled": false}
        })
    );
}

#[test]
fn converter_uses_old_defaults_when_the_combined_file_was_empty_or_null() {
    for input in [
        b"{}".as_slice(),
        br#"{"carry_containment":null,"payer":{"declare":null},"pi":null}"#,
    ] {
        let rig = Rig::new(input);
        rig.run().unwrap();
        let user: Value = serde_json::from_slice(&fs::read(&rig.user).unwrap()).unwrap();
        assert_eq!(
            user,
            json!({
                "carry_containment": false, "payer": {"declare": ["claude_code"]},
                "opencode2": {"enabled": false},
                "pi": {"enabled": false},
                "claude_code": {"enabled": false}
            })
        );
        assert_eq!(
            fs::read_to_string(&rig.deployment).unwrap(),
            "{\n  \"format\": 2\n}\n"
        );
    }
}

#[test]
fn converter_leaves_omitted_fork_tools_to_the_settings_schema() {
    let rig = Rig::new(br#"{"opencode2":{},"pi":{},"claude_code":{"fork_tools":false}}"#);
    rig.run().unwrap();
    let user: Value = serde_json::from_slice(&fs::read(&rig.user).unwrap()).unwrap();
    assert_eq!(user["opencode2"], json!({"enabled":true}));
    assert_eq!(user["pi"], json!({"enabled":true}));
    assert_eq!(
        user["claude_code"],
        json!({"enabled":true,"fork_tools":false})
    );
    let loaded = settings::read(&rig.user).unwrap();
    let schema = settings::schema();
    for (host, actual) in [
        ("opencode2", loaded.opencode2.fork_tools),
        ("pi", loaded.pi.fork_tools),
    ] {
        assert!(actual);
        assert_eq!(
            schema["properties"][host]["properties"]["fork_tools"]["default"],
            actual
        );
    }
    assert!(!loaded.claude_code.fork_tools);
}

#[test]
fn converter_ignores_missing_and_format_two_config() {
    let rig = Rig::new(FORMAT_TWO);
    let format_two = fs::read(&rig.deployment).unwrap();
    rig.run().unwrap();
    assert_eq!(fs::read(&rig.deployment).unwrap(), format_two);
    fs::remove_file(&rig.deployment).unwrap();
    rig.run().unwrap();
    assert!(!rig.backup.exists());
    assert!(!rig.user.parent().unwrap().exists());
    assert_eq!(fs::read_dir(rig.root.path()).unwrap().count(), 0);
}

fn refusal_cases() -> Vec<(Value, &'static str)> {
    vec![
        (
            json!({"opencode2":{"worker_server":true}}),
            "/opencode2/worker_server",
        ),
        (
            json!({"opencode2":{"hosts":{"auth":{"name":"secret-value"}}}}),
            "/opencode2/hosts/auth",
        ),
        (
            json!({"opencode2":{"hosts":{"logins":[{"future/~":"secret-value"}]}}}),
            "/opencode2/hosts/logins/0/future~1~0",
        ),
        (
            json!({"pi":{"hosted_heads":{"future":"secret-value"}}}),
            "/pi/hosted_heads/future",
        ),
        (json!({"payer":{"future":"secret-value"}}), "/payer/future"),
        (
            json!({"agent_streams":{"future":"secret-value"}}),
            "/agent_streams/future",
        ),
        (json!({"future":"secret-value"}), "/future"),
        (
            json!({"pi":{"drain_max_minutes":61}}),
            "/pi/drain_max_minutes",
        ),
        (
            json!({"pi":{"hosted_heads":{"env":{"BASH_ENV":"secret-value"}}}}),
            "/pi/env/BASH_ENV",
        ),
        (
            json!({"opencode2":{"providers":{"enabled_providers":["UPPER"]}}}),
            "/opencode2/enabled_providers/0",
        ),
        (json!({"payer":{"declare":["future"]}}), "/payer/declare/0"),
    ]
}

#[test]
fn converter_refuses_unknown_auth_and_invalid_user_fields_before_any_write() {
    for (input, at) in refusal_cases() {
        let input = document(&input);
        let rig = Rig::new(input.as_bytes());
        let problem = rig.run().unwrap_err();
        assert_eq!(problem.problem.pointer, at);
        assert!(!problem.to_string().contains("secret-value"));
        assert_eq!(fs::read_to_string(&rig.deployment).unwrap(), input);
        assert!(!rig.backup.exists());
        assert!(!rig.user.parent().unwrap().exists());
    }
}

#[test]
fn converter_records_samples_when_requested() {
    let Some(output) = std::env::var_os("THALAMUS_RECORD_CONVERTER_SAMPLES") else {
        return;
    };
    let output = std::path::PathBuf::from(output);
    let mut cases = vec![
        ("live".to_owned(), LIVE.to_vec(), None, true),
        (
            "partial".to_owned(),
            document(&partial_config()).into_bytes(),
            None,
            true,
        ),
        ("empty".to_owned(), b"{}".to_vec(), None, true),
        ("format-2".to_owned(), FORMAT_TWO.to_vec(), None, false),
    ];
    for (index, (input, pointer)) in refusal_cases().into_iter().enumerate() {
        cases.push((
            format!("refusal-{:02}", index + 1),
            document(&input).into_bytes(),
            Some(pointer),
            false,
        ));
    }
    for (name, input, refusal, converted) in cases {
        let rig = Rig::new(&input);
        let result = rig.run();
        let dir = output.join(name);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("input.json"), &input).unwrap();
        if let Some(pointer) = refusal {
            let problem = result.unwrap_err();
            assert_eq!(problem.problem.pointer, pointer);
            assert_eq!(fs::read(&rig.deployment).unwrap(), input);
            assert!(!rig.backup.exists() && !rig.user.exists());
            fs::write(
                dir.join("refusal.json"),
                document(
                    &json!({"pointer": problem.problem.pointer, "message": problem.to_string()}),
                ),
            )
            .unwrap();
        } else if converted {
            result.unwrap();
            for (path, filename) in [
                (&rig.deployment, "deployment.json"),
                (&rig.user, "user.jsonc"),
                (&rig.backup, "backup.json"),
            ] {
                fs::copy(path, dir.join(filename)).unwrap();
            }
        } else {
            result.unwrap();
            assert_eq!(fs::read(&rig.deployment).unwrap(), input);
            assert!(!rig.backup.exists() && !rig.user.exists());
            fs::write(dir.join("untouched.json"), b"{\"nothing_written\":true}\n").unwrap();
        }
    }
}

#[test]
fn converter_resumes_before_and_after_each_atomic_write() {
    use WriteBoundary::*;
    for (stop, has_backup, has_user, changed_config) in [
        (BeforeBackup, false, false, false),
        (AfterBackup, true, false, false),
        (BeforeUser, true, false, false),
        (AfterUser, true, true, false),
        (BeforeDeployment, true, true, false),
        (AfterDeployment, true, true, true),
    ] {
        let rig = Rig::new(LIVE);
        assert_eq!(
            rig.run_with(|at| {
                if at == stop {
                    Err(failure(&rig.deployment, "simulated process exit"))
                } else {
                    Ok(())
                }
            })
            .unwrap_err()
            .problem
            .reason,
            "simulated process exit"
        );
        assert_eq!(rig.backup.exists(), has_backup, "{stop:?}");
        assert_eq!(rig.user.exists(), has_user, "{stop:?}");
        assert_eq!(
            fs::read(&rig.deployment).unwrap(),
            if changed_config { DEPLOYMENT } else { LIVE },
            "{stop:?}"
        );
        rig.run().unwrap();
        rig.assert_converted_live();
    }
}

#[test]
fn converter_keeps_person_created_user_settings_and_saves_a_missing_backup() {
    let rig = Rig::new(LIVE);
    let user = b"{\n  // My choice, not the legacy value.\n  \"carry_containment\": false\n}\n";
    rig.place_user(user);
    rig.run().expect("a valid user file wins without a backup");
    assert_eq!(fs::read(&rig.deployment).unwrap(), DEPLOYMENT);
    assert_eq!(fs::read(&rig.backup).unwrap(), LIVE);
    assert_eq!(fs::read(&rig.user).unwrap(), user);
}

#[test]
fn converter_refreshes_a_stale_backup_before_creating_user_settings() {
    let first = br#"{"carry_containment":false,"pi":{}}"#;
    let rig = Rig::new(first);
    let stopped = rig.run_with(|at| {
        if at == WriteBoundary::BeforeUser {
            Err(failure(&rig.user, "simulated process exit"))
        } else {
            Ok(())
        }
    });
    assert_eq!(
        stopped.unwrap_err().problem.reason,
        "simulated process exit"
    );
    assert_eq!(fs::read(&rig.backup).unwrap(), first);
    assert!(!rig.user.exists());

    fs::write(&rig.deployment, LIVE).unwrap();
    rig.run().expect("a stale backup cannot block conversion");
    rig.assert_converted_live();
}

#[test]
fn converter_preserves_invalid_existing_user_and_reports_its_check_pointer() {
    let rig = Rig::new(LIVE);
    let invalid = br#"{"pi":{"env":{"PATH":"hidden-value"}}}"#;
    let previous_backup = b"{}";
    fs::write(&rig.backup, previous_backup).unwrap();
    rig.place_user(invalid);
    let problem = rig.run().unwrap_err();
    assert_eq!(problem.path, rig.user);
    assert_eq!(problem.problem.pointer, "/pi/env/PATH");
    assert!(!problem.to_string().contains("hidden-value"));
    assert_eq!(fs::read(&rig.user).unwrap(), invalid);
    assert_eq!(fs::read(&rig.deployment).unwrap(), LIVE);
    assert_eq!(fs::read(&rig.backup).unwrap(), previous_backup);
}

#[test]
fn converter_catches_user_creation_and_deployment_edits_racing_the_writes() {
    let rig = Rig::new(LIVE);
    let other_user = b"{}";
    let problem = rig
        .run_with(|at| {
            if at == WriteBoundary::BeforeUser {
                rig.place_user(other_user);
            }
            Ok(())
        })
        .unwrap_err();
    assert_eq!(problem.path, rig.user);
    assert_eq!(fs::read(&rig.user).unwrap(), other_user);
    assert_eq!(fs::read(&rig.deployment).unwrap(), LIVE);
    assert_eq!(fs::read(&rig.backup).unwrap(), LIVE);
    let other_config = b"{\"pi\":{}}";
    let problem = rig
        .run_with(|at| {
            if at == WriteBoundary::BeforeDeployment {
                fs::write(&rig.deployment, other_config).unwrap();
            }
            Ok(())
        })
        .unwrap_err();
    assert_eq!(problem.path, rig.deployment);
    assert_eq!(fs::read(&rig.user).unwrap(), other_user);
    assert_eq!(fs::read(&rig.deployment).unwrap(), other_config);
    assert_eq!(fs::read(&rig.backup).unwrap(), LIVE);
}

#[test]
fn converter_logs_only_pointers_and_preserves_user_edits_after_rollback() {
    use std::sync::{Arc, Mutex};

    struct Logs(Arc<Mutex<Vec<u8>>>);
    impl Write for Logs {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let capture = Arc::new(Mutex::new(Vec::new()));
    let output = capture.clone();
    thalamus_harness_runner::tests::no_log_line_is_lost();
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(move || Logs(output.clone()))
            .with_ansi(false)
            .finish(),
    );
    let old = br#"{"carry_containment":true,"opencode2":{"hosts":{"env":{"CUSTOM_DIR":"legacy-value-sentinel","OPENCODE_OPENAI_AUTH_FILE":"card-value-sentinel"}},"providers":{"enabled_providers":["probe"]}}}"#;
    let rig = Rig::new(old);
    fs::write(&rig.backup, old).unwrap();
    let edited = br#"// keep the user's comment
{"carry_containment":false,"pi":{"env":{"MY_DIR":"user-value-sentinel"}}}"#;
    rig.place_user(edited);
    rig.run().unwrap();
    assert_eq!(fs::read(&rig.user).unwrap(), edited);
    assert_eq!(fs::read(&rig.backup).unwrap(), old);
    let deployment: Value = serde_json::from_slice(&fs::read(&rig.deployment).unwrap()).unwrap();
    assert_eq!(
        deployment,
        json!({"format": 2, "opencode2": {"hosts": {"env": {"OPENCODE_OPENAI_AUTH_FILE": "card-value-sentinel"}}}})
    );

    let refused = Rig::new(br#"{"opencode2":{"hosts":{"auth":{"name":"auth-value-sentinel"}}}}"#);
    assert_eq!(
        refused.run().unwrap_err().problem.pointer,
        "/opencode2/hosts/auth"
    );
    let log = String::from_utf8(capture.lock().unwrap().clone()).unwrap();
    for at in [
        "/carry_containment",
        "/opencode2/providers/enabled_providers",
        "/opencode2/hosts/env/CUSTOM_DIR",
    ] {
        assert!(
            log.lines()
                .any(|line| line.contains("superseded") && line.contains(at)),
            "{log}"
        );
    }
    assert!(
        log.lines()
            .any(|line| line.contains("stopped") && line.contains("/opencode2/hosts/auth")),
        "{log}"
    );
    assert!(!log.contains("value-sentinel"), "{log}");
}
