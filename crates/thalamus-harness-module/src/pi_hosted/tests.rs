use super::supervise::{
    anthropic_auth_package, commit_of, failures_after, launch_for, reconcile, restart_delay,
    start_with, Change, Settings, ATTACH_WITHIN, MAX_RESTART_DELAY, STABLE_RUN,
};
use super::*;
use crate::config::HostedHeadsConfig;
use serde_json::json;
use std::time::Duration;

const PLACEHOLDER: &str = "common-auth-placeholder-anthropic";

fn args(list: &[&str]) -> Vec<OsString> {
    list.iter().map(OsString::from).collect()
}

/// SIGKILL to `pid`, as an outside kill would end a head's Pi. The head's supervisor
/// keeps the process unreaped until it observes the exit, so the PID can't be reused.
#[cfg(target_os = "linux")]
fn kill_hard(pid: u32) {
    let status = std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "kill -KILL {pid}: {status}");
}

/// A module data folder with one head's agent folder as a head needs it, and a
/// session file whose header names `work` as its folder.
struct Layout {
    _dir: tempfile::TempDir,
    root: PathBuf,
    data: PathBuf,
    session_file: PathBuf,
}

impl Layout {
    fn new(name: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let data = root.join("thalamus-harness");
        let agent = agent_folder(&data, name);
        std::fs::create_dir_all(&agent).unwrap();
        std::fs::write(
            agent.join("settings.json"),
            json!({"compaction": {"enabled": false}, "cacheWarming": "off", "theme": "dark"})
                .to_string(),
        )
        .unwrap();
        std::fs::write(
            agent.join("auth.json"),
            json!({"anthropic": {"type": "api_key", "key": PLACEHOLDER}}).to_string(),
        )
        .unwrap();
        std::fs::create_dir_all(root.join("work")).unwrap();
        let session_file = root.join("sessions/2026-05-01T10-00-00-000Z_head.jsonl");
        Self::write_session(&session_file, &root.join("work"));
        Self {
            _dir: dir,
            root,
            data,
            session_file,
        }
    }

    fn write_session(path: &Path, cwd: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let header = json!({"type": "session", "version": 3,
            "id": "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b",
            "timestamp": "2026-05-01T10:00:00.000Z", "cwd": cwd});
        std::fs::write(path, format!("{header}\n")).unwrap();
    }

    fn agent(&self, name: &str) -> PathBuf {
        agent_folder(&self.data, name)
    }

    fn add(&self, name: &str, session_file: &Path) -> i32 {
        run(args(&[
            "add",
            "--data",
            self.data.to_str().unwrap(),
            "--name",
            name,
            "--session-file",
            session_file.to_str().unwrap(),
        ]))
    }

    fn remove(&self, name: &str) -> i32 {
        run(args(&[
            "remove",
            "--data",
            self.data.to_str().unwrap(),
            "--name",
            name,
        ]))
    }
}

/// A head name is also a folder and a file name: lowercase letters, digits, - and _.
#[test]
fn head_names_are_safe_folder_and_file_names() {
    for good in ["antauth", "a", "0x", "head_2-b", &"a".repeat(40)] {
        assert!(valid_name(good), "{good}");
    }
    for bad in [
        "",
        "-a",
        "_a",
        "Ant",
        "a.b",
        "a/b",
        "../a",
        "a b",
        &"a".repeat(41),
    ] {
        assert!(!valid_name(bad), "{bad}");
    }
}

/// `pi-head add` lists a head only after checking its session file and agent folder, and
/// refuses by name: the problem's own file and setting appear in the refusal.
#[test]
fn add_checks_the_session_file_and_agent_folder_by_name() {
    let layout = Layout::new("demo");
    let refused = |name: &str, file: &Path, named: &str| {
        let error = check(&layout.data, name, file).unwrap_err();
        assert!(
            error.contains(named),
            "refused as {error:?}, not naming {named:?}"
        );
    };
    refused("Demo", &layout.session_file, "isn't a head name");
    refused(
        "demo",
        &layout.root.join("missing.jsonl"),
        "no session file",
    );
    let notes = layout.root.join("notes.jsonl");
    std::fs::write(&notes, "{\"type\":\"message\",\"id\":\"m\"}\n").unwrap();
    refused("demo", &notes, "isn't a Pi session file");
    refused("other", &layout.session_file, "no agent folder");

    let settings = layout.agent("demo").join("settings.json");
    let auth = layout.agent("demo").join("auth.json");
    let checked = |settings_text: Value, auth_text: Value, named: &str| {
        std::fs::write(&settings, settings_text.to_string()).unwrap();
        std::fs::write(&auth, auth_text.to_string()).unwrap();
        refused("demo", &layout.session_file, named);
    };
    let placeholder = json!({"anthropic": {"type": "api_key", "key": PLACEHOLDER}});
    checked(
        json!({"cacheWarming": "off"}),
        placeholder.clone(),
        "must turn compaction off",
    );
    checked(
        json!({"compaction": {"enabled": true}, "cacheWarming": "off"}),
        placeholder.clone(),
        "must turn compaction off",
    );
    checked(
        json!({"compaction": {"enabled": false}}),
        placeholder.clone(),
        "must turn cache warming off",
    );
    let quiet = json!({"compaction": {"enabled": false}, "cacheWarming": "off"});
    checked(
        quiet.clone(),
        json!({"anthropic": {"type": "api_key", "key": PLACEHOLDER},
            "openai": {"type": "api_key", "key": "sk-person"}}),
        "it also holds openai",
    );
    checked(
        quiet.clone(),
        json!({"anthropic": {"type": "oauth", "access": "sk-ant-person"}}),
        "vault placeholder",
    );
    checked(quiet.clone(), json!({}), "vault placeholder");
    std::fs::remove_file(&auth).unwrap();
    refused("demo", &layout.session_file, "auth.json");

    std::fs::write(&auth, placeholder.to_string()).unwrap();
    let record = check(&layout.data, "demo", &layout.session_file).unwrap();
    assert_eq!(record.session_file, layout.session_file);
    assert_eq!(record.agent_dir, layout.agent("demo"));
}

/// Records are owner-only and written whole, a name or a session file is listed once,
/// and `remove` of a head not listed is refused. Nothing touches the session file.
#[test]
fn add_list_and_remove_manage_owner_only_records() {
    let layout = Layout::new("demo");
    std::fs::create_dir_all(layout.agent("twin")).unwrap();
    for file in ["settings.json", "auth.json"] {
        std::fs::copy(
            layout.agent("demo").join(file),
            layout.agent("twin").join(file),
        )
        .unwrap();
    }
    let session_bytes = std::fs::read(&layout.session_file).unwrap();
    assert_eq!(layout.add("demo", &layout.session_file), 0);
    let path = folder(&layout.data).join("demo.json");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(&folder(&layout.data)), 0o700);
    }
    let (listed, problems) = read_records(&folder(&layout.data));
    assert!(problems.is_empty(), "{problems:?}");
    assert_eq!(
        listed.values().cloned().collect::<Vec<_>>(),
        vec![HeadRecord {
            name: "demo".into(),
            session_file: layout.session_file.clone(),
            agent_dir: layout.agent("demo"),
        }]
    );
    // The same name again, or another head on the same session file, is refused.
    assert_eq!(layout.add("demo", &layout.session_file), 2);
    assert_eq!(layout.add("twin", &layout.session_file), 2);
    assert!(!folder(&layout.data).join("twin.json").exists());

    // A record that isn't one is reported and skipped; staged files are not records.
    std::fs::write(folder(&layout.data).join("broken.json"), "{").unwrap();
    std::fs::write(folder(&layout.data).join(".demo.json.1"), "{").unwrap();
    let (listed, problems) = read_records(&folder(&layout.data));
    assert_eq!(listed.len(), 1);
    assert_eq!(problems.len(), 1, "{problems:?}");
    std::fs::remove_file(folder(&layout.data).join("broken.json")).unwrap();

    assert_eq!(layout.remove("demo"), 0);
    assert!(!path.exists());
    assert_eq!(layout.remove("demo"), 2);
    assert_eq!(
        run(args(&["list", "--data", layout.data.to_str().unwrap()])),
        0
    );
    assert_eq!(std::fs::read(&layout.session_file).unwrap(), session_bytes);
}

#[test]
fn the_subcommand_parser_is_closed() {
    for bad in [
        vec![],
        vec!["start", "--data", "/d"],
        vec!["add", "--data", "/d", "--name", "a"],
        vec!["add", "--name", "a", "--session-file", "/f"],
        vec!["remove", "--data", "/d"],
        vec![
            "remove",
            "--data",
            "/d",
            "--name",
            "a",
            "--session-file",
            "/f",
        ],
        vec!["list", "--data", "/d", "--name", "a"],
        vec!["list", "--data", "/d", "--data", "/e"],
        vec!["list", "--data"],
        vec!["list", "--data", "/d", "--bad"],
    ] {
        assert!(parse(args(&bad)).is_err(), "{bad:?} was accepted");
    }
    assert_eq!(
        parse(args(&["list", "--data", "/d"])).unwrap(),
        Action::List { data: "/d".into() }
    );
    assert_eq!(
        parse(args(&[
            "add",
            "--session-file",
            "/f",
            "--name",
            "a",
            "--data",
            "/d"
        ]))
        .unwrap(),
        Action::Add {
            data: "/d".into(),
            name: "a".into(),
            session_file: "/f".into()
        }
    );
}

fn record(name: &str, file: &str) -> HeadRecord {
    HeadRecord {
        name: name.into(),
        session_file: file.into(),
        agent_dir: format!("/data/pi-heads/{name}/agent").into(),
    }
}

fn by_name(records: &[HeadRecord]) -> BTreeMap<String, HeadRecord> {
    records
        .iter()
        .map(|record| (record.name.clone(), record.clone()))
        .collect()
}

/// A head added starts, a head removed stops, a head changed stops before it starts
/// again, and a head listed as it runs is left alone.
#[test]
fn reconcile_starts_added_stops_removed_and_restarts_changed_heads() {
    let a = record("a", "/s/a.jsonl");
    let b = record("b", "/s/b.jsonl");
    let c = record("c", "/s/c.jsonl");
    let moved_b = record("b", "/s/b2.jsonl");
    assert_eq!(
        reconcile(
            &by_name(&[a.clone(), moved_b.clone(), c.clone()]),
            &by_name(&[a.clone(), b.clone()])
        ),
        vec![
            Change::Stop("b".into()),
            Change::Start(moved_b),
            Change::Start(c.clone())
        ]
    );
    assert_eq!(
        reconcile(
            &by_name(std::slice::from_ref(&a)),
            &by_name(&[a.clone(), c])
        ),
        vec![Change::Stop("c".into())]
    );
    let alone = by_name(std::slice::from_ref(&a));
    assert!(reconcile(&alone, &alone).is_empty());
}

/// Starts after failures or short runs wait one second, doubling, at most a minute; a
/// run that lasted starts the count over.
#[test]
fn restarts_back_off_in_seconds_up_to_a_minute() {
    let delays: Vec<u64> = (1..=9).map(|n| restart_delay(n).as_secs()).collect();
    assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
    assert_eq!(restart_delay(0), Duration::from_secs(1));
    assert_eq!(restart_delay(u32::MAX), MAX_RESTART_DELAY);
    assert_eq!(failures_after(5, Duration::from_secs(3)), 6);
    assert_eq!(failures_after(5, STABLE_RUN), 1);
    assert_eq!(failures_after(u32::MAX, Duration::ZERO), u32::MAX);
}

#[test]
fn the_extension_folder_is_named_by_a_clean_builds_commit() {
    let sha = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(commit_of(sha, "clean").as_deref(), Some("012345678"));
    for (revision, state) in [
        (sha, "dirty"),
        (sha, "unknown"),
        (sha, "no_git_dir"),
        ("0123456789", "clean"),
        ("0123456789ABCDEF0123456789ABCDEF01234567", "clean"),
    ] {
        assert_eq!(commit_of(revision, state), None, "{revision} {state}");
    }
}

/// A person's home whose shared Pi settings list `packages`, with each relative entry's
/// folder made.
fn home_with(packages: Value) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let home = std::fs::canonicalize(dir.path()).unwrap();
    let agent = home.join(".pi/agent");
    std::fs::create_dir_all(&agent).unwrap();
    for entry in packages
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|entry| Path::new(entry).is_relative() && !entry.contains(':'))
    {
        std::fs::create_dir_all(agent.join(entry)).unwrap();
    }
    std::fs::write(
        agent.join("settings.json"),
        json!({"packages": packages, "theme": "dark"}).to_string(),
    )
    .unwrap();
    (dir, home)
}

/// anthropic-auth is the one package entry ending in its name, resolved from the shared
/// settings folder; none, two, or a folder that isn't there is refused by name.
#[test]
fn anthropic_auth_is_the_single_package_the_shared_settings_name() {
    let (_dir, home) = home_with(json!([
        "../../packages/@cortexkit/pi-anthropic-auth/",
        "npm:@other/package",
        {"source": "npm:@cortexkit/pi-anthropic-auth"}
    ]));
    assert_eq!(
        anthropic_auth_package(&home).unwrap(),
        home.join(".pi/agent/../../packages/@cortexkit/pi-anthropic-auth/")
    );
    let (_dir, none) = home_with(json!(["npm:@other/package"]));
    assert!(anthropic_auth_package(&none)
        .unwrap_err()
        .contains("names 0 packages ending in @cortexkit/pi-anthropic-auth"));
    let (_dir, two) = home_with(json!([
        "/opt/a/@cortexkit/pi-anthropic-auth",
        "/opt/b/@cortexkit/pi-anthropic-auth"
    ]));
    assert!(anthropic_auth_package(&two)
        .unwrap_err()
        .contains("names 2 packages"));
    let (_dir, gone) = home_with(json!([]));
    std::fs::write(
        gone.join(".pi/agent/settings.json"),
        json!({"packages": ["../gone/@cortexkit/pi-anthropic-auth"]}).to_string(),
    )
    .unwrap();
    assert!(anthropic_auth_package(&gone)
        .unwrap_err()
        .contains("isn't a folder"));
    let empty = tempfile::tempdir().unwrap();
    assert!(anthropic_auth_package(empty.path())
        .unwrap_err()
        .contains("settings.json"));
}

fn settings(layout: &Layout, home: &Path, commit: Option<&str>) -> Settings {
    let store = layout
        .root
        .join(format!("store-{}.db", uuid::Uuid::new_v4()));
    let (_, ledger) = crate::tests::open(&store);
    Settings {
        data: layout.data.clone(),
        discovery: layout.root.join("run/pi-heads.json"),
        hosted: HostedHeadsConfig {
            pi: layout.root.join("bin/pi"),
            node: layout.root.join("node"),
            env: [(
                "CLAUSTRUM_SUBC_CONNECTION".to_owned(),
                "/vault/connection.json".to_owned(),
            )]
            .into(),
        },
        home: home.to_path_buf(),
        commit: commit.map(str::to_owned),
        poll: Duration::from_millis(100),
        host: std::sync::Arc::new(crate::pi_head::PiHeadHost::new(ledger).unwrap()),
        attach_within: Duration::from_secs(120),
        vault_relay: None,
        generation: 1,
        endpoint: None,
        health: None,
        hello_wait: Duration::from_secs(10),
        reask: Duration::from_secs(1),
    }
}

/// A start uses the extension placed for this build's commit and the anthropic-auth the
/// shared settings name, and refuses by name when either is missing.
#[test]
fn a_start_resolves_this_builds_extension_and_anthropic_auth() {
    let layout = Layout::new("demo");
    let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
    let head = check(&layout.data, "demo", &layout.session_file).unwrap();

    let error = launch_for(&head, &settings(&layout, &home, None), "token").unwrap_err();
    assert!(error.contains("names no commit"), "{error}");
    let error =
        launch_for(&head, &settings(&layout, &home, Some("012345678")), "token").unwrap_err();
    assert!(
        error.contains(
            &layout
                .data
                .join("pi-extension-012345678")
                .display()
                .to_string()
        ),
        "{error}"
    );

    let extension = layout.data.join("pi-extension-012345678");
    std::fs::create_dir_all(&extension).unwrap();
    std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
    let launch = launch_for(
        &head,
        &settings(&layout, &home, Some("012345678")),
        "the-launch-token",
    )
    .unwrap();
    assert_eq!(launch.executable, layout.root.join("bin/pi"));
    assert_eq!(launch.node_dir, layout.root.join("node"));
    assert_eq!(launch.home, home);
    assert_eq!(launch.head_dir, layout.data.join("pi-heads/demo"));
    assert_eq!(launch.session_file, layout.session_file);
    assert_eq!(launch.inventory_dir, inventory(&layout.data));
    assert_eq!(
        launch.extensions,
        vec![
            extension.join("index.ts"),
            home.join(".pi/agent/../../auth/@cortexkit/pi-anthropic-auth")
        ]
    );
    assert_eq!(
        launch.env,
        vec![
            (
                "THALAMUS_HEAD_DISCOVERY_FILE".to_owned(),
                OsString::from(layout.root.join("run/pi-heads.json"))
            ),
            (
                "THALAMUS_HEAD_LAUNCH".to_owned(),
                OsString::from("the-launch-token")
            ),
            (
                "PI_ANTHROPIC_AUTH_FILE".to_owned(),
                OsString::from(home.join(".pi/agent/anthropic-auth.json"))
            ),
            (
                "CLAUSTRUM_SUBC_CONNECTION".to_owned(),
                OsString::from("/vault/connection.json")
            ),
        ]
    );

    let (_dir, no_auth) = home_with(json!([]));
    let error = launch_for(
        &head,
        &settings(&layout, &no_auth, Some("012345678")),
        "token",
    )
    .unwrap_err();
    assert!(error.contains("@cortexkit/pi-anthropic-auth"), "{error}");
}

/// With the vault relay, a head's launch carries the relay's address, its token and the
/// hosted marker instead of any vault connection setting the configuration names; with
/// none (above) it carries the configured settings, unchanged.
#[test]
fn a_head_launch_carries_the_vault_relay_instead_of_vault_settings() {
    let layout = Layout::new("demo");
    let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
    let head = check(&layout.data, "demo", &layout.session_file).unwrap();
    let extension = layout.data.join("pi-extension-012345678");
    std::fs::create_dir_all(&extension).unwrap();
    std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
    let mut settings = settings(&layout, &home, Some("012345678"));
    settings.hosted.env.extend([
        (
            "PI_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE".to_owned(),
            "/vault/enrollment.json".to_owned(),
        ),
        ("PI_OFFLINE".to_owned(), "1".to_owned()),
    ]);
    settings.vault_relay = Some(crate::vault_relay::HostVault::Relay(
        crate::vault_relay::Launch {
            address: "/data/vault-relay/relay.sock".into(),
            token: "relay-token".into(),
        },
    ));
    let launch = launch_for(&head, &settings, "the-launch-token").unwrap();
    let env: std::collections::BTreeMap<String, OsString> = launch.env.into_iter().collect();
    let names: Vec<&str> = env.keys().map(String::as_str).collect();
    assert_eq!(
        names,
        [
            "CORTEXKIT_VAULT_HOST",
            "PI_ANTHROPIC_AUTH_FILE",
            "PI_OFFLINE",
            "THALAMUS_HEAD_DISCOVERY_FILE",
            "THALAMUS_HEAD_LAUNCH",
            "THALAMUS_VAULT_RELAY",
            "THALAMUS_VAULT_RELAY_TOKEN",
        ]
    );
    assert_eq!(env["CORTEXKIT_VAULT_HOST"], "thalamus");
    assert_eq!(env["THALAMUS_VAULT_RELAY"], "/data/vault-relay/relay.sock");
    assert_eq!(env["THALAMUS_VAULT_RELAY_TOKEN"], "relay-token");
}

/// The module process for `vault_relay::identity_tests::a_started_pi_head_holds_no_daemon_identity`:
/// it starts a hosted head's Pi (a stand-in that runs on until its stdin ends) as the
/// module does, with the vault relay, and reports what that Pi holds.
#[cfg(target_os = "linux")]
pub(crate) mod identity {
    use super::*;
    use crate::vault_relay::identity_tests as module;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "a module process that vault_relay's a_started_pi_head_holds_no_daemon_identity starts"]
    async fn pi_head_module() {
        use std::os::unix::fs::PermissionsExt;
        let Some(report) = module::report_path() else {
            return;
        };
        module::take_nonce();
        let layout = Layout::new("demo");
        let bin = layout.root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::write(bin.join("pi"), "#!/bin/sh\nexec /bin/cat > /dev/null\n").unwrap();
        std::fs::set_permissions(bin.join("pi"), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::create_dir_all(layout.root.join("node")).unwrap();
        let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let extension = layout.data.join("pi-extension-012345678");
        std::fs::create_dir_all(&extension).unwrap();
        std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
        let relay = module::relay(&layout.data);
        let mut settings = settings(&layout, &home, Some("012345678"));
        settings.hosted.env = module::configured_env();
        settings.vault_relay = Some(crate::vault_relay::HostVault::Relay(relay.launch()));
        let head = check(&layout.data, "demo", &layout.session_file).unwrap();
        let launch = launch_for(&head, &settings, "the-launch-token").unwrap();
        let (mut pi, stdio) = thalamus_harness_pi::host::start_head(launch).await.unwrap();
        let pid = pi.record().process.pid;
        module::settled(pid, "/bin/cat").await;
        module::write_report(&report, module::describe(pid));
        drop(stdio);
        let _ = pi.shutdown().await;
        drop(relay);
    }
}

#[cfg(target_os = "linux")]
mod supervised {
    use super::*;
    use thalamus_harness::process_identity::read_identity;

    /// A stand-in for Pi: notes its PID, asks the person a question the way an extension
    /// does in RPC mode, records the answer it gets on stdin, then runs until stdin ends.
    const FAKE_PI: &str = r#"#!/bin/sh
here=$(/usr/bin/dirname "$0")
echo $$ >> "$here/pids"
printf '%s\n' '{"type":"extension_ui_request","id":"q1","method":"confirm","title":"Proceed?"}'
IFS= read -r answer
printf '%s\n' "$answer" > "$here/answer-$$"
exec /bin/cat > /dev/null
"#;

    fn pids(bin: &Path) -> Vec<u32> {
        std::fs::read_to_string(bin.join("pids"))
            .unwrap_or_default()
            .lines()
            .map(|line| line.parse().unwrap())
            .collect()
    }

    async fn until(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn alive(pid: u32) -> bool {
        read_identity(pid).unwrap().is_some()
    }

    fn process_records(data: &Path) -> usize {
        std::fs::read_dir(inventory(data)).map_or(0, |entries| entries.count())
    }

    /// The supervisor starts a listed head under its holder, whose extension's question is
    /// answered cancelled, starts the head again after its Pi is killed, stops it once it
    /// is removed, and stops a running head when the supervisor shuts down. No Pi is left
    /// behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_listed_head_is_kept_running_and_a_removed_one_stopped() {
        use std::os::unix::fs::PermissionsExt;
        let layout = Layout::new("demo");
        let bin = layout.root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::write(bin.join("pi"), FAKE_PI).unwrap();
        std::fs::set_permissions(bin.join("pi"), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::create_dir_all(layout.root.join("node")).unwrap();
        let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let extension = layout.data.join("pi-extension-012345678");
        std::fs::create_dir_all(&extension).unwrap();
        std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
        assert_eq!(layout.add("demo", &layout.session_file), 0);

        let hosted = start_with(settings(&layout, &home, Some("012345678")));
        until("the head to start", || pids(&bin).len() == 1).await;
        let first = pids(&bin)[0];
        until("the question's answer", || {
            bin.join(format!("answer-{first}")).exists()
        })
        .await;
        let answer: Value = serde_json::from_str(
            &std::fs::read_to_string(bin.join(format!("answer-{first}"))).unwrap(),
        )
        .unwrap();
        assert_eq!(
            answer,
            json!({"type": "extension_ui_response", "id": "q1", "cancelled": true})
        );
        assert_eq!(process_records(&layout.data), 1);

        kill_hard(first);
        until("the head to start again", || pids(&bin).len() == 2).await;
        let second = pids(&bin)[1];
        assert_ne!(first, second);
        until("the killed Pi to be reaped", || !alive(first)).await;
        assert!(alive(second));

        assert_eq!(layout.remove("demo"), 0);
        until("the removed head to stop", || !alive(second)).await;
        until("its process record to go", || {
            process_records(&layout.data) == 0
        })
        .await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(pids(&bin).len(), 2, "a removed head started again");

        assert_eq!(layout.add("demo", &layout.session_file), 0);
        until("the head added again to start", || pids(&bin).len() == 3).await;
        let third = pids(&bin)[2];
        hosted.shutdown().await;
        assert!(!alive(third), "shutdown left the head running");
        assert_eq!(process_records(&layout.data), 0);
        assert_eq!(pids(&bin).len(), 3);
    }

    /// A stand-in for Pi whose extension never attaches: notes its PID and its launch
    /// token, then runs until its stdin ends.
    const SILENT_PI: &str = r#"#!/bin/sh
here=$(/usr/bin/dirname "$0")
echo $$ >> "$here/pids"
printf '%s\n' "$THALAMUS_HEAD_LAUNCH" > "$here/token-$$"
exec /bin/cat > /dev/null
"#;

    /// A Pi this instance launched whose attach hasn't come by the deadline is stopped
    /// through its holder, which closes its stdin first (Pi's orderly shutdown), and is
    /// started again with the backoff. A refused attach never stops a held Pi.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pi_that_doesnt_attach_or_is_refused_is_stopped_and_started_again() {
        use std::os::unix::fs::PermissionsExt;
        let layout = Layout::new("demo");
        let bin = layout.root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::write(bin.join("pi"), SILENT_PI).unwrap();
        std::fs::set_permissions(bin.join("pi"), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::create_dir_all(layout.root.join("node")).unwrap();
        let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let extension = layout.data.join("pi-extension-012345678");
        std::fs::create_dir_all(&extension).unwrap();
        std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
        assert_eq!(layout.add("demo", &layout.session_file), 0);

        let mut quick = settings(&layout, &home, Some("012345678"));
        quick.attach_within = Duration::from_secs(1);
        let hosted = start_with(quick);
        until("the head to start", || pids(&bin).len() == 1).await;
        let first = pids(&bin)[0];
        let started = std::time::Instant::now();
        until("the Pi that didn't attach to stop", || !alive(first)).await;
        let stopped_after = started.elapsed();
        assert!(
            stopped_after < Duration::from_secs(10),
            "stopped after {stopped_after:?}"
        );
        until("the head to start again", || pids(&bin).len() == 2).await;
        hosted.shutdown().await;

        // A refused attach never stops a held Pi: it runs on until its deadline.
        let patient = settings(&layout, &home, Some("012345678"));
        let host = patient.host.clone();
        let hosted = start_with(patient);
        until("the head to start", || pids(&bin).len() == 3).await;
        let third = pids(&bin)[2];
        let token_file = bin.join(format!("token-{third}"));
        until("the Pi's launch token", || token_file.exists()).await;
        let token = std::fs::read_to_string(&token_file).unwrap();
        let token = token.trim();
        assert_eq!(token.len(), 64);
        assert_ne!(
            token,
            std::fs::read_to_string(bin.join(format!("token-{first}")))
                .unwrap()
                .trim(),
            "each start has its own launch token"
        );
        // The stand-in writes its token while the supervisor is still starting it, before
        // the supervisor registers the token, and a refusal of a token it doesn't know yet
        // is ignored. A real Pi attaches only once its extension has loaded, long after.
        let session_file = layout.session_file.to_str().unwrap();
        until("the Pi's launch to be registered", || {
            host.check_launch(token, session_file).is_ok()
        })
        .await;
        host.refuse_launch(token, "fetch_unavailable");
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(alive(third), "a refused attach stopped the held Pi");
        assert_eq!(pids(&bin).len(), 3, "a refused attach started another Pi");
        hosted.shutdown().await;
        assert!(!alive(third), "shutdown left the head running");
        assert_eq!(process_records(&layout.data), 0);
    }
}

#[cfg(target_os = "linux")]
mod real;
mod reply_order;
