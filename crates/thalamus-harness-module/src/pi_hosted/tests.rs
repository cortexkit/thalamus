use super::held_rpc::{fits_holder_line, line_mutation};
#[cfg(unix)]
use super::supervise::{
    anthropic_auth_package, failures_after, launch_for, reconcile, restart_delay, start_with,
    Change, Settings, ATTACH_WITHIN, MAX_RESTART_DELAY, STABLE_RUN,
};
#[cfg(windows)]
use super::supervise::{start_with, Settings, ATTACH_WITHIN};
use super::*;
#[cfg(any(unix, windows))]
use crate::config::HostedHeadsConfig;
use serde_json::json;
#[cfg(any(unix, windows))]
use std::time::Duration;

const PLACEHOLDER: &str = "common-auth-placeholder.anthropic";

fn args(list: &[&str]) -> Vec<OsString> {
    list.iter().map(OsString::from).collect()
}

/// SIGKILL to `pid`, as an outside kill would end a head's Pi. The head's supervisor
/// keeps the process unreaped until it observes the exit, so the PID can't be reused.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn kill_hard(pid: u32) {
    let status = std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "kill -KILL {pid}: {status}");
}

/// A module data folder with one head's agent folder as a head needs it, and a
/// session file whose header names `work` as its folder.
pub(super) struct Layout {
    _dir: tempfile::TempDir,
    pub(super) root: PathBuf,
    pub(super) data: PathBuf,
    session_file: PathBuf,
    #[cfg(unix)]
    secrets: crate::module_secrets::Secrets,
}

impl Layout {
    pub(super) fn new(name: &str) -> Self {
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
            #[cfg(unix)]
            secrets: crate::module_secrets::Secrets::stand_in(),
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

#[cfg(unix)]
#[test]
fn pi_on_demand_cli_refuses_a_reserved_journal_even_through_a_symlink() {
    let layout = Layout::new("session-x");
    let reserved = layout.data.join("pi-sessions/old/session.jsonl");
    Layout::write_session(&reserved, &layout.root.join("work"));
    let alias = layout.root.join("linked.jsonl");
    std::os::unix::fs::symlink(&reserved, &alias).unwrap();
    for path in [&reserved, &alias] {
        assert!(check(&layout.data, "session-x", path)
            .unwrap_err()
            .contains("reserved for on-demand Pi sessions"));
        assert_eq!(layout.add("session-x", path), 2);
    }
    assert!(read_records(&folder(&layout.data)).0.is_empty());
    assert_eq!(layout.add("session-x", &layout.session_file), 0);
}

/// A head name is also a folder and a file name: lowercase letters, digits, - and _.
#[test]
fn head_names_are_safe_folder_and_file_names() {
    for good in ["example-head", "a", "0x", "head_2-b", &"a".repeat(40)] {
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

#[test]
fn agent_accepts_exact_claustrum_auth_placeholders() {
    let layout = Layout::new("demo");
    let agent = layout.agent("demo");
    let auth = json!({
        "anthropic": {"type": "api_key", "key": PLACEHOLDER},
        "google": {"type": "api_key", "key": "antigravity-vault-custody"},
        "cerebras": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-cerebras"},
        "cline-pass": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-cline-pass"},
        "deepseek": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-deepseek"},
        "fireworks-ai": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-fireworks-ai"},
        "inception": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-inception"},
        "kimi-coding": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-kimi-coding"},
        "opencode": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-opencode"},
        "opencode-go": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-opencode-go"},
        "openrouter": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-openrouter"},
        "xai": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-xai"},
        "a-later-provider": {"type": "api_key", "key": "cortexkit-claustrum-auth-v1-a-later-provider"},
    });
    std::fs::write(agent.join("auth.json"), auth.to_string()).unwrap();
    check_agent(&agent).unwrap();
}

#[test]
fn agent_rejects_claustrum_auth_lookalikes_and_local_credentials() {
    let layout = Layout::new("demo");
    let agent = layout.agent("demo");
    let placeholder = "cortexkit-claustrum-auth-v1-deepseek";
    for (provider, entry) in [
        ("deepseek", json!({"type": "api_key", "key": "local-key"})),
        ("deepseek", json!({"type": "oauth", "key": placeholder})),
        (
            "deepseek",
            json!({"type": "api_key", "key": placeholder, "extra": true}),
        ),
        (
            "deepseek",
            json!({"type": "api_key", "key": format!("{placeholder}-suffix")}),
        ),
        ("openrouter", json!({"type": "api_key", "key": placeholder})),
    ] {
        let mut auth = json!({"anthropic": {"type": "api_key", "key": PLACEHOLDER}});
        auth[provider] = entry;
        std::fs::write(agent.join("auth.json"), auth.to_string()).unwrap();
        let error = check_agent(&agent).unwrap_err();
        assert!(
            error.ends_with(&format!("it also holds {provider}")),
            "{error}"
        );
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
    // anthropic-auth matches its placeholder exactly and refuses every prompt on a
    // near miss, so a hyphenated key or an extra field must be refused here too.
    checked(
        quiet.clone(),
        json!({"anthropic": {"type": "api_key", "key": "common-auth-placeholder-anthropic"}}),
        "vault placeholder",
    );
    checked(
        quiet.clone(),
        json!({"anthropic": {"type": "api_key", "key": PLACEHOLDER, "expires": 1}}),
        "vault placeholder",
    );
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

/// Two additions at once, with different names and one session file, never both list a
/// head: each reads, checks and writes the listing under the listing's lock.
#[test]
fn concurrent_adds_on_one_session_file_list_one_head() {
    let layout = Layout::new("demo");
    let listing = folder(&layout.data);
    for round in 0..200 {
        let names = [format!("a{round}"), format!("b{round}")];
        let start = std::sync::Barrier::new(names.len());
        let listed: Vec<bool> = std::thread::scope(|scope| {
            let adds: Vec<_> = names
                .iter()
                .map(|name| {
                    let record = HeadRecord {
                        name: name.clone(),
                        session_file: layout.session_file.clone(),
                        agent_dir: layout.agent(name),
                    };
                    let (start, listing) = (&start, &listing);
                    scope.spawn(move || {
                        start.wait();
                        put(listing, &record).is_ok()
                    })
                })
                .collect();
            adds.into_iter().map(|add| add.join().unwrap()).collect()
        });
        assert_eq!(
            listed.iter().filter(|listed| **listed).count(),
            1,
            "round {round}: two heads were listed on one session file, or none: {listed:?}"
        );
        let (records, _) = read_records(&listing);
        assert_eq!(records.len(), 1, "round {round}: {records:?}");
        for name in &names {
            let _ = remove(&listing, name);
        }
    }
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

#[cfg(unix)]
fn record(name: &str, file: &str) -> HeadRecord {
    HeadRecord {
        name: name.into(),
        session_file: file.into(),
        agent_dir: format!("/data/pi-heads/{name}/agent").into(),
    }
}

#[cfg(unix)]
fn by_name(records: &[HeadRecord]) -> BTreeMap<String, HeadRecord> {
    records
        .iter()
        .map(|record| (record.name.clone(), record.clone()))
        .collect()
}

/// A head added starts, a head removed stops, a head changed stops before it starts
/// again, and a head listed as it runs is left alone.
#[test]
#[cfg(unix)]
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
#[cfg(unix)]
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
#[cfg(unix)]
pub(super) fn home_with(packages: Value) -> (tempfile::TempDir, PathBuf) {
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
#[cfg(unix)]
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

#[cfg(unix)]
pub(super) fn settings(layout: &Layout, home: &Path, commit: Option<&str>) -> Settings {
    let store = layout
        .root
        .join(format!("store-{}.db", uuid::Uuid::new_v4()));
    let (_, ledger) = crate::tests::open(&store);
    Settings {
        data: layout.data.clone(),
        secrets: layout.secrets.clone(),
        hosted: HostedHeadsConfig {
            found: None,
            extension_choice: Default::default(),
            loader: None,
            pi: layout.root.join("bin/pi"),
            node: layout.root.join("node"),
            env: [(
                "CLAUSTRUM_SUBC_CONNECTION".to_owned(),
                "/vault/connection.json".to_owned(),
            )]
            .into(),
            cache_policy: Vec::new(),
            plugins: None,
        },
        persons: None,
        home: home.to_path_buf(),
        commit: commit.map(str::to_owned),
        poll: Duration::from_millis(100),
        sessions_max: crate::config::PiConfig::default().sessions_max,
        idle_stop_minutes: crate::config::PiConfig::default().idle_stop_minutes,
        host: std::sync::Arc::new(crate::pi_head::PiHeadHost::new(ledger).unwrap()),
        attach_within: Duration::from_secs(120),
        vault_relay: None,
        generation: 1,
        endpoint: None,
        health: None,
        hello_wait: Duration::from_secs(10),
        serve_wait: Duration::from_secs(10),
        reask: Duration::from_secs(1),
        compat: Default::default(),
        catalog_every: super::supervise::catalog::READ_AGAIN,
        end_runs: None,
        update: Default::default(),
        session_files: Default::default(),
        test_hook: None,
        stdin_unknown: None,
    }
}

/// A start prefers the placed extension when it can serve both sessions and the catalog.
#[test]
#[cfg(unix)]
fn a_start_resolves_this_builds_extension_and_anthropic_auth() {
    let layout = Layout::new("demo");
    let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
    let head = check(&layout.data, "demo", &layout.session_file).unwrap();

    let bundled = crate::runtime_trees::RuntimeTree::Pi
        .folder(&layout.data)
        .join("index.ts");
    for commit in [None, Some("012345678")] {
        let launch = launch_for(&head, &settings(&layout, &home, commit), "token").unwrap();
        assert_eq!(launch.extensions[0], bundled);
    }

    let extension = layout.data.join("pi-extension-012345678");
    std::fs::create_dir_all(&extension).unwrap();
    std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
    let incomplete =
        launch_for(&head, &settings(&layout, &home, Some("012345678")), "token").unwrap();
    assert_eq!(incomplete.extensions[0], bundled);
    std::fs::write(extension.join("catalog.ts"), "export default () => {};\n").unwrap();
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
        // No discovery file: a held head reaches the module only through its holder.
        vec![
            (
                "THALAMUS_HEAD_LAUNCH".to_owned(),
                OsString::from("the-launch-token")
            ),
            (
                "PI_ANTHROPIC_AUTH_FILE".to_owned(),
                OsString::from(home.join(".pi/agent/anthropic-auth.json"))
            ),
            (MODEL_LISTS_ENV.to_owned(), OsString::from("online")),
            (
                compiled::TEMP_ENV.to_owned(),
                OsString::from(layout.data.join("pi-temp"))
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

#[test]
#[cfg(unix)]
fn pi_sign_in_plugins_set_launch_order_and_identity_without_user_settings() {
    let layout = Layout::new("demo");
    let head = check(&layout.data, "demo", &layout.session_file).unwrap();
    let home = tempfile::tempdir().unwrap();
    let mut settings = settings(&layout, home.path(), Some("012345678"));
    let extension = layout.data.join("pi-extension-012345678/index.ts");
    for path in [&extension, &settings.hosted.pi] {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "stand-in").unwrap();
    }
    std::fs::write(extension.with_file_name("catalog.ts"), "stand-in").unwrap();
    let plugins = ["pi-openai-auth", "pi-anthropic-auth", "pi-antigravity-auth"]
        .map(|name| layout.root.join("@cortexkit").join(name));
    for package in &plugins {
        std::fs::create_dir_all(package).unwrap();
        std::fs::write(package.join("index.js"), "stand-in").unwrap();
    }
    settings.hosted.plugins = Some(plugins.to_vec());
    assert_eq!(
        launch_for(&head, &settings, "token").unwrap().extensions,
        [
            extension.clone(),
            plugins[0].clone(),
            plugins[1].clone(),
            plugins[2].clone()
        ]
    );
    let revision = |settings: &Settings| {
        supervise::program_revision(&settings.hosted, &settings.home).unwrap()
    };
    let original = revision(&settings);
    settings.hosted.plugins.as_mut().unwrap().swap(0, 1);
    assert_ne!(original, revision(&settings));
    settings.hosted.plugins.as_mut().unwrap().swap(0, 1);
    std::fs::write(plugins[2].join("index.js"), "new plugin content").unwrap();
    assert_ne!(original, revision(&settings));

    settings.hosted.plugins = Some(vec![]);
    assert_eq!(
        launch_for(&head, &settings, "token").unwrap().extensions,
        [extension]
    );
    settings.hosted.plugins = None;
    let error = launch_for(&head, &settings, "token").unwrap_err();
    assert!(error.contains("settings.json"), "{error}");
}

#[test]
#[cfg(unix)]
fn pi_sign_in_plugins_grant_only_configured_families() {
    use crate::vault_relay::share::Plugin;
    let layout = Layout::new("demo");
    let mut hosted = settings(&layout, &layout.root, None).hosted;
    assert_eq!(supervise::relay_plugins(&hosted), [Plugin::Anthropic]);
    hosted.plugins = Some(vec![]);
    assert!(supervise::relay_plugins(&hosted).is_empty());
    hosted.plugins = Some(
        [
            "@cortexkit/pi-antigravity-auth",
            "openai-auth-npm-1.28.2/node_modules/@cortexkit/pi-openai-auth",
            "@cortexkit/pi-claustrum-auth",
            "openai-auth-npm-1.28.2/node_modules/@cortexkit/pi-anthropic-auth",
            "third-party",
        ]
        .map(|path| layout.root.join(path))
        .into(),
    );
    assert_eq!(
        supervise::relay_plugins(&hosted),
        [Plugin::OpenAi, Plugin::Antigravity, Plugin::Claustrum]
    );
}

#[test]
#[cfg(unix)]
fn plugin_loader_pi_launch_and_digests_use_the_fixed_folder_not_the_version() {
    let layout = Layout::new("demo");
    let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
    let head = check(&layout.data, "demo", &layout.session_file).unwrap();
    let mut settings = settings(&layout, &home, Some("aaaaaaaaa"));
    for (relative, content) in [
        ("bin/pi", "pi"),
        ("node/node", "node"),
        ("thalamus-harness/pi-extension-aaaaaaaaa/index.ts", "old"),
        ("thalamus-harness/pi-extension-bbbbbbbbb/index.ts", "new"),
        ("loader/index.ts", "fixed"),
    ] {
        let path = layout.root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    let loader = layout.root.join("loader");
    settings.hosted.loader = Some(loader.clone());
    assert_eq!(
        launch_for(&head, &settings, "token").unwrap().extensions[0],
        loader.join("index.ts")
    );
    let before = head_digests(
        &head,
        &settings.hosted,
        &home,
        false,
        &layout.data,
        Some("aaaaaaaaa"),
    )
    .unwrap();
    let after = head_digests(
        &head,
        &settings.hosted,
        &home,
        false,
        &layout.data,
        Some("bbbbbbbbb"),
    )
    .unwrap();
    assert_eq!(before, after);
    std::fs::write(loader.join("index.ts"), "changed loader").unwrap();
    assert_ne!(
        before.plugin,
        head_digests(
            &head,
            &settings.hosted,
            &home,
            false,
            &layout.data,
            Some("bbbbbbbbb")
        )
        .unwrap()
        .plugin
    );
}

#[test]
#[cfg(unix)]
fn hosted_pi_model_facts_paths_change_the_launch_and_idle_parking_revision() {
    let layout = Layout::new("demo");
    let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
    let head = check(&layout.data, "demo", &layout.session_file).unwrap();
    let extension = layout.data.join("pi-extension-012345678");
    std::fs::create_dir_all(&extension).unwrap();
    std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
    std::fs::create_dir_all(layout.root.join("bin")).unwrap();
    std::fs::write(layout.root.join("bin/pi"), "pi").unwrap();
    let settings = settings(&layout, &home, Some("012345678"));
    let before = supervise::hosted_for(&settings);
    let before_revision = supervise::program_revision(&before, &home).unwrap();
    let config = std::sync::Arc::new(crate::config::LaunchConfig::default());
    let paths = crate::model_facts::Paths {
        facts: layout.data.join("model-facts-42-sample.json"),
        models: Some(layout.data.join("models-dev-42-sample.json")),
        trust_id: None,
    };
    settings
        .compat
        .update_model_paths(&layout.data, config, paths.clone());
    let after = supervise::hosted_for(&settings);
    assert_ne!(
        before_revision,
        supervise::program_revision(&after, &home).unwrap()
    );
    let env: std::collections::BTreeMap<_, _> = launch_for(&head, &settings, "token")
        .unwrap()
        .env
        .into_iter()
        .collect();
    assert_eq!(env[crate::model_facts::MARKER], paths.facts.as_os_str());
    assert_eq!(
        env[crate::model_facts::MODELS_PATH],
        paths.models.unwrap().as_os_str()
    );
}

/// A hosted head drops vault connection settings before preparation. Its holder launch
/// installs the relay address and a freshly minted capability later.
#[test]
#[cfg(unix)]
fn a_head_preparation_drops_vault_settings_and_does_not_yet_carry_a_bearer() {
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
    settings.vault_relay = Some(crate::vault_relay::HostVault::Unavailable);
    let launch = launch_for(&head, &settings, "the-launch-token").unwrap();
    let env: std::collections::BTreeMap<String, OsString> = launch.env.into_iter().collect();
    let names: Vec<&str> = env.keys().map(String::as_str).collect();
    assert_eq!(
        names,
        [
            "CORTEXKIT_VAULT_HOST",
            "PI_ANTHROPIC_AUTH_FILE",
            "PI_OFFLINE",
            "THALAMUS_HEAD_LAUNCH",
            "TMPDIR",
        ]
    );
    assert_eq!(env["CORTEXKIT_VAULT_HOST"], "thalamus");
    assert_eq!(env["TMPDIR"], layout.data.join("pi-temp"));

    // Pi is started with `--offline` either way, so only this lets its extension look for models.
    settings.hosted.env.remove("PI_OFFLINE");
    let launch = launch_for(&head, &settings, "the-launch-token").unwrap();
    let online = (MODEL_LISTS_ENV.to_owned(), OsString::from("online"));
    assert!(launch.env.contains(&online), "{:?}", launch.env);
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
        let Some(report) = module::report_path() else {
            return;
        };
        let _registration = module::take_nonce();
        let layout = Layout::new("demo");
        let bin = layout.root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        thalamus_harness::test_support::write_executable(
            &bin.join("pi"),
            b"#!/bin/sh\necho $$ > \"$(dirname \"$0\")/identity-pid\"\nexec /bin/cat > /dev/null\n"
                .as_slice(),
        )
        .unwrap();
        std::fs::create_dir_all(layout.root.join("node")).unwrap();
        let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let extension = layout.data.join("pi-extension-012345678");
        std::fs::create_dir_all(&extension).unwrap();
        std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
        let relay = module::relay(&layout.data);
        let mut settings = settings(&layout, &home, Some("012345678"));
        settings.hosted.env = module::configured_env();
        settings.vault_relay = Some(crate::vault_relay::HostVault::Relay(relay.hosted()));
        assert_eq!(layout.add("demo", &layout.session_file), 0);
        crate::holder_launch::image().unwrap();
        let hosted = start_with(settings);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let pid = loop {
            if let Ok(pid) = std::fs::read_to_string(bin.join("identity-pid")) {
                if let Ok(pid) = pid.trim().parse() {
                    break pid;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "hosted Pi never started"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        module::settled(pid, "/bin/cat").await;
        module::write_report(&report, module::describe_launch(pid));
        hosted.shutdown().await;
        drop(relay);
    }
}

#[cfg(target_os = "linux")]
/// A catch-up loses Pi's records since the last one taken, among them perhaps the one that
/// said its turn ended: Pi's state is read again, so a busy flag that went stale with them
/// doesn't stick.
#[tokio::test]
async fn a_catch_up_reads_pis_state_again() {
    let pi = crate::pi_hosted::rpc::tests::FakePi::start();
    pi.state.lock().unwrap().streaming = true;
    pi.emit(json!({"type": "agent_start"}));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while pi.rpc.busy() != Some(true) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "Pi never started its turn"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Pi's turn ends, and the record saying so is lost in the catch-up.
    pi.state.lock().unwrap().streaming = false;
    super::held_rpc::read_state_again(&std::sync::Arc::downgrade(&pi.rpc));
    while pi.rpc.busy() != Some(false) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the stale busy flag stuck: {:?}",
            pi.kinds()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(pi
        .commands
        .lock()
        .unwrap()
        .iter()
        .any(|command| command["type"] == "get_state"));
}

#[cfg(unix)]
mod supervised {
    use super::*;
    use std::sync::Arc;
    use thalamus_harness::process_identity::read_identity;

    /// A stand-in for Pi: notes its PID, asks the person a question the way an extension
    /// does in RPC mode, records the answer it gets on stdin, then runs until stdin ends.
    /// The answer is the first line that is an `extension_ui_response`, not the first
    /// line: the supervisor also asks a Pi for its state from time to time, and that
    /// question can reach stdin before the answer does.
    const FAKE_PI: &str = r#"#!/bin/sh
here=$(/usr/bin/dirname "$0")
echo $$ >> "$here/pids"
printf '%s\n' '{"type":"extension_ui_request","id":"q1","method":"confirm","title":"Proceed?"}'
while IFS= read -r line; do
  case "$line" in
    *'"extension_ui_response"'*)
      printf '%s\n' "$line" > "$here/answer-$$"
      break
      ;;
  esac
done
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

    /// Start a supervisor once the holder image exists. In a unit test that image is a
    /// cargo build of the module binary, run the first time any test asks for it
    /// ([`crate::holder_launch::image`]), and it can take more than a minute. Left to the
    /// supervisor's first launch, that build would run inside the deadlines these tests
    /// wait on and fail them for a reason they don't check.
    fn start_held(settings: Settings) -> Hosted {
        crate::holder_launch::image().expect("the holder image");
        start_with(settings)
    }

    /// The supervisor starts a listed head under its holder, whose extension's question is
    /// answered cancelled, starts the head again after its Pi is killed, stops it once it
    /// is removed, and stops a running head when the supervisor shuts down. No Pi is left
    /// behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_listed_head_is_kept_running_and_a_removed_one_stopped() {
        let layout = Layout::new("demo");
        let bin = layout.root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        thalamus_harness::test_support::write_executable(&bin.join("pi"), FAKE_PI.as_bytes())
            .unwrap();
        std::fs::create_dir_all(layout.root.join("node")).unwrap();
        let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let extension = layout.data.join("pi-extension-012345678");
        std::fs::create_dir_all(&extension).unwrap();
        std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
        assert_eq!(layout.add("demo", &layout.session_file), 0);

        let hosted = start_held(settings(&layout, &home, Some("012345678")));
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

    /// A Pi knows nothing of this computer's variables but what it is given: here the proxy,
    /// and the server on this network that the person's models name. The proxy's password
    /// stands in no file of the module's, the holder's record among them.
    #[test]
    fn a_pi_is_started_with_the_computers_proxy() {
        const NOTING_PI: &str = r#"#!/bin/sh
here=$(/usr/bin/dirname "$0")
/usr/bin/env > "$here/env"
echo $$ >> "$here/pids"
exec /bin/cat > /dev/null
"#;
        let name = "pi_hosted::tests::supervised::a_pi_is_started_with_the_computers_proxy";
        let proxy = [("all_proxy", "socks5h://name:pass-word@proxy.example:1080")];
        if crate::upstream_tls::proxy_tests::in_a_process_of_its_own(name, &proxy) {
            return;
        }
        let mut runtime = tokio::runtime::Builder::new_multi_thread();
        let runtime = runtime.worker_threads(2).enable_all().build().unwrap();
        runtime.block_on(async {
            let (layout, bin, _home_dir, home) = head_with(NOTING_PI);
            let head = check(&layout.data, "demo", &layout.session_file).unwrap();
            std::fs::write(
                head.agent_dir.join("models.json"),
                json!({"providers": {"near": {"baseUrl": "http://192.168.1.5:11434/v1"}}})
                    .to_string(),
            )
            .unwrap();
            let hosted = start_held(settings(&layout, &home, Some("012345678")));
            until("the head to start", || pids(&bin).len() == 1).await;
            let env = std::fs::read_to_string(bin.join("env")).unwrap();
            let mut proxies: Vec<_> = env
                .lines()
                .filter(|line| line.to_lowercase().contains("_proxy="))
                .collect();
            proxies.sort();
            assert_eq!(
                proxies,
                [
                    "HTTPS_PROXY=socks5://name:pass-word@proxy.example:1080",
                    "HTTP_PROXY=socks5://name:pass-word@proxy.example:1080",
                    "NO_PROXY=localhost,127.0.0.1,::1,192.168.1.5",
                ]
            );
            holder_of_pi(&layout.data, "demo", pids(&bin)[0]).await;
            let found = crate::upstream_tls::proxy_tests::files_naming(&layout.data, "pass-word");
            assert_eq!(found, Vec::<PathBuf>::new());
            hosted.shutdown().await;
        });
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
        let layout = Layout::new("demo");
        let bin = layout.root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        thalamus_harness::test_support::write_executable(&bin.join("pi"), SILENT_PI.as_bytes())
            .unwrap();
        std::fs::create_dir_all(layout.root.join("node")).unwrap();
        let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let extension = layout.data.join("pi-extension-012345678");
        std::fs::create_dir_all(&extension).unwrap();
        std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
        assert_eq!(layout.add("demo", &layout.session_file), 0);

        let mut quick = settings(&layout, &home, Some("012345678"));
        quick.attach_within = Duration::from_secs(1);
        let hosted = start_held(quick);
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

        // A refused attach never has the module stop a held Pi: one that doesn't leave by
        // itself (a real Pi's extension asks it to shut down) runs on until its deadline.
        let patient = settings(&layout, &home, Some("012345678"));
        let host = patient.host.clone();
        let hosted = start_held(patient);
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

    /// A stand-in for Pi whose extension never attaches, and which answers `get_state` on
    /// its RPC pipe only while a file named `serve` sits beside it: notes its PID and its
    /// launch token, then reads its stdin until it ends.
    const SERVING_PI: &str = r#"#!/bin/sh
here=$(/usr/bin/dirname "$0")
echo $$ >> "$here/pids"
printf '%s\n' "$THALAMUS_HEAD_LAUNCH" > "$here/token-$$"
while IFS= read -r line; do
  case "$line" in
    *'"get_state"'*)
      if [ -e "$here/serve" ]; then
        id=${line#*\"id\":\"}
        id=${id%%\"*}
        printf '{"type":"response","id":"%s","command":"get_state","success":true,"data":{"isStreaming":false}}\n' "$id"
      fi ;;
  esac
done
"#;

    /// Lay out a head whose Pi is `script`, listed on the layout's session file.
    fn head_with(script: &str) -> (Layout, PathBuf, tempfile::TempDir, PathBuf) {
        head_named("demo", script)
    }

    fn head_named(name: &str, script: &str) -> (Layout, PathBuf, tempfile::TempDir, PathBuf) {
        let layout = Layout::new(name);
        let bin = layout.root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        thalamus_harness::test_support::write_executable(&bin.join("pi"), script.as_bytes())
            .unwrap();
        std::fs::create_dir_all(layout.root.join("node")).unwrap();
        let (home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let extension = layout.data.join("pi-extension-012345678");
        std::fs::create_dir_all(&extension).unwrap();
        std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
        assert_eq!(layout.add(name, &layout.session_file), 0);
        (layout, bin, home_dir, home)
    }

    /// The holder record of head `name`.
    fn holder_of(data: &Path, name: &str) -> thalamus_holder::record::HolderRecord {
        thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
            &thalamus_holder::holders_dir(data),
            &super::super::supervise::host_id(name),
        ))
        .unwrap()
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pi_on_demand_holder_namespace_does_not_claim_a_listed_session_x() {
        let (layout, bin, _home_dir, home) = head_named("session-x", SERVING_PI);
        fs::write(bin.join("serve"), "").unwrap();
        let health = crate::health::Health::default();
        let bad_agent = layout.data.join("pi-sessions-agent");
        fs::create_dir(&bad_agent).unwrap();
        crate::pi_hosted::sessions::check_at_start(&layout.data, &health);
        assert!(crate::pi_hosted::sessions::prepare_agent(&layout.data, Some(&health)).is_err());
        let first = start_held(settings(&layout, &home, Some("012345678")));
        until("the listed session-x Pi", || pids(&bin).len() == 1).await;
        let pid = pids(&bin)[0];
        let held = holder_of_pi(&layout.data, "session-x", pid).await;
        first.release().await;

        let paths = crate::pi_hosted::sessions::choose_paths(&layout.data, "runner:worker:lineage")
            .unwrap();
        let dir = thalamus_holder::holders_dir(&layout.data);
        let worker_path = thalamus_holder::record::record_path(&dir, &paths.host_id);
        // Stand in for an on-demand record in the same inventory: a listed-head scan
        // must not even read it, whether it is complete or corrupt.
        fs::write(&worker_path, "unreadable on-demand record").unwrap();
        let (heads, unreadable) = super::super::supervise::held_pi_records(&dir);
        assert!(unreadable.is_empty(), "{unreadable:?}");
        assert_eq!(
            heads
                .into_iter()
                .map(|found| found.host_id)
                .collect::<Vec<_>>(),
            ["pi-session-x"]
        );

        let mut second = settings(&layout, &home, Some("012345678"));
        second.generation = 2;
        recovering(&layout.data, &second.host);
        let adopted = start_held(second);
        until("the listed holder's adoption", || {
            holder_of(&layout.data, "session-x").highest_generation == 2
        })
        .await;
        assert_eq!(
            holder_of(&layout.data, "session-x").holder.identity,
            held.holder.identity
        );
        assert_eq!(pids(&bin), [pid]);
        assert!(alive(pid));
        adopted.shutdown().await;
        assert!(!alive(pid));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pi_on_demand_supervisor_skips_a_reserved_record_without_blocking_other_heads() {
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        let journal = layout.data.join("pi-sessions/old/session.jsonl");
        Layout::write_session(&journal, &layout.root.join("work"));
        let forbidden = HeadRecord {
            name: "older".into(),
            session_file: journal,
            agent_dir: layout.agent("demo"),
        };
        put(&folder(&layout.data), &forbidden).unwrap();
        let mut second = settings(&layout, &home, Some("012345678"));
        let health = Arc::new(crate::health::Health::default());
        second.health = Some(health.clone());
        let (attempted, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        second.test_hook = Some(Arc::new(move |point| {
            if point == super::super::supervise::HookPoint::Launch("older".into()) {
                let _ = attempted.send(());
                return Err("the forbidden record was considered for launch".into());
            }
            Ok(())
        }));
        let hosted = start_held(second);
        until("the unrelated listed head to start", || {
            pids(&bin).len() == 1
        })
        .await;
        assert!(health.report().2["host_errors"]["pi-head-listing"]
            .as_str()
            .unwrap()
            .contains("listed Pi head older"));
        hosted.shutdown().await;
        assert!(
            attempts.try_recv().is_err(),
            "the reserved record reached launch"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pi_on_demand_reserved_listed_holder_stops_and_its_runs_are_ended() {
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        fs::write(bin.join("serve"), "").unwrap();
        let first = start_held(settings(&layout, &home, Some("012345678")));
        until("the listed Pi", || pids(&bin).len() == 1).await;
        let pid = pids(&bin)[0];
        let held = holder_of_pi(&layout.data, "demo", pid).await;
        first.release().await;
        assert!(alive(pid));
        // The older module listed and launched from this alias; now it resolves to the
        // reserved tree. The existing record must not be adopted or rewritten.
        let reserved = layout.data.join("pi-sessions/old/session.jsonl");
        fs::create_dir_all(reserved.parent().unwrap()).unwrap();
        fs::rename(&layout.session_file, &reserved).unwrap();
        std::os::unix::fs::symlink(&reserved, &layout.session_file).unwrap();
        let record_path = folder(&layout.data).join("demo.json");
        let saved = fs::read(&record_path).unwrap();

        let mut second = settings(&layout, &home, Some("012345678"));
        second.generation = 2;
        let health = Arc::new(crate::health::Health::default());
        second.health = Some(health.clone());
        let (ended, mut runs) = tokio::sync::mpsc::unbounded_channel();
        second.end_runs = Some(Arc::new(move |file, reason| {
            let ended = ended.clone();
            Box::pin(async move {
                ended.send((file, reason)).unwrap();
                true
            })
        }));
        recovering(&layout.data, &second.host);
        let restarted = start_held(second);
        let (file, reason) = tokio::time::timeout(Duration::from_secs(15), runs.recv())
            .await
            .expect("the supervisor must settle the stopped holder's runs")
            .unwrap();
        assert_eq!(file, layout.session_file);
        assert_eq!(
            reason,
            crate::held_exit::reason_of(Some(thalamus_holder::record::ExitReason::Stopped))
        );
        assert_eq!(
            thalamus_holder::record::absence(&held),
            thalamus_holder::record::Absence::Gone
        );
        assert_eq!(pids(&bin), [pid], "a reserved head must not restart");
        let metrics = health.report().2;
        let problem = metrics["host_errors"]["pi-head-listing"].as_str().unwrap();
        assert!(
            problem.contains("listed Pi head demo") && problem.contains("pi-sessions"),
            "{problem}"
        );
        assert_eq!(fs::read(record_path).unwrap(), saved);
        restarted.shutdown().await;
    }

    /// What `launch-digests` prints for a module data folder equals what a launch of its
    /// head records: computed from the configuration alone, with no launch token.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_digest_report_equals_what_a_heads_launch_records() {
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        let mut settings = settings(&layout, &home, Some("012345678"));
        settings.vault_relay = Some(crate::vault_relay::HostVault::Unavailable);
        std::fs::write(
            layout.data.join("config.json"),
            json!({"format":2,"pi": {"hosted_heads": {
                "pi": settings.hosted.pi,
                "node": settings.hosted.node,
                "env": settings.hosted.env,
            }}})
            .to_string(),
        )
        .unwrap();
        let hosted = start_held(settings);
        until("the head to start", || pids(&bin).len() == 1).await;
        let record = holder_of_pi(&layout.data, "demo", pids(&bin)[0]).await;
        let report =
            crate::holder_launch::digest::report_of(crate::holder_launch::digest::expected_with(
                &layout.data,
                &crate::config::tests::at(&layout.data),
                Some(&home),
                Some("012345678"),
            ));
        let host = &report["hosts"][super::super::supervise::host_id("demo")];
        assert_eq!(
            Some(report["algorithm"].as_str().unwrap()),
            record.digest_algorithm.as_deref()
        );
        assert_eq!(host["launch"], record.launch_digest.as_str(), "{report}");
        assert_eq!(host["plugin"], record.plugin.digest.as_str(), "{report}");
        hosted.shutdown().await;
    }

    /// A module start that finds a head's Pi running under its holder adopts it: no second
    /// Pi starts, the Pi keeps running as the same process, and its attach is taken by its
    /// launch token's hash once adopted; before that it is answered `recovering`. A holder
    /// that doesn't answer leaves the head unknown: no second Pi starts and nothing is
    /// signalled, and once the holder answers again a later pass adopts it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_new_supervisor_adopts_the_held_head_and_starts_no_second_pi() {
        use thalamus_harness::process_identity::signal_process;
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        std::fs::write(bin.join("serve"), "").unwrap();
        let session_file = layout.session_file.to_str().unwrap().to_owned();
        let first = settings(&layout, &home, Some("012345678"));
        let host = first.host.clone();
        let hosted = start_held(first);
        until("the head to start", || pids(&bin).len() == 1).await;
        let pi = pids(&bin)[0];
        let token_file = bin.join(format!("token-{pi}"));
        until("the Pi's launch token", || token_file.exists()).await;
        let token = std::fs::read_to_string(&token_file)
            .unwrap()
            .trim()
            .to_owned();
        until("the Pi's launch to be registered", || {
            host.check_launch(&token, &session_file).is_ok()
        })
        .await;
        // The module goes, leaving its heads to their holders.
        hosted.release().await;
        assert!(alive(pi), "letting the holder go stopped the Pi");
        // The next start opens the store again once this one has let it go.
        drop(host);

        let mut second = settings(&layout, &home, Some("012345678"));
        second.generation = 2;
        // The attach deadline is for a Pi this instance launched: this one, adopted and
        // never attaching, outlives it.
        second.attach_within = Duration::from_secs(1);
        let host = second.host.clone();
        crate::pi_hosted::recovering(&layout.data, &host);
        assert_eq!(
            host.check_launch(&token, &session_file),
            Err(crate::pi_head::RECOVERING)
        );
        let hosted = start_held(second);
        until("the held head's adoption", || {
            host.check_launch(&token, &session_file).is_ok()
        })
        .await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(pids(&bin), [pi], "a second Pi started");
        assert!(alive(pi));
        let adopted = holder_of(&layout.data, "demo");
        assert_eq!(adopted.highest_generation, 2);
        hosted.release().await;
        drop(host);

        // A holder that doesn't answer.
        let holder = adopted.holder.identity.clone();
        assert!(matches!(signal_process(&holder, libc::SIGSTOP), Ok(true)));
        let mut third = settings(&layout, &home, Some("012345678"));
        third.generation = 3;
        third.hello_wait = Duration::from_secs(1);
        third.reask = Duration::from_secs(1);
        let host = third.host.clone();
        crate::pi_hosted::recovering(&layout.data, &host);
        let hosted = start_held(third);
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert_eq!(
            pids(&bin),
            [pi],
            "a second Pi started beside an unknown one"
        );
        assert!(alive(pi));
        assert_eq!(
            host.check_launch(&token, &session_file),
            Err(crate::pi_head::RECOVERING)
        );
        assert!(matches!(signal_process(&holder, libc::SIGCONT), Ok(true)));
        until("the head's adoption once its holder answers", || {
            host.check_launch(&token, &session_file).is_ok()
        })
        .await;
        assert_eq!(pids(&bin), [pi]);
        hosted.shutdown().await;
        assert!(!alive(pi), "shutdown left the head running");
        assert_eq!(process_records(&layout.data), 0);
    }

    /// An adopted Pi counts only once it serves: a held Pi that doesn't answer `get_state`
    /// through its holder is Unknown, named on health, its attach answered `recovering`,
    /// and it is never stopped, however long it stays so (an adopted head has no attach
    /// deadline). Once it answers, a later pass adopts it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_adopted_pi_that_doesnt_serve_stays_unknown_and_running() {
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        let session_file = layout.session_file.to_str().unwrap().to_owned();
        let hosted = start_held(settings(&layout, &home, Some("012345678")));
        until("the head to start", || pids(&bin).len() == 1).await;
        let pi = pids(&bin)[0];
        let token_file = bin.join(format!("token-{pi}"));
        until("the Pi's launch token", || token_file.exists()).await;
        let token = std::fs::read_to_string(&token_file)
            .unwrap()
            .trim()
            .to_owned();
        hosted.release().await;
        assert!(alive(pi), "letting the holder go stopped the Pi");

        let health = std::sync::Arc::new(crate::health::Health::default());
        let mut second = settings(&layout, &home, Some("012345678"));
        second.generation = 2;
        // The Pi's get_state is given 1 s; its holder's hello keeps the full wait, so a
        // slow hello on a loaded machine doesn't name the head for the wrong reason.
        second.serve_wait = Duration::from_secs(1);
        second.reask = Duration::from_secs(1);
        second.attach_within = Duration::from_secs(1);
        second.health = Some(health.clone());
        let host = second.host.clone();
        crate::pi_hosted::recovering(&layout.data, &host);
        let hosted = start_held(second);
        let named = || {
            health
                .host_error("pi-head:demo")
                .is_some_and(|why| why.contains("doesn't answer through its holder"))
        };
        until("the unserving head to be named unknown", named).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(alive(pi), "the unserving held Pi was stopped");
        assert_eq!(pids(&bin), [pi], "a second Pi started");
        assert!(named(), "{:?}", health.host_error("pi-head:demo"));
        assert_eq!(
            host.check_launch(&token, &session_file),
            Err(crate::pi_head::RECOVERING),
            "an unserving Pi was adopted"
        );
        std::fs::write(bin.join("serve"), "").unwrap();
        until("the head's adoption once its Pi serves", || {
            host.check_launch(&token, &session_file).is_ok()
        })
        .await;
        until("health to clear", || {
            health.host_error("pi-head:demo").is_none()
        })
        .await;
        assert_eq!(pids(&bin), [pi]);
        hosted.shutdown().await;
        assert!(!alive(pi), "shutdown left the head running");
    }

    /// A start waits for every held head's holder at once: with two holders paused, both
    /// heads are named unknown within one hello wait, not one wait per holder.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_start_waits_for_every_paused_holder_at_once() {
        use thalamus_harness::process_identity::signal_process;
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        std::fs::write(bin.join("serve"), "").unwrap();
        let other = layout
            .root
            .join("sessions/2026-05-02T10-00-00-000Z_other.jsonl");
        std::fs::write(
            &other,
            format!(
                "{}\n",
                json!({"type": "session", "version": 3,
                    "id": "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a6c",
                    "timestamp": "2026-05-02T10:00:00.000Z", "cwd": layout.root.join("work")})
            ),
        )
        .unwrap();
        std::fs::create_dir_all(layout.agent("other")).unwrap();
        for file in ["settings.json", "auth.json"] {
            std::fs::copy(
                layout.agent("demo").join(file),
                layout.agent("other").join(file),
            )
            .unwrap();
        }
        assert_eq!(layout.add("other", &other), 0);
        let hosted = start_held(settings(&layout, &home, Some("012345678")));
        until("both heads to start", || pids(&bin).len() == 2).await;
        until("both holders to record their Pi", || {
            ["demo", "other"].iter().all(|name| {
                thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
                    &thalamus_holder::holders_dir(&layout.data),
                    &super::super::supervise::host_id(name),
                ))
                .ok()
                .flatten()
                .is_some_and(|record| record.host.is_some())
            })
        })
        .await;
        hosted.release().await;
        let holders = ["demo", "other"].map(|name| holder_of(&layout.data, name).holder.identity);
        for holder in &holders {
            assert!(matches!(signal_process(holder, libc::SIGSTOP), Ok(true)));
        }
        let health = std::sync::Arc::new(crate::health::Health::default());
        let mut second = settings(&layout, &home, Some("012345678"));
        second.generation = 2;
        second.hello_wait = Duration::from_secs(3);
        second.reask = Duration::from_secs(30);
        second.health = Some(health.clone());
        crate::pi_hosted::recovering(&layout.data, &second.host);
        let started = std::time::Instant::now();
        let hosted = start_held(second);
        until("both heads to be named unknown", || {
            ["pi-head:demo", "pi-head:other"]
                .iter()
                .all(|head| health.host_error(head).is_some())
        })
        .await;
        let took = started.elapsed();
        assert!(
            took < Duration::from_secs(5),
            "the start waited for the paused holders one after the other: {took:?}"
        );
        assert_eq!(
            pids(&bin).len(),
            2,
            "a second Pi started beside a paused holder"
        );
        for holder in &holders {
            assert!(matches!(signal_process(holder, libc::SIGCONT), Ok(true)));
        }
        hosted.shutdown().await;
    }

    /// Each head ending an `end_runs` was asked for, as (session file, reason).
    type Ended = std::sync::Arc<std::sync::Mutex<Vec<(PathBuf, &'static str)>>>;

    /// An `end_runs` that records each head ending it is asked for.
    fn recording() -> (super::super::supervise::EndRuns, Ended) {
        let ended = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = ended.clone();
        let end_runs: super::super::supervise::EndRuns =
            std::sync::Arc::new(move |file: PathBuf, reason: &'static str| {
                seen.lock().unwrap().push((file, reason));
                Box::pin(async { true })
            });
        (end_runs, ended)
    }

    /// The holder record of head `name` once it records Pi `pid`.
    async fn holder_of_pi(
        data: &Path,
        name: &str,
        pid: u32,
    ) -> thalamus_holder::record::HolderRecord {
        let path = thalamus_holder::record::record_path(
            &thalamus_holder::holders_dir(data),
            &super::super::supervise::host_id(name),
        );
        let mut found = None;
        until("the holder to record the Pi", || {
            found = thalamus_holder::record::read_record(&path)
                .ok()
                .flatten()
                .filter(|record| {
                    record
                        .host
                        .as_ref()
                        .is_some_and(|host| host.identity.pid == pid)
                });
            found.is_some()
        })
        .await;
        found.unwrap()
    }

    /// A held Pi that was started at the office goes on after a module start at home: while a
    /// turn runs on it, nothing is held back, and once none does it is stopped and a fresh one
    /// starts with the settings of now.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_carried_over_head_with_an_old_proxy_is_replaced_once_no_turn_runs_on_it() {
        use crate::pi_head::open::tests as open_tests;
        use crate::proxy_change::tests::{was_started_with, Computer};
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        std::fs::write(bin.join("serve"), "").unwrap();
        let computer = Computer::at_the_office();
        let first = settings(&layout, &home, Some("012345678"));
        computer.install_impatient(&first.host.proxy);
        let hosted = start_held(first);
        until("the head to start", || pids(&bin).len() == 1).await;
        let pi = pids(&bin)[0];
        let office = holder_of_pi(&layout.data, "demo", pi).await;
        hosted.release().await;
        assert!(was_started_with(&layout.secrets, &office, &computer.variables()).await);

        let fixture = open_tests::fixture();
        let runner = open_tests::runner(&fixture);
        let run_is = |state: &str| {
            let session = json!({"harness": "pi", "lineage": "l1", "host": {"id": "native"},
                "content": {"harness": "pi", "file": layout.session_file, "session": "native"}});
            let run = json!({"run_id": "run", "lineage": "l1", "send_id": "send", "state": state});
            runner
                .store_for_test()
                .write("chat", |tx| {
                    tx.put_session(&session, 10)?;
                    tx.put_run("run", &run)
                })
                .unwrap();
        };
        run_is("active");
        let mut second = settings(&layout, &home, Some("012345678"));
        second.generation = 2;
        second.host = open_tests::host(&fixture);
        second.update = crate::pi_hosted::supervise::drain::Settings::new(
            Arc::downgrade(&runner),
            Duration::from_secs(600),
        );
        let (end_runs, ended) = recording();
        second.end_runs = Some(end_runs);
        let changes = second.host.proxy.clone();
        computer.install_impatient(&changes);
        crate::pi_hosted::recovering(&layout.data, &second.host);
        let hosted = start_held(second);
        let host = super::super::supervise::host_id("demo");
        let mut enough = computer.readings() + 5;
        until("the settings to be read", || computer.readings() >= enough).await;
        assert_eq!(changes.counted(&host), None);

        computer.set(None);
        until("the change to count", || changes.counted(&host).is_some()).await;
        enough = computer.readings() + 5;
        until("the settings to be read", || computer.readings() >= enough).await;
        assert!(runner.host_drain_deadline(&host).is_none());
        assert_eq!(pids(&bin), [pi]);
        assert!(alive(pi));

        run_is("cancelled");
        until("a fresh Pi to start", || pids(&bin).len() == 2).await;
        assert!(!alive(pi));
        let fresh = holder_of_pi(&layout.data, "demo", pids(&bin)[1]).await;
        assert!(was_started_with(&layout.secrets, &fresh, &computer.variables()).await);
        let reasons: Vec<_> = ended.lock().unwrap().iter().map(|(_, why)| *why).collect();
        assert_eq!(reasons, ["plugin_replaced"]);
        hosted.shutdown().await;
    }

    /// A held head's runs end only from its holder's evidence, each with the reason that
    /// evidence names: Pi's own exit, which its holder reports (`host_exited`); the
    /// keeper's death, after which the holder stops Pi (`keeper_lost`); the holder's death
    /// with Pi proven gone (`holder_lost`); Pi's exit while no module instance was
    /// attached, which its holder reports at the next `hello` (`host_exited`); and a start
    /// finding every process the record names gone with no reason recorded, as the
    /// daemon's containment kill leaves it (`host_gone_at_start`). Each names the session
    /// file Pi ran on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_held_heads_runs_end_by_its_holders_evidence() {
        use thalamus_harness::process_identity::{proven_gone, signal_process};
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        std::fs::write(bin.join("serve"), "").unwrap();
        let (end_runs, ended) = recording();
        let reasons = || -> Vec<&'static str> {
            ended
                .lock()
                .unwrap()
                .iter()
                .map(|(_, reason)| *reason)
                .collect()
        };
        let with_ends = |generation: u64| {
            let mut settings = settings(&layout, &home, Some("012345678"));
            settings.generation = generation;
            settings.end_runs = Some(end_runs.clone());
            settings
        };
        let first_settings = with_ends(1);
        let host = first_settings.host.clone();
        let hosted = start_held(first_settings);
        until("the head to start", || pids(&bin).len() == 1).await;
        assert!(reasons().is_empty(), "{:?}", reasons());

        // Pi exits on its own.
        let first = holder_of_pi(&layout.data, "demo", pids(&bin)[0]).await;
        kill_hard(pids(&bin)[0]);
        until("host_exited", || reasons().contains(&"host_exited")).await;
        assert!(
            !reasons().iter().any(|reason| *reason != "host_exited"),
            "{:?}",
            reasons()
        );
        until("the head to start again", || pids(&bin).len() == 2).await;
        assert!(proven_gone(&first.holder.identity));

        // Its keeper dies on its own: the holder stops Pi.
        let second = holder_of_pi(&layout.data, "demo", pids(&bin)[1]).await;
        let keeper = second.keeper.clone().unwrap().identity;
        assert!(matches!(signal_process(&keeper, libc::SIGKILL), Ok(true)));
        until("keeper_lost", || reasons().contains(&"keeper_lost")).await;
        assert!(proven_gone(&second.host.clone().unwrap().identity));
        until("the head to start again", || pids(&bin).len() == 3).await;

        // Its holder dies while the module lives: the keeper stops Pi. The holder records
        // Pi before the module has attached to it; only a holder lost from an attachment
        // is `holder_lost`, so the module must hold the Pi's pipe first.
        let third = holder_of_pi(&layout.data, "demo", pids(&bin)[2]).await;
        let token_file = bin.join(format!("token-{}", pids(&bin)[2]));
        until("the third Pi's launch token", || token_file.exists()).await;
        let token = std::fs::read_to_string(&token_file)
            .unwrap()
            .trim()
            .to_owned();
        let session_file = layout.session_file.to_str().unwrap().to_owned();
        until("the module to attach to the third Pi's holder", || {
            host.check_launch(&token, &session_file).is_ok()
        })
        .await;
        assert!(!reasons().contains(&"holder_lost"));
        assert!(matches!(
            signal_process(&third.holder.identity, libc::SIGKILL),
            Ok(true)
        ));
        until("holder_lost", || reasons().contains(&"holder_lost")).await;
        assert!(proven_gone(&third.host.clone().unwrap().identity));
        // The host holds the module's storage, which the next start below opens again.
        drop(host);
        until("the head to start again", || pids(&bin).len() == 4).await;
        hosted.release().await;

        // Pi exits while no instance is attached: its holder reports it at the next hello.
        let fourth = holder_of_pi(&layout.data, "demo", pids(&bin)[3]).await;
        let before = reasons().len();
        kill_hard(pids(&bin)[3]);
        until("the detached Pi to be gone", || {
            proven_gone(&fourth.host.clone().unwrap().identity)
        })
        .await;
        assert_eq!(
            reasons().len(),
            before,
            "a run ended with no instance attached"
        );
        let hosted = start_held(with_ends(2));
        until("the detached exit's host_exited", || {
            reasons()[before..].contains(&"host_exited")
        })
        .await;
        until("the head to start again", || pids(&bin).len() == 5).await;
        hosted.release().await;

        // The daemon's containment kill: every process gone, no reason recorded.
        let fifth = holder_of_pi(&layout.data, "demo", pids(&bin)[4]).await;
        let before = reasons().len();
        for identity in [
            &fifth.holder.identity,
            &fifth.keeper.clone().unwrap().identity,
            &fifth.host.clone().unwrap().identity,
        ] {
            let _ = signal_process(identity, libc::SIGKILL);
        }
        until("the killed holder's record to be Gone", || {
            thalamus_holder::record::absence(&fifth) == thalamus_holder::record::Absence::Gone
        })
        .await;
        let hosted = start_held(with_ends(3));
        until("host_gone_at_start", || {
            reasons()[before..].contains(&"host_gone_at_start")
        })
        .await;
        until("the head to start again", || pids(&bin).len() == 6).await;
        hosted.shutdown().await;
        let file = std::fs::canonicalize(&layout.session_file).unwrap();
        for (ran_on, reason) in ended.lock().unwrap().iter() {
            assert_eq!(
                std::fs::canonicalize(ran_on).unwrap(),
                file,
                "{reason} named another session file"
            );
        }
    }

    /// A start that is to replace one held head (its Pi runs an extension other than this
    /// build's) stops that head's Pi alone through its holder, ends its runs
    /// `plugin_replaced`, naming the session file it ran on, and starts a fresh Pi with this
    /// build's extension, which it then keeps. Another held head is adopted as it runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_start_replaces_only_the_head_whose_extension_differs() {
        use thalamus_harness::process_identity::proven_gone;
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        std::fs::write(
            layout.data.join("pi-extension-012345678/catalog.ts"),
            "catalog",
        )
        .unwrap();
        std::fs::write(bin.join("serve"), "").unwrap();
        let other = layout
            .root
            .join("sessions/2026-05-02T10-00-00-000Z_other.jsonl");
        std::fs::write(
            &other,
            format!(
                "{}\n",
                json!({"type": "session", "version": 3,
                    "id": "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a6c",
                    "timestamp": "2026-05-02T10:00:00.000Z", "cwd": layout.root.join("work")})
            ),
        )
        .unwrap();
        std::fs::create_dir_all(layout.agent("other")).unwrap();
        for file in ["settings.json", "auth.json"] {
            std::fs::copy(
                layout.agent("demo").join(file),
                layout.agent("other").join(file),
            )
            .unwrap();
        }
        assert_eq!(layout.add("other", &other), 0);
        let first = settings(&layout, &home, Some("012345678"));
        let heads_config = json!({"format":2,"pi": {"hosted_heads": {
            "pi": first.hosted.pi,
            "node": first.hosted.node,
            "env": first.hosted.env,
        }}});
        let hosted = start_held(first);
        until("both heads to start", || pids(&bin).len() == 2).await;
        /// Head `name`'s holder record, once it records a Pi.
        async fn recorded(data: &Path, name: &str) -> thalamus_holder::record::HolderRecord {
            let mut found = None;
            until("the head's holder to record its Pi", || {
                found =
                    thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
                        &thalamus_holder::holders_dir(data),
                        &super::super::supervise::host_id(name),
                    ))
                    .ok()
                    .flatten()
                    .filter(|record| record.host.is_some());
                found.is_some()
            })
            .await;
            found.unwrap()
        }
        let demo = recorded(&layout.data, "demo").await;
        let kept = recorded(&layout.data, "other").await;
        hosted.release().await;

        // The next build's extension differs; its start expects that extension of `demo`
        // and has no expectation of `other`, which it adopts on its protocols alone.
        std::fs::write(
            layout.data.join("pi-extension-012345678/index.ts"),
            "export default () => { /* the next build */ };\n",
        )
        .unwrap();
        // The configuration the next build's digests are measured from, as its start reads
        // it: the heads' Pi, Node and variables.
        std::fs::write(layout.data.join("config.json"), heads_config.to_string()).unwrap();
        let mut config = crate::config::tests::at(&layout.data);
        std::sync::Arc::make_mut(&mut config)
            .pi
            .as_mut()
            .unwrap()
            .hosted_heads
            .as_mut()
            .unwrap()
            .extension_choice = Default::default();
        let expected = crate::holder_launch::digest::expected_with(
            &layout.data,
            &config,
            Some(&home),
            Some("012345678"),
        )
        .remove(&super::super::supervise::host_id("demo"))
        .expect("the demo head's digests");
        assert_ne!(expected.plugin, demo.plugin.digest);
        let (end_runs, ended) = recording();
        let mut second = settings(&layout, &home, Some("012345678"));
        second.generation = 2;
        // Whether the session still read as one on a held host each time its runs were
        // to be ended: the start's recovery passes over the session meanwhile, and ends
        // the runs of a session on no held host itself, as a crash's.
        let held_at_end = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        second.end_runs = Some({
            let host = second.host.clone();
            let held_at_end = held_at_end.clone();
            std::sync::Arc::new(move |file: PathBuf, reason: &'static str| {
                let content = crate::runner::store::harness_content::ContentLocator::Pi {
                    file: file.clone(),
                    session: String::new(),
                };
                held_at_end
                    .lock()
                    .unwrap()
                    .push(crate::runner::host::Host::holder_managed(
                        &*host,
                        Some(&content),
                    ));
                end_runs(file, reason)
            })
        });
        let mut compat = crate::holder_launch::compat::Compat::this_build();
        compat.digests.insert(
            super::super::supervise::host_id("demo"),
            expected.clone().into(),
        );
        second.compat = std::sync::Arc::new(compat);
        // As the module's start does before anything is served: every held head is known
        // to the host as one whose Pi runs under a holder.
        crate::pi_hosted::recovering(&layout.data, &second.host);
        let hosted = start_held(second);
        until("the replaced head's runs to end", || {
            !ended.lock().unwrap().is_empty()
        })
        .await;
        assert!(
            proven_gone(&demo.host.clone().unwrap().identity),
            "the runs ended before the replaced Pi was proven gone"
        );
        until("a fresh demo Pi to start", || pids(&bin).len() == 3).await;
        let fresh = holder_of_pi(&layout.data, "demo", pids(&bin)[2]).await;
        assert_eq!(fresh.plugin.digest, expected.plugin);
        tokio::time::sleep(Duration::from_secs(2)).await;
        let kept_pi = kept.host.clone().unwrap().identity;
        assert_eq!(
            read_identity(kept_pi.pid).unwrap().as_ref(),
            Some(&kept_pi),
            "the head whose extension didn't change was stopped"
        );
        assert_eq!(pids(&bin).len(), 3, "a head was replaced more than once");
        let ended = ended.lock().unwrap().clone();
        hosted.shutdown().await;
        assert_eq!(ended.len(), 1, "{ended:?}");
        assert_eq!(ended[0].1, "plugin_replaced");
        assert_eq!(
            *held_at_end.lock().unwrap(),
            [true],
            "the replaced Pi's session was let go before its runs were ended"
        );
        assert_eq!(
            std::fs::canonicalize(&ended[0].0).unwrap(),
            std::fs::canonicalize(&layout.session_file).unwrap()
        );
    }

    /// A held head's record a later build wrote can't be read by this one: the head is
    /// named on health as one that can't be adopted, and no Pi of another head starts
    /// while that record may name its session file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_held_heads_record_from_a_later_build_is_named_and_never_started_beside() {
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        let dir = thalamus_holder::holders_dir(&layout.data);
        thalamus_holder::record::private_dir(&dir).unwrap();
        let identity = read_identity(std::process::id()).unwrap().unwrap();
        std::fs::write(
            thalamus_holder::record::record_path(&dir, &super::super::supervise::host_id("later")),
            json!({
                "version": thalamus_holder::record::RECORD_VERSION + 1,
                "host_id": "pi-later",
                "holder": {"identity": identity, "exe_digest": "image", "protocol": "thalamus-holder/2"},
                "control_endpoint": "127.0.0.1:1", "pin": "pinned-image",
                "launch_digest": "launch", "plugin": {"digest": "plugin"},
                "pi": {"head": "later", "session_file": layout.session_file, "launch_token_hash": "0".repeat(64)},
            })
            .to_string(),
        )
        .unwrap();
        let health = std::sync::Arc::new(crate::health::Health::default());
        let mut settings = settings(&layout, &home, Some("012345678"));
        settings.health = Some(health.clone());
        let hosted = start_held(settings);
        until("the later build's head to be named", || {
            health.host_error("pi-head:later").is_some_and(|reason| {
                reason.contains(&format!(
                    "version {}",
                    thalamus_holder::record::RECORD_VERSION + 1
                ))
            })
        })
        .await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(
            pids(&bin).is_empty(),
            "a Pi started beside a record that may name its session file"
        );
        hosted.shutdown().await;
    }

    /// A held head whose stdin may hold a partly written command can't be sent another:
    /// it is stopped through its holder, its runs end `host_stdin_broken`, naming the
    /// session file Pi ran on, and a fresh Pi starts once the old one is proven gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_head_whose_stdin_may_be_partly_written_is_stopped_and_started_again() {
        use thalamus_harness::process_identity::proven_gone;
        let (layout, bin, _home_dir, home) = head_with(SERVING_PI);
        std::fs::write(bin.join("serve"), "").unwrap();
        let (end_runs, ended) = recording();
        let unknown = std::sync::Arc::new(tokio::sync::Notify::new());
        let mut settings = settings(&layout, &home, Some("012345678"));
        settings.end_runs = Some(end_runs);
        settings.stdin_unknown = Some(unknown.clone());
        let hosted = start_held(settings);
        until("the head to start", || pids(&bin).len() == 1).await;
        let first = holder_of_pi(&layout.data, "demo", pids(&bin)[0]).await;
        assert!(ended.lock().unwrap().is_empty());
        unknown.notify_one();
        until("host_stdin_broken", || {
            ended
                .lock()
                .unwrap()
                .iter()
                .any(|(_, reason)| *reason == "host_stdin_broken")
        })
        .await;
        assert!(
            proven_gone(&first.host.clone().unwrap().identity),
            "the runs ended before the old Pi was stopped"
        );
        until("the head to start again", || pids(&bin).len() == 2).await;
        let file = std::fs::canonicalize(&layout.session_file).unwrap();
        let ended = ended.lock().unwrap().clone();
        hosted.shutdown().await;
        assert_eq!(ended.len(), 1, "{ended:?}");
        assert_eq!(std::fs::canonicalize(&ended[0].0).unwrap(), file);
    }

    /// A head task's stand-in for launches: notes where each head's task reaches, and
    /// stops every launch at its start, so no process starts.
    fn stopping_launches() -> (
        super::super::supervise::TestHook,
        std::sync::Arc<std::sync::Mutex<Vec<super::super::supervise::HookPoint>>>,
    ) {
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let into = seen.clone();
        let hook: super::super::supervise::TestHook = std::sync::Arc::new(move |point| {
            into.lock().unwrap().push(point);
            Err("the test stops every launch here".into())
        });
        (hook, seen)
    }

    /// A listing that names one session file for two heads, as one written by other means
    /// than `pi-head add` can, starts only the head whose name sorts first, and the other
    /// is named with both heads and the file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_listings_on_one_session_file_start_one_head() {
        use super::super::supervise::{one_per_session_file, HookPoint};
        let layout = Layout::new("alpha");
        let listing = folder(&layout.data);
        std::fs::create_dir_all(&listing).unwrap();
        let other = layout.root.join("sessions/other.jsonl");
        Layout::write_session(&other, &layout.root.join("work"));
        let records = [
            ("beta", &layout.session_file),
            ("alpha", &layout.session_file),
            ("gamma", &other),
        ]
        .map(|(name, file)| HeadRecord {
            name: name.into(),
            session_file: file.clone(),
            agent_dir: layout.agent(name),
        });
        for record in &records {
            std::fs::write(
                listing.join(format!("{}.json", record.name)),
                serde_json::to_vec(record).unwrap(),
            )
            .unwrap();
        }
        let (listed, problems) = read_records(&listing);
        assert!(problems.is_empty(), "{problems:?}");
        let (kept, left_out) = one_per_session_file(listed);
        assert_eq!(kept.keys().collect::<Vec<_>>(), ["alpha", "gamma"]);
        assert_eq!(
            left_out,
            [format!(
                "hosted Pi heads alpha and beta both name the session file {}; only alpha starts",
                layout.session_file.display()
            )]
        );

        let (hook, seen) = stopping_launches();
        let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let mut settings = settings(&layout, &home, Some("012345678"));
        settings.test_hook = Some(hook);
        let hosted = start_with(settings);
        // Each head's task reaches its first launch at once, and alpha's a second time a
        // second later: by then beta, had its task started, would have been seen.
        until("alpha's second launch", || {
            let seen = seen.lock().unwrap();
            seen.iter()
                .filter(|point| **point == HookPoint::Launch("alpha".into()))
                .count()
                >= 2
                && seen.contains(&HookPoint::Launch("gamma".into()))
        })
        .await;
        hosted.shutdown().await;
        let seen = seen.lock().unwrap().clone();
        assert!(
            !seen.iter().any(|point| matches!(point,
                HookPoint::Launch(name) | HookPoint::Waits(name) if name == "beta")),
            "a second head on one session file started: {seen:?}"
        );
    }

    /// Two heads' tasks on one session file never both reach a launch: the first takes the
    /// file before its launch, which a holder record names only once the holder runs, and
    /// the second waits while the first's task runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_head_tasks_on_one_session_file_never_both_launch() {
        use super::super::supervise::{spawn_head, Halt, HookPoint};
        let layout = Layout::new("alpha");
        let (hook, seen) = stopping_launches();
        let (_home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let mut settings = settings(&layout, &home, Some("012345678"));
        settings.test_hook = Some(hook);
        let settings = std::sync::Arc::new(settings);
        let head = |name: &str| HeadRecord {
            name: name.into(),
            session_file: layout.session_file.clone(),
            agent_dir: layout.agent(name),
        };
        let saw = |point: HookPoint| seen.lock().unwrap().contains(&point);
        let (stop_alpha, alpha) = spawn_head(head("alpha"), settings.clone());
        until("alpha's launch", || saw(HookPoint::Launch("alpha".into()))).await;
        let (stop_beta, beta) = spawn_head(head("beta"), settings.clone());
        until("beta to wait or launch", || {
            saw(HookPoint::Waits("beta".into())) || saw(HookPoint::Launch("beta".into()))
        })
        .await;
        // Alpha's next launch, after its failed one's delay: beta still waits.
        until("alpha's second launch", || {
            seen.lock()
                .unwrap()
                .iter()
                .filter(|point| **point == HookPoint::Launch("alpha".into()))
                .count()
                >= 2
        })
        .await;
        // Stop the waiter while alpha still holds the file. Once alpha stops, beta
        // can legitimately launch, which would not be two simultaneous launches.
        let _ = stop_beta.send(Halt::Stop);
        beta.await.unwrap();
        let _ = stop_alpha.send(Halt::Stop);
        alpha.await.unwrap();
        let seen = seen.lock().unwrap().clone();
        assert!(
            !seen.contains(&HookPoint::Launch("beta".into())),
            "two heads launched a Pi on one session file: {seen:?}"
        );
    }

    /// A stand-in for Pi that lingers: once its stdin ends it notes that and keeps
    /// running, ignoring SIGTERM, so only the keeper's SIGKILL ends it.
    const LINGERING_PI: &str = r#"#!/bin/sh
here=$(/usr/bin/dirname "$0")
echo $$ >> "$here/pids"
trap '' TERM
/bin/cat > /dev/null
echo $$ >> "$here/eof"
while :; do /bin/sleep 1; done
"#;

    /// A head listed again on another session file starts its new Pi only once its old
    /// one is proven gone, and the old one is ended through its holder by its own pid
    /// alone: its stdin closed first, then the keeper's ladder, which never reaches this
    /// process or any other of its group.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_relisted_head_starts_only_once_its_old_pi_is_gone() {
        let (layout, bin, _home_dir, home) = head_with(LINGERING_PI);
        let hosted = start_held(settings(&layout, &home, Some("012345678")));
        until("the head to start", || pids(&bin).len() == 1).await;
        let first = pids(&bin)[0];
        let old = holder_of(&layout.data, "demo");
        let moved = layout
            .root
            .join("sessions/2026-05-02T10-00-00-000Z_moved.jsonl");
        Layout::write_session(&moved, &layout.root.join("work"));
        assert_eq!(layout.remove("demo"), 0);
        assert_eq!(layout.add("demo", &moved), 0);
        until("the relisted head to start", || pids(&bin).len() == 2).await;
        assert!(
            !alive(first),
            "the relisted head started while its old Pi still ran"
        );
        assert_eq!(
            thalamus_holder::record::absence(&old),
            thalamus_holder::record::Absence::Gone
        );
        let eof = std::fs::read_to_string(bin.join("eof")).unwrap_or_default();
        assert!(
            eof.lines().any(|line| line == first.to_string()),
            "the old Pi's stdin wasn't closed first"
        );
        let ended = thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
            &thalamus_holder::holders_dir(&layout.data),
            "pi-demo",
        ))
        .unwrap()
        .unwrap();
        assert_ne!(
            ended.holder, old.holder,
            "the new Pi runs under the old holder"
        );
        hosted.shutdown().await;
        assert_eq!(process_records(&layout.data), 0);
    }
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
mod real;
mod reply_order;

/// Every command line to a held Pi is sent once: the holder may drop its record when it is
/// written. A line without a command id of its own takes an id no other pipe takes, even a
/// later pipe at the same generation (made after a lost link), whose count starts again.
#[test]
fn held_command_lines_are_sent_once_under_ids_no_other_pipe_takes() {
    let command = line_mutation(3, 0, 1, r#"{"id":"thalamus-g3-p0-7","type":"prompt"}"#).unwrap();
    assert_eq!(
        (command.op_id.as_str(), command.once, command.subject),
        ("thalamus-g3-p0-7", true, None)
    );
    assert_eq!(command.conflict.as_deref(), Some("stdin"));
    let first = line_mutation(3, 0, 1, r#"{"type":"extension_ui_response"}"#).unwrap();
    let later = line_mutation(3, 1, 1, r#"{"type":"extension_ui_response"}"#).unwrap();
    assert!(first.once && later.once);
    assert_ne!(first.op_id, later.op_id);
    assert!(line_mutation(3, 0, 2, "not json").is_none());
}

/// Pi writes a progress record for every piece of a reply and of a tool's output, and the
/// module uses none. They never enter the queue behind the holder's connection, which has no
/// limit. Every other record does, in order: one the module doesn't know, one that only
/// mentions progress, and a line that isn't a record.
#[test]
fn a_held_pis_progress_records_never_enter_its_queue() {
    use super::held_rpc::held_events;
    use thalamus_holder::attached::HeldEvent;
    let progress = [
        r#"{"type":"message_update","message":{"role":"assistant","content":[]},"assistantMessageEvent":{"type":"text_delta","delta":"a"}}"#,
        r#"{"message":{"role":"assistant","content":[]},"type":"message_update"}"#,
        r#"{"type":"tool_execution_update","toolCallId":"call-0","partialResult":{}}"#,
    ];
    let used = [
        r#"{"type":"agent_start"}"#,
        r#"{"type":"message_end","message":{"role":"user","content":"message_update"}}"#,
        r#"{"id":"thalamus-1","type":"response","success":true,"data":{"type":"message_update"}}"#,
        r#"{"type":"not_known_yet"}"#,
        "not a record",
    ];
    let (sink, mut events) = held_events();
    for line in used {
        for update in progress {
            sink.send(HeldEvent::Event(update.into()));
        }
        sink.send(HeldEvent::Event(line.into()));
    }
    sink.send(HeldEvent::CatchUp { session_id: None });
    for line in used {
        let event = events.try_recv().unwrap();
        assert!(
            matches!(&event, HeldEvent::Event(data) if data == line),
            "{event:?} instead of {line}"
        );
    }
    assert!(matches!(events.try_recv(), Ok(HeldEvent::CatchUp { .. })));
    assert!(events.try_recv().is_err());
}

/// The delivery subject belongs to the holder operation, never to Pi's command.
#[test]
fn a_prompt_lines_delivery_subject_is_private_to_its_holder_operation() {
    let command = line_mutation(3, 0, 1,
        r#"{"id":"thalamus-g3-p0-7","type":"prompt","message":"words","_thalamus_delivery":"delivery"}"#
    ).unwrap();
    assert_eq!(command.subject.as_deref(), Some("delivery"));
    assert_eq!(
        command.body.unwrap(),
        json!({"id":"thalamus-g3-p0-7", "type":"prompt", "message":"words"})
    );
}

/// A delivery that send admission takes at the bound (`pi_head::delivery_line_bytes`)
/// still fits the holder's control line as the mutation that carries it, and a command
/// line longer than the holder takes is held back before the holder sees it.
#[test]
fn a_delivery_admitted_at_the_bound_fits_its_holder_line() {
    use thalamus_holder::protocol::{ToHolder, MAX_LINE};
    let (text, mime) = ("/look at these", "image/png");
    let fixed = crate::pi_head::delivery_line_bytes(text, [(mime, 0)]);
    let size = (MAX_LINE as u64 - fixed) / 4 * 3;
    assert!(crate::pi_head::delivery_line_bytes(text, [(mime, size)]) <= MAX_LINE as u64);
    assert!(crate::pi_head::delivery_line_bytes(text, [(mime, size + 3)]) > MAX_LINE as u64);
    let images = [
        json!({"type": "image", "data": "A".repeat(size.div_ceil(3) as usize * 4), "mimeType": mime}),
    ];
    let mut command =
        super::rpc::PiRpc::delivery_command(&crate::pi_head::to_pi(text), &images, false);
    command["id"] = json!("thalamus-g12345-p12345-1234567");
    command[super::rpc::DELIVERY_SUBJECT] = json!("delivery-0123456789abcdef0123456789abcdef");
    let line = command.to_string();
    let mutation = line_mutation(u64::MAX, u64::MAX, u64::MAX, &line).unwrap();
    assert!(fits_holder_line(&line, &mutation));
    let frame = serde_json::to_vec(&ToHolder::Mutate {
        protocol: None,
        proof: None,
        id: u64::MAX,
        generation: u64::MAX,
        op_id: mutation.op_id,
        fingerprint: mutation.fingerprint,
        conflict: mutation.conflict,
        method: mutation.method,
        path: mutation.path,
        body: mutation.body,
        once: mutation.once,
        subject: mutation.subject,
    })
    .unwrap();
    // The holder counts the newline in its bound.
    assert!(
        frame.len() < MAX_LINE,
        "{} bytes against {MAX_LINE}",
        frame.len()
    );
    let long = json!({"id": "thalamus-g3-p0-9", "type": "prompt", "message": "x".repeat(MAX_LINE)})
        .to_string();
    assert!(!fits_holder_line(
        &long,
        &line_mutation(3, 0, 2, &long).unwrap()
    ));
}

/// A command line whose op is `unknown`, or one the holder refused behind such a line,
/// breaks a held Pi's stdin; a written line, a line not sent, and any other refusal or
/// failure don't. An `unknown` stdin op handed over at an attach breaks it too.
#[test]
fn only_a_line_that_may_be_partly_written_breaks_a_held_pis_stdin() {
    use super::held_rpc::{stdin_broken, stdin_broken_at_handover};
    use thalamus_holder::attached::MutateError;
    use thalamus_holder::protocol::{OpRecord, OpState};
    let op = |state, result: serde_json::Value| OpRecord {
        op_id: "thalamus-g1-p0-1".into(),
        fingerprint: String::new(),
        conflict: Some("stdin".into()),
        state,
        result: Some(result),
        once: true,
        subject: None,
    };
    assert!(stdin_broken(&Ok(op(OpState::Unknown, json!({"error": "lost"})))).is_some());
    assert!(stdin_broken(&Err(MutateError::Refused {
        code: "blocked_by_unknown_op".into(),
        message: "resolve it first".into(),
    }))
    .is_some());
    assert!(stdin_broken(&Ok(op(OpState::Done, json!({"written": true})))).is_none());
    assert!(stdin_broken(&Ok(op(OpState::Done, json!({"error": "not_sent"})))).is_none());
    assert!(stdin_broken(&Err(MutateError::Refused {
        code: "stale_generation".into(),
        message: "displaced".into(),
    }))
    .is_none());
    assert!(stdin_broken(&Err(MutateError::Failed(
        "the holder's connection ended".into()
    )))
    .is_none());
    assert!(stdin_broken_at_handover(&[op(OpState::Unknown, json!({}))]).is_some());
    assert!(stdin_broken_at_handover(&[op(OpState::Pending, json!({}))]).is_none());
}
