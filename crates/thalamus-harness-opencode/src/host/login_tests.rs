use super::*;
use crate::host::{file_uri, recorded_login_outcomes};
use std::time::Instant;
use thalamus_harness::{process_identity::read_identity, test_support::write_fixture_executable};
use LoginFailure::*;

/// Long enough for a busy build server.
const PATIENT: Limits = Limits {
    start: Duration::from_secs(60),
    login: Duration::from_secs(60),
};
const SECRET: &str = "a-secret-the-plugin-knows";

/// A host's folder, with `fake_opencode.py` for its program.
struct Rig {
    _root: tempfile::TempDir,
    root: PathBuf,
    config: HostConfig,
    limits: Limits,
}

impl Rig {
    fn new(options: Value, logins: &[(&str, &str)]) -> Self {
        let folder = tempfile::tempdir().unwrap();
        let root = folder.path().canonicalize().unwrap();
        let executable = root.join("opencode");
        write_fixture_executable(&executable, include_str!("fake_opencode.py"), || {});
        let state_dir = root.join("launch");
        for name in ["home", "config", "data", "state", "cache", "tmp"] {
            fs::create_dir_all(state_dir.join(name)).unwrap();
        }
        let rig = Self {
            config: HostConfig {
                executable,
                state_dir,
                inventory_dir: root.join("inventory"),
                plugins: vec![plugin(&root.join("auth-plugin"))],
                vault_accessor: None,
                env: [("CONFIGURED_SECRET".into(), SECRET.into())].into(),
                proxy: [("HTTPS_PROXY".into(), "http://proxy.example:3128".into())].into(),
                auth: Default::default(),
                logins: logins.iter().map(login_named).collect(),
            },
            _root: folder,
            root,
            limits: PATIENT,
        };
        rig.options(options);
        rig
    }

    fn options(&self, options: Value) {
        fs::write(self.root.join("options.json"), options.to_string()).unwrap();
    }

    /// Run the pending logins. Whatever comes of them, no server is left.
    fn try_login(
        &self,
        stop: Option<&watch::Receiver<()>>,
    ) -> Result<Vec<LoginOutcome>, HostError> {
        let mut outcomes = Vec::new();
        let ran = login_within(
            &self.limits,
            &self.config.executable,
            &self.config.state_dir,
            &self.config,
            "2.3.2",
            &mut outcomes,
            stop,
        );
        for start in self.starts() {
            let pid = start["pid"].as_u64().unwrap() as u32;
            assert_eq!(read_identity(pid).unwrap(), None, "the server is left");
        }
        if ran.is_ok() {
            assert!(!self.config.state_dir.join("login-opencode.json").exists());
        }
        ran.map(|()| outcomes)
    }

    /// Each login with why it failed.
    fn login(&self) -> Vec<(String, Option<LoginFailure>)> {
        let outcomes = self.try_login(None).unwrap();
        let outcomes = outcomes.into_iter();
        outcomes
            .map(|outcome| (outcome.provider, outcome.failure))
            .collect()
    }

    fn notes(&self, file: &str) -> Vec<Value> {
        let notes = fs::read_to_string(self.config.state_dir.join(file)).unwrap_or_default();
        let notes = notes.lines();
        notes
            .map(|note| serde_json::from_str(note).unwrap())
            .collect()
    }

    fn starts(&self) -> Vec<Value> {
        self.notes("login_starts")
    }

    /// The providers that logins were begun for, in order.
    fn begun(&self) -> Vec<String> {
        let requests = self.notes("login_requests").into_iter();
        requests
            .filter(|request| request["method"] == "POST")
            .map(|request| {
                let path = request["path"].as_str().unwrap();
                path.split('/').nth(3).unwrap().to_owned()
            })
            .collect()
    }

    fn done(&self) -> Value {
        let done = fs::read(self.config.state_dir.join(LOGINS_DONE));
        done.map_or(json!(null), |done| serde_json::from_slice(&done).unwrap())
    }
}

fn login_named((provider, method): &(&str, &str)) -> Login {
    Login {
        provider: (*provider).into(),
        method: (*method).into(),
        plugin: Some(format!("{provider}-auth")),
    }
}

/// A plugin folder, with the entry that the stand-in lists.
fn plugin(folder: &Path) -> PathBuf {
    fs::create_dir_all(folder).unwrap();
    fs::write(folder.join("server.mjs"), "export default {};").unwrap();
    folder.to_owned()
}

fn ok(provider: &str) -> (String, Option<LoginFailure>) {
    (provider.into(), None)
}

fn failed(provider: &str, why: LoginFailure) -> (String, Option<LoginFailure>) {
    (provider.into(), Some(why))
}

/// The logins run under the host's private roots and its plugins' variables, on a server
/// that loads only the host's plugins. One that succeeded is recorded and not run again;
/// one that fails is answered, not recorded, and runs again next time.
#[test]
fn logins_run_under_the_hosts_private_roots_once_each_and_failures_are_retried() {
    let vault = "native-claude-vault";
    let mut rig = Rig::new(
        json!({"logins": {"anthropic": {vault: "complete"}, "openai": {vault: "complete"}}}),
        &[("anthropic", vault)],
    );
    rig.config.env.extend([
        ("AUTH_ENROLLMENT".into(), "/enrolled.json".into()),
        ("OPENCODE_DISABLE_CLAUDE_CODE_PROMPT".into(), "0".into()),
        ("OPENCODE_FLAGS".into(), "all".into()),
    ]);
    assert_eq!(rig.login(), [ok("anthropic")]);
    let state_dir = rig.config.state_dir.clone();
    let start = &rig.starts()[0];
    assert_eq!(
        start["args"],
        json!([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--print-logs"
        ])
    );
    assert_eq!(start["cwd"], json!(state_dir));
    let env = &start["env"];
    for (name, folder) in [
        ("HOME", "home"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_DATA_HOME", "data"),
        ("XDG_STATE_HOME", "state"),
        ("XDG_CACHE_HOME", "cache"),
        ("TMPDIR", "tmp"),
        ("OPENCODE_CONFIG", "login-opencode.json"),
    ] {
        assert_eq!(env[name], json!(state_dir.join(folder)), "{name}");
    }
    for (name, value) in [
        ("PATH", "/usr/bin:/bin"),
        ("AUTH_ENROLLMENT", "/enrolled.json"),
        ("OPENCODE_DISABLE_CLAUDE_CODE_PROMPT", "1"),
        ("OPENCODE_DISABLE_PROJECT_CONFIG", "true"),
        ("OPENCODE_DISABLE_EXTERNAL_SKILLS", "true"),
        ("OPENCODE_DISABLE_AUTOUPDATE", "true"),
        ("OPENCODE_DISABLE_MODELS_FETCH", "true"),
        ("OPENCODE_FLAGS", "all,-automations"),
        ("HTTPS_PROXY", "http://proxy.example:3128"),
    ] {
        assert_eq!(env[name], value, "{name}");
    }
    assert!(std::env::var_os("CARGO_MANIFEST_DIR").is_some());
    assert_eq!(env["CARGO_MANIFEST_DIR"], json!(null), "it is cleared");
    let loaded: Value = serde_json::from_str(start["config"].as_str().unwrap()).unwrap();
    assert_eq!(
        loaded,
        json!({"plugin": [file_uri(&rig.config.plugins[0]).unwrap()],
            "experimental": {"automations": false}}),
        "the logins load only the host's plugins, with automations off"
    );
    let first = &rig.notes("login_requests")[0];
    assert_eq!(first["path"], "/api/integration/anthropic/connect/oauth");
    assert_eq!(first["location"], json!([state_dir]));
    assert_eq!(first["body"], json!({"methodID": vault}));

    // A login that ran is recorded and not run again; one added later runs on its own.
    let old_output = state_dir.join("login-output.txt");
    fs::write(&old_output, b"old private output").unwrap();
    assert_eq!(rig.login(), [ok("anthropic")]);
    assert_eq!(rig.starts().len(), 1, "nothing is pending");
    assert!(
        !old_output.exists(),
        "retire output even with no pending logins"
    );
    rig.config.logins.push(login_named(&("openai", vault)));
    assert_eq!(rig.login(), [ok("anthropic"), ok("openai")]);
    assert_eq!(rig.begun(), ["anthropic", "openai"]);

    rig.config.logins = vec![login_named(&("anthropic", "browser"))];
    for starts in [3, 4] {
        assert_eq!(rig.login(), [failed("anthropic", MethodMissing)]);
        assert_eq!(rig.starts().len(), starts, "a failed login is tried again");
    }
}

/// A host whose auth plugins reach the vault through the module's relay has a vault
/// accessor plugin: the server for the logins loads it first, then the auth plugins. A host
/// without one writes the login configuration it always has, byte for byte.
#[test]
fn a_login_loads_the_vault_accessor_before_the_auth_plugins() {
    let offered = json!({"logins": {"google": {"antigravity-vault": "complete"}}});
    let loaded = |accessor: bool| {
        let mut rig = Rig::new(offered.clone(), &[("google", "antigravity-vault")]);
        let folder = rig.root.join("bridge/vault-accessor");
        rig.config.vault_accessor = accessor.then(|| plugin(&folder));
        assert_eq!(rig.login(), [ok("google")]);
        let config = rig.starts()[0]["config"].as_str().unwrap().to_owned();
        let auth = file_uri(&rig.config.plugins[0]).unwrap();
        (config, auth, file_uri(&folder).unwrap())
    };
    let (config, auth, accessor) = loaded(true);
    assert_eq!(
        config,
        format!(r#"{{"experimental":{{"automations":false}},"plugin":["{accessor}","{auth}"]}}"#),
        "the accessor loads before the auth plugins"
    );
    let (config, auth, _) = loaded(false);
    assert_eq!(
        config,
        format!(r#"{{"experimental":{{"automations":false}},"plugin":["{auth}"]}}"#),
        "without a vault accessor the login loads the auth plugins alone, as before"
    );
}

#[test]
fn login_outcomes_name_plugins_and_retry_failures_across_starts() {
    let rig = Rig::new(
        json!({"logins": {"a": {"vault": "complete"}, "b": {"vault": "complete"},
            "bad": {"vault": "fail"}}}),
        &[("a", "vault"), ("b", "vault"), ("bad", "vault")],
    );
    let state_dir = &rig.config.state_dir;
    let outcomes = rig.try_login(None).unwrap();
    assert_eq!(outcomes.len(), 3);
    assert!(outcomes[0].signed_in());
    assert!(outcomes[1].signed_in());
    assert!(!outcomes[2].signed_in());
    assert_eq!(outcomes[2].failure, Some(Failed));
    assert_eq!(outcomes[2].plugin.as_deref(), Some("bad-auth"));
    assert!(!state_dir.join("logins-done.times.json").exists());
    // An adopted server's sign-ins are the successful ones its earlier start recorded.
    let adopted = recorded_login_outcomes(state_dir);
    assert_eq!(adopted.len(), 2);
    assert!(adopted.iter().all(LoginOutcome::signed_in));
    assert!(adopted.iter().all(|outcome| outcome.provider != "bad"));
    let resumed = rig.try_login(None).unwrap();
    assert_eq!(resumed.len(), 3);
    assert!(resumed[0].signed_in());
    assert_eq!(resumed[0].plugin.as_deref(), Some("a-auth"));
    assert!(!resumed[2].signed_in());
    assert_eq!(rig.begun(), ["a", "b", "bad", "bad"], "only it runs again");
    assert_eq!(rig.done(), json!([["a", "vault"], ["b", "vault"]]));
    rig.options(json!({"logins": {"bad": {"vault": "complete"}}}));
    let recovered = rig.try_login(None).unwrap();
    assert_eq!(recovered.len(), 3);
    assert!(recovered.iter().all(LoginOutcome::signed_in));
}

#[test]
fn login_leaves_retired_timestamp_sidecars_untouched() {
    for scenario in ["corrupt", "unreadable", "staging"] {
        let rig = Rig::new(
            json!({"logins": {"pending": {"vault": "complete"}}}),
            &[("cached", "vault"), ("pending", "vault")],
        );
        let state_dir = &rig.config.state_dir;
        fs::write(state_dir.join(LOGINS_DONE), br#"[["cached","vault"]]"#).unwrap();
        let times_file = state_dir.join("logins-done.times.json");
        let staged = state_dir.join("logins-done.times.json.new");
        match scenario {
            "corrupt" => fs::write(&times_file, b"not json").unwrap(),
            "unreadable" => fs::create_dir(&times_file).unwrap(),
            "staging" => fs::create_dir(&staged).unwrap(),
            _ => unreachable!(),
        }
        assert_eq!(rig.login(), [ok("cached"), ok("pending")], "{scenario}");
        match scenario {
            "corrupt" => assert_eq!(fs::read(&times_file).unwrap(), b"not json"),
            "unreadable" => assert!(times_file.is_dir()),
            "staging" => {
                assert!(staged.is_dir());
                assert!(!times_file.exists());
            }
            _ => unreachable!(),
        }
        assert_eq!(
            rig.done(),
            json!([["cached", "vault"], ["pending", "vault"]]),
            "{scenario}"
        );
    }
}

/// Everything that can go wrong with one login, among logins that work, on one server that
/// isn't ready at once.
#[test]
fn many_logins_share_one_server_and_a_failed_one_stops_no_other() {
    let kinds = [
        ("complete", None),
        ("fail", Some(Failed)),
        ("expire", Some(Expired)),
        ("refuse", Some(Refused)),
        ("code", Some(NeedsPerson)),
        ("key", Some(NeedsPerson)),
        ("command", Some(NeedsPerson)),
        ("external", None),
        ("bad_external", Some(Refused)),
        ("missing", Some(ProviderMissing)),
        ("complete", None),
    ];
    let names: Vec<String> = (0..kinds.len()).map(|n| format!("p{n}/x y")).collect();
    let method = |kind| if kind == "key" { "key" } else { "vault" };
    let mut offered = json!({});
    for (name, (kind, _)) in names.iter().zip(kinds) {
        if kind != "missing" {
            offered[name] = json!({method(kind): kind});
        }
    }
    let logins: Vec<_> = names
        .iter()
        .zip(kinds)
        .map(|(name, (kind, _))| (name.as_str(), method(kind)))
        .collect();
    let rig = Rig::new(json!({"logins": offered, "plugins_after": 0.5}), &logins);
    let expected: Vec<_> = names
        .iter()
        .cloned()
        .zip(kinds.map(|(_, failure)| failure))
        .collect();
    assert_eq!(rig.login(), expected);
    assert_eq!(rig.starts().len(), 1);
    assert_eq!(
        rig.done(),
        json!([
            [names[0], "vault"],
            [names[7], "vault"],
            [names[10], "vault"]
        ])
    );
    // The one that waits for a code is let go of.
    let requests = rig.notes("login_requests");
    let mut cancelled = requests
        .iter()
        .filter(|request| request["method"] == "DELETE");
    let path = cancelled.next().unwrap()["path"].as_str().unwrap();
    assert!(path.starts_with("/api/integration/p4%2Fx%20y/connect/oauth/con_"));
    assert!(cancelled.next().is_none());
}

#[test]
fn a_server_that_ends_early_fails_the_logins_that_are_left() {
    let mut offered = json!({"logins": {"a": {"vault": "complete"}, "b": {"vault": "die"},
        "c": {"vault": "complete"}}});
    let rig = Rig::new(
        offered.clone(),
        &[("a", "vault"), ("b", "vault"), ("c", "vault")],
    );
    assert_eq!(
        rig.login(),
        [ok("a"), failed("b", ServerEnded), failed("c", ServerEnded)]
    );
    assert_eq!(rig.done(), json!([["a", "vault"]]));
    // The next start goes on where this one was.
    offered["logins"]["b"]["vault"] = json!("complete");
    rig.options(offered);
    assert_eq!(rig.login(), [ok("a"), ok("b"), ok("c")]);
    assert_eq!(rig.begun(), ["a", "b", "b", "c"]);
}

#[test]
fn a_server_that_does_not_start_fails_the_logins_and_refuses_no_launch() {
    let offered = |more: Value| {
        let mut options = json!({"logins": {"a": {"vault": "complete"}}});
        options.as_object_mut().unwrap().extend(
            more.as_object()
                .unwrap()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone())),
        );
        options
    };
    let logins = [("a", "vault"), ("missing", "vault")];
    let mut rig = Rig::new(offered(json!({"login_server": "fails"})), &logins);
    let all = |why| [failed("a", why), failed("missing", why)];
    assert_eq!(rig.login(), all(ServerStartFailed));

    rig.limits.start = Duration::from_millis(1500);
    rig.options(offered(json!({"login_server": "silent"})));
    assert_eq!(rig.login(), all(ServerStartTimedOut));
    rig.options(offered(json!({"plugins_after": 1000})));
    assert_eq!(rig.login(), all(ServerStartTimedOut));
    // One plugin that is never listed keeps back only its own login.
    rig.options(offered(json!({"hide_plugin": "auth-plugin"})));
    assert_eq!(
        rig.login(),
        [ok("a"), failed("missing", ServerStartTimedOut)]
    );

    rig.config.executable = rig.root.join("nothing");
    assert_eq!(rig.login(), [ok("a"), failed("missing", ServerStartFailed)]);
}

#[test]
fn a_login_past_its_limit_fails_and_is_cancelled() {
    let mut rig = Rig::new(
        json!({"logins": {"slow": {"vault": "hold"}, "a": {"vault": "complete"}}}),
        &[("slow", "vault"), ("a", "vault")],
    );
    rig.limits.login = Duration::from_secs(2);
    assert_eq!(rig.login(), [failed("slow", TimedOut), ok("a")]);
    let requests = rig.notes("login_requests");
    let cancelled = |request: &Value| {
        request["method"] == "DELETE"
            && request["path"] == "/api/integration/slow/connect/oauth/con_0"
    };
    assert!(requests.iter().any(cancelled), "{requests:?}");
}

/// The server ignores the polite signal, so this also covers the kill.
#[test]
fn a_stop_request_ends_the_server_at_once_and_the_next_start_goes_on() {
    let mut options = json!({"ignore_term": true, "logins": {"a": {"vault": "complete"},
        "b": {"vault": "hold"}}});
    let rig = Rig::new(options.clone(), &[("a", "vault"), ("b", "vault")]);
    let (sender, stop) = watch::channel(());
    let asked = std::thread::scope(|scope| {
        let asked = scope.spawn(|| {
            let marker = rig.config.state_dir.join("login_pid");
            while !marker.exists() {
                std::thread::sleep(Duration::from_millis(10));
            }
            drop(sender);
            Instant::now()
        });
        let Err(HostError::Io(error)) = rig.try_login(Some(&stop)) else {
            panic!("the launch goes on")
        };
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        asked.join().unwrap()
    });
    let took = asked.elapsed();
    assert!(took < HURRIED_GRACE + Duration::from_secs(3), "{took:?}");
    assert_eq!(rig.done(), json!([["a", "vault"]]));
    assert!(rig.try_login(Some(&stop)).is_err());
    assert_eq!(rig.starts().len(), 1, "a stopped start begins nothing");

    options["logins"]["b"]["vault"] = json!("complete");
    options["ignore_term"] = json!(false);
    rig.options(options);
    assert_eq!(rig.login(), [ok("a"), ok("b")]);
    assert_eq!(rig.begun(), ["a", "b", "b"]);
}

/// The stand-in prints a secret on both streams and quotes it in each refusal and failure.
#[test]
fn nothing_the_plugins_say_is_logged_or_kept() {
    let rig = Rig::new(
        json!({"logins": {"a": {"vault": "fail"}, "b": {"vault": "refuse"},
            "c": {"vault": "bad_external"}, "d": {"vault": "complete"}}}),
        &[
            ("a", "vault"),
            ("b", "vault"),
            ("c", "vault"),
            ("d", "vault"),
        ],
    );
    let lines = logged(|| {
        rig.login();
    });
    assert_eq!(
        lines,
        ["a login_failed", "b login_refused", "c login_refused"].map(|line| {
            let (provider, reason) = line.split_once(' ').unwrap();
            format!(
                "message=auth plugin failed to sign in on the OpenCode 2 server \
                 plugin=Some(\"{provider}-auth\") provider={provider} method=vault \
                 reason=\"{reason}\""
            )
        })
    );
    // The stand-in's own notes of its environment are the one place that may have it.
    fs::remove_file(rig.config.state_dir.join("login_starts")).unwrap();
    let mut folders = vec![rig.root.clone()];
    while let Some(folder) = folders.pop() {
        for entry in fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else {
                let kept = String::from_utf8_lossy(&fs::read(&path).unwrap()).contains(SECRET);
                assert!(!kept, "{}", path.display());
            }
        }
    }
}

/// What `run` logs on this thread, one line per event.
///
/// The subscriber is the whole process's: one set for this thread alone misses events whose
/// first use another test's thread makes at the same time.
fn logged(run: impl FnOnce()) -> Vec<String> {
    static SET: std::sync::Once = std::sync::Once::new();
    SET.call_once(|| tracing::subscriber::set_global_default(Log).unwrap());
    LINES.take();
    run();
    LINES.take()
}

thread_local! {
    static LINES: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

struct Log;

impl tracing::Subscriber for Log {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "opencode-host"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(Vec<String>);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push(format!("{field}={value:?}"));
            }
        }
        let mut fields = Fields(Vec::new());
        event.record(&mut fields);
        LINES.with_borrow_mut(|lines| lines.push(fields.0.join(" ")));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}
