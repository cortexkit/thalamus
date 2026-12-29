use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{symlink, MetadataExt},
    sync::Mutex,
    time::Duration,
};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::{sleep, timeout},
};

use super::*;
use crate::{
    harness_install::InstallTarget,
    harness_versions::{list_tests as fixture, Artifact, EligibleDefault, ListState},
};

#[path = "cause_tests.rs"]
mod cause_tests;
#[path = "decision_tests.rs"]
mod decisions;
pub(crate) use decisions::{archive, listed, receive as receive_download, respond};
#[path = "opencode_tests.rs"]
pub(crate) mod opencode;
#[path = "opencode_real_tests.rs"]
mod opencode_real;
#[path = "pi_tests.rs"]
mod pi;
#[path = "update_tests.rs"]
mod update;

pub(crate) struct Rig {
    temp: tempfile::TempDir,
    pub(crate) reader: Arc<StatusReader>,
    clock: Arc<Mutex<Timestamp>>,
}

impl Rig {
    fn new() -> Self {
        Self::with_bundle(fixture::BUNDLE)
    }

    fn with_bundle(bundle: &[u8]) -> Self {
        Self::open(Some(bundle))
    }

    /// A computer that never got a version list.
    pub(crate) fn without_list() -> Self {
        Self::open(None).isolate_wire()
    }

    fn open(bundle: Option<&[u8]>) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let trust = Arc::new(fixture::active());
        let list = ListState::open(&root, Some(&trust), fixture::now(), bundle);
        let clock = Arc::new(Mutex::new(fixture::now()));
        let time = clock.clone();
        let list = Arc::new(ListClient::new(list, move || {
            (Some(trust.clone()), *time.lock().unwrap())
        }));
        let store = InstallStore::new(root.clone());
        Self {
            temp,
            reader: Arc::new(StatusReader::new(root, store, list)),
            clock,
        }
    }

    pub(crate) fn for_wire(download: Option<&str>) -> Self {
        match download {
            Some(url) => {
                let artifact = json!({"linux-x64":{"url": url, "entry":"package/claude",
                    "kind":"tgz", "sha256":"1".repeat(64)}});
                Self::for_wire_with_list(decisions::listed("2.1.10", 1, artifact))
            }
            None => Self::new().isolate_wire(),
        }
    }

    pub(crate) fn for_wire_with_list(harnesses: Value) -> Self {
        Self::with_bundle(&decisions::signed_bundle(harnesses)).isolate_wire()
    }

    /// The person's home is the folder of this rig.
    pub(crate) fn at_home(mut self) -> Self {
        let home = self.path("");
        let reader = Arc::get_mut(&mut self.reader).unwrap();
        reader.search.as_mut().unwrap().home = Some(home);
        self
    }

    fn isolate_wire(mut self) -> Self {
        Arc::get_mut(&mut self.reader).unwrap().search = Some(SearchEnvironment {
            platform: SearchPlatform::Windows, // Restrict discovery to the fixture PATH.
            path_dirs: vec![self.path("bin")],
            home: None,
            local_app_data: None,
            app_data: None,
            program_files: None,
            data_home: None,
            shared_dirs: Vec::new(),
            login_dirs: Vec::new(),
        });
        self.config(json!({"format": 2}));
        self
    }

    /// A list with `harnesses`, and a search through `dirs` alone, as on Unix.
    pub(crate) fn searching(harnesses: Value, dirs: &[&str]) -> Self {
        let mut rig = Self::with_bundle(&decisions::signed_bundle(harnesses));
        let path_dirs = dirs.iter().map(|dir| rig.path(dir)).collect();
        let reader = Arc::get_mut(&mut rig.reader).unwrap();
        reader.search = Some(SearchEnvironment {
            platform: SearchPlatform::Unix,
            path_dirs,
            home: None,
            local_app_data: None,
            app_data: None,
            program_files: None,
            data_home: None,
            shared_dirs: Vec::new(),
            login_dirs: Vec::new(),
        });
        rig.config(json!({"format": 2}));
        rig
    }

    /// Start the module again, with `harnesses` as a newer version list.
    pub(crate) fn relist(&mut self, seq: u64, harnesses: Value) {
        let root = self.reader.root.clone();
        let trust = Arc::new(fixture::active());
        let bundle = decisions::signed_list(seq, harnesses);
        let list = ListState::open(&root, Some(&trust), fixture::now(), Some(&bundle));
        assert_eq!(list.held_seq(), Some(seq));
        let list = ListClient::new(list, move || (Some(trust.clone()), fixture::now()));
        let mut reader = StatusReader::new(root.clone(), InstallStore::new(root), Arc::new(list));
        reader.search = self.reader.search.clone();
        self.reader = Arc::new(reader);
    }

    /// Let so much time pass that nothing is installed from the list any more.
    pub(crate) fn expire_list(&self) {
        self.set_clock(fixture::too_old());
    }

    pub(crate) fn set_clock(&self, time: Timestamp) {
        *self.clock.lock().unwrap() = time;
    }

    pub(crate) fn store(&self) -> &InstallStore {
        &self.reader.store
    }

    pub(crate) fn seed_for_wire(&self) -> PathBuf {
        decisions::seed(self, "2.1.401", Some("2.1.400"))
    }

    pub(crate) fn path(&self, path: &str) -> PathBuf {
        self.temp.path().join(path)
    }

    pub(crate) fn config(&self, value: Value) -> HarnessPaths {
        let path = self.path("config.json");
        fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        HarnessPaths::read(&path).unwrap()
    }

    async fn rows(&self, config: &HarnessPaths) -> [Value; 4] {
        let paths = SearchPaths {
            platform: SearchPlatform::Windows, // Use the fixture PATH only, without Unix system fallbacks.
            path_dirs: &[self.path("bin"), self.path("later")],
            home: None,
            local_app_data: None,
            app_data: None,
            program_files: None,
            data_home: None,
            shared_dirs: &[],
            login_dirs: &[],
        };
        let status = self.reader.rows(config, &paths).await.unwrap();
        status
            .harnesses
            .map(|row| bare(serde_json::to_value(row).unwrap()))
    }

    pub(crate) fn script(&self, name: &str, body: &str) -> PathBuf {
        self.executable(name, format!("#!/bin/sh\n{body}\n").as_bytes())
    }

    pub(crate) fn executable(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.path(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        thalamus_harness::test_support::write_executable(&path, bytes).unwrap();
        path
    }

    pub(crate) fn selected(&self, body: &str) -> PathBuf {
        let bytes = format!("#!/bin/sh\n{body}\n");
        self.selected_copy("claude-code", "2.1.10", "package/claude", bytes.as_bytes())
    }

    /// Thalamus's own copy of `harness`, as an install leaves it.
    pub(crate) fn selected_copy(
        &self,
        harness: &str,
        version: &str,
        entry: &str,
        bytes: &[u8],
    ) -> PathBuf {
        let folder = format!("harnesses/{harness}/{version}");
        let path = self.executable(&format!("{folder}/{entry}"), bytes);
        let directory = fs::metadata(self.path(&folder)).unwrap().ino();
        let kind = if harness == "antigravity" {
            "tar.gz"
        } else {
            "tgz"
        };
        let state = json!({
            "selected": version, "rollback": null,
            "versions": {version: {
                "artifact": {"sha256": "1".repeat(64), "kind": kind, "entry": entry},
                "inventory": {entry: {
                    "size": bytes.len(), "sha256": format!("{:x}", Sha256::digest(bytes))
                }},
                "directory": directory, "phase": "committed"
            }}
        });
        fs::write(
            self.path(&format!("harnesses/{harness}/.install-state.json")),
            state.to_string(),
        )
        .unwrap();
        path
    }
}

/// `row` without the sign-ins every row of its harness names, checked here once, and without
/// `can_install`, which has tests of its own.
fn bare(mut row: Value) -> Value {
    assert!(row
        .as_object_mut()
        .unwrap()
        .remove("can_install")
        .is_some_and(|can| can.is_boolean()));
    let sign_ins = row.as_object_mut().unwrap().remove("sign_ins");
    let expected = match row["harness"].as_str().unwrap() {
        "claude-code" => json!(["oauth:anthropic"]),
        "antigravity" => json!(["antigravity:google"]),
        "opencode" => json!([]),
        "pi" => json!([]),
        other => panic!("unknown harness {other}"),
    };
    assert_eq!(sign_ins, Some(expected));
    row
}

fn not_installed(harness: &str) -> Value {
    json!({"harness": harness, "state": "not_installed"})
}

#[tokio::test]
async fn status_rows_omit_absent_fields_and_report_all_four_harnesses() {
    let rig = Rig::new();
    let config = rig.config(json!({"format": 2}));
    assert_eq!(
        rig.rows(&config).await,
        [
            not_installed("claude-code"),
            not_installed("antigravity"),
            not_installed("opencode"),
            not_installed("pi"),
        ]
    );
    let config = rig.config(json!({"format": 2, "pi": {}}));
    assert_eq!(
        rig.rows(&config).await[3],
        json!({"harness":"pi", "state":"ready", "source":"config"})
    );
    assert!(!rig.path("harnesses").exists());
    assert!(serde_json::to_value(StatusRows {
        harnesses: [
            StatusRow::new(Harness::ClaudeCode),
            StatusRow::new(Harness::Antigravity),
            StatusRow::new(Harness::OpenCode),
            StatusRow::new(Harness::Pi),
        ]
    })
    .unwrap()["harnesses"]
        .is_array());
}

#[tokio::test]
async fn status_rows_disabled_explicit_paths_are_authoritative() {
    let rig = Rig::new();
    rig.script(
        "bin/agy.exe",
        &format!("touch '{}'; echo 1.5.29", rig.path("wrong").display()),
    );
    let managed = rig.selected("echo '2.1.10 (Claude Code)'");
    let alias = rig.path("alias");
    symlink(managed, &alias).unwrap();
    let directory = rig.path("bin");
    let missing = rig.path("missing");
    let bad = rig.script("bad", "exit 4");
    for (path, reason) in [
        (missing, "No such file"),
        (directory, "not a regular file"),
        (alias, "managed storage"),
        (bad, "exited unsuccessfully"),
    ] {
        let config = rig.config(json!({"format": 2, "antigravity": {
            "enabled": false, "executable": path, "version": "stale",
        }}));
        let row = &rig.rows(&config).await[1];
        assert_eq!(row["state"], "failed");
        assert_eq!(row["source"], "config");
        assert_eq!(row["path"], json!(path));
        assert!(row["reason"].as_str().unwrap().contains(reason), "{row}");
        assert!(row.get("version").is_none());
        assert!(row.get("update_available").is_none());
    }
    let good = rig.script("agy", "echo 1.5.29");
    let config = rig.config(json!({"format": 2, "antigravity": {
        "enabled": false, "executable": good, "version": "stale",
    }}));
    assert_eq!(
        rig.rows(&config).await[1],
        json!({
            "harness":"antigravity", "state":"ready", "source":"config", "path": good,
            "version":"1.5.29", "label":"verified", "update_available": false
        })
    );
    assert!(!rig.path("wrong").exists());
}

#[tokio::test]
async fn status_rows_prefer_first_usable_copy_and_do_not_probe_unsafe_private_paths() {
    let rig = Rig::new();
    let config = rig.config(json!({"format": 2}));
    let entry = rig.selected("echo '2.1.10 (Claude Code)'");
    let selected = &rig.rows(&config).await[0];
    assert_eq!(
        selected,
        &json!({"harness":"claude-code", "state":"ready", "source":"thalamus",
        "path":entry, "version":"2.1.10", "label":"verified", "update_available":false})
    );

    fs::remove_file(&entry).unwrap();
    let foreign = rig.script(
        "foreign",
        &format!(
            "touch '{}'; echo '2.1.10 (Claude Code)'",
            rig.path("ran-foreign").display()
        ),
    );
    symlink(foreign, &entry).unwrap();
    let failed = &rig.rows(&config).await[0];
    assert_eq!(failed["source"], "thalamus");
    assert_eq!(failed["state"], "failed");
    assert!(
        failed["reason"]
            .as_str()
            .unwrap()
            .contains("not a real directory or regular file"),
        "{failed}"
    );
    assert!(!rig.path("ran-foreign").exists());

    let state = rig.path("harnesses/claude-code/.install-state.json");
    fs::write(&state, "broken JSON").unwrap();
    let failed = &rig.rows(&config).await[0];
    assert_eq!(failed["source"], "thalamus");
    assert_eq!(failed["state"], "failed");
    assert!(failed["reason"]
        .as_str()
        .unwrap()
        .contains(".install-state.json"));
    let broken = rig.script("bin/claude.exe", "echo '2.1.9 (Claude Code)'");
    let first = &rig.rows(&config).await[0];
    assert_eq!(
        first,
        &json!({"harness":"claude-code", "state":"needs_update", "source":"person",
        "path":broken, "version":"2.1.9", "label":"known_broken", "reason":"Exits while reading café", "update_available":true,
        "newer_version":"2.1.10","causes":[{"code":"program_has_fault","group":"update",
            "module":"thalamus-harness","values":{"program":{"id":"claude-code"},"version":"2.1.9"}}]})
    );
    let later = rig.script("later/claude.exe", "echo '2.1.400 (Claude Code)'");
    let ready = &rig.rows(&config).await[0];
    assert_eq!(
        ready,
        &json!({"harness":"claude-code", "state":"ready", "source":"person",
        "path":later, "version":"2.1.400", "label":"not_verified_yet", "update_available":false})
    );
    assert_eq!(fs::read_to_string(state).unwrap(), "broken JSON");
}

#[tokio::test]
async fn status_rows_probe_opencode_and_hosted_pi_in_private_homes() {
    let rig = Rig::new();
    let saved_home = rig.path("probe-home");
    let oc = rig.script(
        "opencode",
        &format!(
            "test \"$PWD\" = \"$HOME\" && test \"$HOME\" = \"$XDG_CONFIG_HOME\" && \
        test \"$OPENCODE_DISABLE_AUTOUPDATE\" = true && test \"$*\" = --version || exit 4; \
        printf '%s' \"$HOME\" > '{}'; echo 'opencode v2.5.1'",
            saved_home.display()
        ),
    );
    let node = rig.script("node/node", "exec /bin/sh \"$@\"");
    let pi = rig.script("pi", "test \"$HOME\" = \"$PI_CODING_AGENT_DIR\" && test \"$*\" = --version || exit 4; echo 1.10.0");
    let config = rig.config(json!({"format": 2,
        "opencode2": {"executable":oc, "plugin":rig.path("plugin")},
        "pi": {"hosted_heads": {"pi":pi, "node":rig.path("node")}}
    }));
    let [_, _, opencode, hosted] = rig.rows(&config).await;
    assert_eq!(
        opencode,
        json!({"harness":"opencode", "state":"ready", "source":"config",
        "path":oc, "version":"2.5.1", "label":"verified"})
    );
    assert_eq!(
        hosted,
        json!({"harness":"pi", "state":"ready", "source":"config",
        "path":pi, "version":"1.10.0", "label":"verified"})
    );
    let scratch = PathBuf::from(fs::read_to_string(saved_home).unwrap());
    assert!(!scratch.exists());
    assert!(!scratch.starts_with(rig.path("harnesses")));

    rig.script("opencode", "echo 'opencode v2.5.2'");
    rig.script("node/node", "echo 1.99.0");
    assert!(node.is_file());
    let [_, _, opencode, hosted] = rig.rows(&config).await;
    assert_eq!(opencode["version"], "2.5.2");
    assert_eq!(hosted["version"], "1.99.0");
    assert_eq!(opencode["label"], "not_verified_yet");
    assert_eq!(hosted["label"], "not_verified_yet");
}

pub(crate) async fn until(mut condition: impl FnMut() -> bool) {
    timeout(Duration::from_secs(5), async {
        while !condition() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition not reached");
}

#[tokio::test]
async fn status_rows_share_a_probe_and_recheck_the_list_after_it_finishes() {
    let broken = json!({"claude-code": {"default": "2.1.401", "versions": [
        {"version": "2.1.401", "label": "verified"},
        {"version": "2.1.400", "label": "known_broken", "reason": "test"},
    ]}});
    let rig = Rig::with_bundle(&decisions::signed_bundle(broken.clone()));
    let take = |seq, list| rig.reader.list.take(&decisions::signed_list(seq, list));
    let log = rig.path("runs");
    let release = rig.path("release");
    let executable = rig.script(
        "claude",
        &format!(
        "echo run >> '{}'; while [ ! -e '{}' ]; do sleep 0.01; done; echo '2.1.400 (Claude Code)'",
        log.display(), release.display()),
    );
    let config = rig
        .config(json!({"format": 2, "claude_code": {"executable":executable, "version":"2.1.10"}}));
    let read = tokio::join!(rig.rows(&config), rig.rows(&config), async {
        until(|| log.is_file()).await;
        take(2, decisions::listed("2.1.401", 1, json!({})));
        fs::write(release, "").unwrap();
    });
    for row in [&read.0[0], &read.1[0], &rig.rows(&config).await[0]] {
        assert_eq!(row["state"], "ready");
        assert_eq!(row["version"], "2.1.400");
        assert_eq!(row["label"], "not_verified_yet");
        assert!(row.get("update_available").is_none());
    }
    assert_eq!(fs::read_to_string(&log).unwrap(), "run\n");
    take(3, broken);
    assert_eq!(rig.rows(&config).await[0]["state"], "needs_update");
    assert_eq!(fs::read_to_string(log).unwrap(), "run\n");
}

#[tokio::test]
async fn status_rows_expire_probe_failures_but_invalidate_immediately_on_replacement() {
    let rig = Rig::new();
    let log = rig.path("runs");
    let executable = rig.script(
        "opencode",
        &format!("echo run >> '{}'; exit 3", log.display()),
    );
    let config = rig.config(
        json!({"format": 2, "opencode2": {"executable":executable, "plugin":rig.path("plugin")}}),
    );
    assert_eq!(rig.rows(&config).await[2]["state"], "failed");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(59)).await;
    assert_eq!(rig.rows(&config).await[2]["state"], "failed");
    assert_eq!(fs::read_to_string(&log).unwrap(), "run\n");
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::resume();
    assert_eq!(rig.rows(&config).await[2]["state"], "failed");
    assert_eq!(fs::read_to_string(log).unwrap(), "run\nrun\n");
    let replacement = rig.script("replacement", "echo 'opencode v2.5.1'");
    fs::rename(replacement, executable).unwrap();
    assert_eq!(rig.rows(&config).await[2]["state"], "ready");
}

#[tokio::test]
async fn status_rows_do_not_accept_a_version_from_a_file_replaced_during_its_probe() {
    let rig = Rig::new();
    let replacement = rig.script("replacement", "echo 'opencode v2.5.2'");
    let executable = rig.script(
        "opencode",
        &format!(
            "/bin/mv '{}' '{}' || exit 3; echo 'opencode v2.5.1'",
            replacement.display(),
            rig.path("opencode").display(),
        ),
    );
    let config = rig.config(
        json!({"format": 2, "opencode2": {"executable":executable, "plugin":rig.path("plugin")}}),
    );
    let first = &rig.rows(&config).await[2];
    assert_eq!(first["state"], "failed");
    assert!(
        first["reason"]
            .as_str()
            .unwrap()
            .contains("changed during the version probe"),
        "{first}"
    );
    assert!(first.get("version").is_none());
    let second = &rig.rows(&config).await[2];
    assert_eq!(second["state"], "ready");
    assert_eq!(second["version"], "2.5.2");
}

#[tokio::test]
async fn status_rows_overlay_real_job_counts_and_failures_without_losing_baseline() {
    let rig = Rig::new();
    let log = rig.path("runs");
    let executable = rig.script(
        "bin/claude.exe",
        &format!(
            "echo run >> '{}'; echo '2.1.9 (Claude Code)'",
            log.display()
        ),
    );
    let config = rig.config(json!({"format": 2}));
    let baseline = rig.rows(&config).await[0].clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let start = |url| {
        rig.reader
            .store
            .start_or_join(
                DiscoverableHarness::ClaudeCode,
                InstallTarget::from(&EligibleDefault {
                    version: "2.1.10",
                    artifact: &Artifact {
                        url,
                        kind: "tgz".into(),
                        entry: "package/claude".into(),
                        sha256: "1".repeat(64),
                        bytes: None,
                    },
                    sign_ins: None,
                }),
                rig.reader.list.clone(),
            )
            .unwrap();
    };
    start(format!(
        "http://{}/claude.tgz",
        listener.local_addr().unwrap()
    ));
    let mut transport = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap()
        .0;
    let mut request = Vec::new();
    timeout(Duration::from_secs(5), async {
        while !request.ends_with(b"\r\n\r\n") {
            request.push(transport.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
    let row = timeout(Duration::from_secs(1), rig.rows(&config))
        .await
        .unwrap()[0]
        .clone();
    assert_eq!(
        row,
        json!({"harness":"claude-code", "state":"installing", "source":"person",
        "path":executable, "version":"2.1.9", "label":"known_broken", "update_available":true, "newer_version":"2.1.10",
        "received_bytes":0})
    );

    transport
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nabc")
        .await
        .unwrap();
    let job = || {
        rig.reader
            .store
            .job_state(DiscoverableHarness::ClaudeCode)
            .unwrap()
    };
    until(|| {
        matches!(
            job(),
            Some(JobState::Running(DownloadProgress {
                received_bytes: 3,
                total_bytes: Some(8)
            }))
        )
    })
    .await;
    let row = &rig.rows(&config).await[0];
    assert_eq!(row["received_bytes"], 3);
    assert_eq!(row["total_bytes"], 8);
    drop(transport);
    until(|| matches!(job(), Some(JobState::Failed { .. }))).await;
    let failed = &rig.rows(&config).await[0];
    assert_eq!(failed["state"], "failed");
    assert_eq!(failed["received_bytes"], 3);
    assert_eq!(failed["total_bytes"], 8);
    assert!(failed["reason"]
        .as_str()
        .unwrap()
        .contains("cannot read artifact body"));
    assert_eq!(failed["source"], "person");
    assert_eq!(failed["label"], "known_broken");
    assert_eq!(fs::read_to_string(log).unwrap(), "run\n");

    rig.reader
        .store
        .clear_failure(DiscoverableHarness::ClaudeCode)
        .unwrap();
    assert_eq!(rig.rows(&config).await[0], baseline);
    start("http://example.invalid/claude.tgz".into());
    until(|| matches!(job(), Some(JobState::Failed { .. }))).await;
    let failed = &rig.rows(&config).await[0];
    assert_eq!(failed["received_bytes"], 0);
    assert!(failed.get("total_bytes").is_none());
    rig.reader
        .store
        .remove(DiscoverableHarness::ClaudeCode)
        .unwrap();
    assert_eq!(rig.rows(&config).await[0], baseline);
}

#[tokio::test]
async fn status_rows_overlay_antigravity_install_jobs() {
    let rig = Rig::new();
    let config = rig.config(json!({"format": 2}));
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let harness = DiscoverableHarness::Antigravity;
    rig.reader
        .store
        .start_or_join(
            harness,
            InstallTarget::from(&EligibleDefault {
                version: "1.5.29",
                artifact: &Artifact {
                    url: format!("http://{}/agy.tar.gz", server.local_addr().unwrap()),
                    kind: "tar.gz".into(),
                    entry: "antigravity".into(),
                    sha256: "2".repeat(64),
                    bytes: None,
                },
                sign_ins: None,
            }),
            rig.reader.list.clone(),
        )
        .unwrap();
    let (stream, _) = timeout(Duration::from_secs(5), server.accept())
        .await
        .unwrap()
        .unwrap();
    let rows = rig.rows(&config).await;
    assert_eq!(rows[0], not_installed("claude-code"));
    assert_eq!(
        rows[1],
        json!({"harness":"antigravity","state":"installing","received_bytes":0})
    );

    drop(stream);
    until(|| {
        matches!(
            rig.reader.store.job_state(harness).unwrap(),
            Some(JobState::Failed { .. })
        )
    })
    .await;
    let failed = &rig.rows(&config).await[1];
    assert_eq!(failed["state"], "failed");
    assert_eq!(failed["received_bytes"], 0);
    assert!(!failed["reason"].as_str().unwrap().is_empty());
}

/// `/home` is a link on some Linux systems, and a data folder may have been moved to
/// another disk: the way to it may lead through links.
#[tokio::test]
async fn a_data_folder_behind_a_link_is_read_like_any_other() {
    let temp = tempfile::tempdir().unwrap();
    let real = temp.path().canonicalize().unwrap().join("moved");
    let folder = real.join("thalamus-harness");
    fs::create_dir_all(&folder).unwrap();
    symlink(&real, temp.path().join("home")).unwrap();
    // What an earlier start of the module left there.
    fixture::boot(&folder, &fixture::active());

    let reader = StatusReader::stored(temp.path().join("home/thalamus-harness"));
    assert_eq!(reader.root, folder);
    assert!(reader
        .list
        .read(|state, trust, _| state.revalidate(trust).is_ok()));
    assert_eq!(
        reader
            .store
            .job_state(DiscoverableHarness::ClaudeCode)
            .unwrap(),
        None
    );
}

/// A person's program that only the PATH of their terminal leads to.
#[tokio::test]
async fn a_program_from_the_persons_terminal_is_found_and_stays_found() {
    let mut rig = Rig::searching(decisions::listed("2.1.10", 1, json!({})), &["bin"]);
    let claude = rig.script("versions/v24/bin/claude.exe", "echo '2.1.10 (Claude Code)'");
    let terminal = claude.parent().unwrap().canonicalize().unwrap();
    let shell = rig.script(
        "shell",
        &format!("export PATH='{}'\neval \"$4\"", terminal.display()),
    );
    let reader = Arc::get_mut(&mut rig.reader).unwrap();
    reader.login.shells = Some(vec![shell]);
    // With Windows's file names the usual folders of the computer that runs this test aren't
    // searched. Some of them have a Claude Code.
    reader.search.as_mut().unwrap().platform = SearchPlatform::Windows;

    // Without asking, as the doctor looks.
    assert!(!rig.reader.any_copy(DiscoverableHarness::ClaudeCode));
    let row = serde_json::to_value(rig.reader.read().await.unwrap()).unwrap();
    let row = &row["harnesses"][0];
    let claude = terminal.join("claude.exe");
    assert_eq!(row["path"], claude.to_str().unwrap(), "{row}");
    assert_eq!(
        (&row["state"], &row["source"]),
        (&json!("ready"), &json!("person"))
    );

    // After a restart a launch and the doctor find it, whatever a shell would say.
    rig.relist(2, decisions::listed("2.1.10", 1, json!({})));
    assert!(rig.reader.any_copy(DiscoverableHarness::ClaudeCode));
    let found = rig
        .reader
        .find(
            DiscoverableHarness::ClaudeCode,
            SelectionMode::Launch,
            |found| match found {
                Selection::Ready(copy) => Some(copy.path),
                _ => None,
            },
        )
        .await;
    assert_eq!(found, Some(claude));
}
