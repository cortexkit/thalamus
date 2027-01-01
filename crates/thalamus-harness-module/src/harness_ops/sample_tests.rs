use std::{collections::BTreeMap, fs, os::unix::fs::symlink, path::Path};

use tokio::io::AsyncWriteExt;

use super::*;
use crate::{
    harness_install::{download_tests::Registry, DownloadProgress, JobState},
    harness_ops::tests::{opencode as opencode_tests, until},
    harness_programs::Programs,
    harness_versions::HARNESS_LIST_LEVEL,
    opencode2::installed::own::SIGN_INS,
};

const VECTORS: &str = "test-vectors/thalamus-harness-install-v1.6";
const OUTPUT: &str = "THALAMUS_HARNESS_INSTALL_VECTOR_OUTPUT";
const STATUS: &str = "harness.status";
const INSTALL: &str = "harness.install";
const REMOVE: &str = "harness.remove";

#[derive(Default)]
pub(super) struct Capture(BTreeMap<String, String>);

impl Capture {
    pub(super) fn body(&mut self, case: &str, kind: &str, body: &Value) {
        let name = format!("{case}.{kind}.json");
        let bytes = serde_json::to_string_pretty(body).unwrap() + "\n";
        assert!(self.0.insert(name, bytes).is_none(), "duplicate {case}");
    }

    /// Compare with the pinned set `vectors`, or write a new one where `output` says.
    pub(super) fn finish(self, vectors: &str, output: &str) {
        if let Some(output) = std::env::var_os(output) {
            let output = Path::new(&output);
            // Write only to a new directory, never over a pinned sample set.
            fs::create_dir(output).unwrap();
            for (name, body) in self.0 {
                fs::write(output.join(name), body).unwrap();
            }
            return;
        }

        let pinned = Path::new(env!("CARGO_MANIFEST_DIR")).join(vectors);
        for (name, body) in &self.0 {
            let recorded = fs::read_to_string(pinned.join(name))
                .unwrap_or_else(|why| panic!("cannot read sample {name}: {why}"));
            assert_eq!(body, &recorded, "wire body changed for {name}");
        }
        for file in fs::read_dir(pinned).unwrap() {
            let name = file.unwrap().file_name().into_string().unwrap();
            if name.ends_with(".json") {
                assert!(self.0.contains_key(&name), "unrecorded sample {name}");
            }
        }
    }
}

enum Outcome<'a> {
    Query,
    Confirmed,
    Refusal(&'a str),
    ConfirmedRefusal(&'a str),
}

struct Recorder<'a> {
    _control: Control<'a>,
    wire: DuplexStream,
    rig: &'a Rig,
}

impl<'a> Recorder<'a> {
    async fn new(daemon: &'a Daemon, rig: &'a Rig) -> Self {
        let (_control, mut wire) = running(daemon, rig);
        bind(&mut wire, Principal::Direct).await;
        Self {
            _control,
            wire,
            rig,
        }
    }

    async fn record(
        &mut self,
        capture: &mut Capture,
        case: &str,
        method: &str,
        params: Value,
        outcome: Outcome<'_>,
    ) -> Value {
        call(&mut self.wire, CALL, method, params.clone()).await;
        if matches!(outcome, Outcome::Confirmed | Outcome::ConfirmedRefusal(_)) {
            let corr = question(&mut self.wire, method).await;
            approve(&mut self.wire, corr).await;
        }
        let mut reply = match outcome {
            Outcome::Query | Outcome::Confirmed => {
                let reply = answer(&mut self.wire, CALL, FrameType::Response).await;
                assert!(reply["result"].is_object(), "{case}: {reply}");
                reply
            }
            Outcome::Refusal(code) | Outcome::ConfirmedRefusal(code) => {
                let reply = answer(&mut self.wire, CALL, FrameType::Error).await;
                assert_eq!(reply["code"], code, "{case}: {reply}");
                assert!(reply["message"].as_str().is_some_and(|s| !s.is_empty()));
                reply
            }
        };

        let config = self.rig.path("config.json");
        let root = config.parent().unwrap();
        remap_paths(&mut reply, root.to_str().unwrap());
        remap_paths(&mut reply, root.canonicalize().unwrap().to_str().unwrap());
        capture.body(case, "params", &params);
        capture.body(case, "reply", &reply);
        reply
    }

    async fn status(&mut self, capture: &mut Capture, case: &str) -> Value {
        self.record(capture, case, STATUS, json!({}), Outcome::Query)
            .await
    }
}

pub(super) fn remap_paths(value: &mut Value, from: &str) {
    match value {
        Value::String(s) => *s = s.replace(from, "/fixture"),
        Value::Array(values) => values.iter_mut().for_each(|v| remap_paths(v, from)),
        Value::Object(map) => map.values_mut().for_each(|v| remap_paths(v, from)),
        _ => {}
    }
}

pub(super) fn list(url: &str) -> Value {
    let document: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/harness-versions/document.json"
    ))
    .unwrap();
    let mut harnesses = document["harnesses"].clone();
    let artifact = &mut harnesses["claude-code"]["versions"][0]["artifacts"]["linux-x64"];
    artifact["url"] = json!(url);
    artifact["bytes"] = json!(4);
    harnesses
}

fn loopback_list() -> Value {
    list("http://127.0.0.1/claude.tgz")
}

async fn record_explicit_paths(capture: &mut Capture, daemon: &Daemon) {
    let rig = Rig::for_wire_with_list(loopback_list());
    let mut wire = Recorder::new(daemon, &rig).await;
    let absent = wire.status(capture, "status-not-installed").await;
    let rows = absent["result"]["harnesses"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows.iter().all(|row| row["state"] == "not_installed"));
    assert_eq!(rows[0]["download_bytes"], 4);
    assert!(rows[1..]
        .iter()
        .all(|row| row.get("download_bytes").is_none()));
    let sign_ins: Vec<_> = rows.iter().map(|row| row["sign_ins"].clone()).collect();
    assert_eq!(
        json!(sign_ins),
        json!([["oauth:anthropic"], ["antigravity:google"], [], []])
    );

    let bad_probe = rig.script("explicit/bad-probe", "exit 4");
    let broken = rig.script("explicit/known-broken", "echo '2.1.9 (Claude Code)'");
    for (name, path, state) in [
        ("explicit-missing", rig.path("explicit/missing"), "failed"),
        ("explicit-not-a-file", rig.path("explicit"), "failed"),
        ("explicit-probe-failed", bad_probe, "failed"),
        ("explicit-known-broken", broken, "needs_update"),
    ] {
        rig.config(json!({"format": 2, "claude_code": {"executable":path, "version":"2.1.9"}}));
        let reply = wire.status(capture, name).await;
        let row = &reply["result"]["harnesses"][0];
        assert_eq!(row["state"], state, "{name}: {row}");
        assert_eq!(row["source"], "config");
        // A version the list calls broken did start, and isn't a failure.
        let code = (state == "failed").then_some("doesnt_start");
        assert_eq!(
            row.get("reason_code"),
            code.map(|code| json!(code)).as_ref()
        );
    }
    let refused = wire
        .record(
            capture,
            "refusal-harness-broken",
            INSTALL,
            claude(),
            Outcome::ConfirmedRefusal("harness_broken"),
        )
        .await;
    assert_eq!(refused["message"], "Stalls before the first reply");
}

async fn record_refusals(capture: &mut Capture, daemon: &Daemon) {
    let rig = Rig::for_wire_with_list(loopback_list());
    let mut wire = Recorder::new(daemon, &rig).await;
    wire.record(
        capture,
        "refusal-invalid-params",
        INSTALL,
        json!({"harness":"unknown"}),
        Outcome::Refusal("invalid_params"),
    )
    .await;

    let mut not_listed = loopback_list();
    not_listed.as_object_mut().unwrap().remove("claude-code");
    let mut update_required = loopback_list();
    let versions = update_required["claude-code"]["versions"].as_array_mut();
    for version in versions.unwrap() {
        version["min_level"] = json!(HARNESS_LIST_LEVEL + 1);
    }
    let mut unsupported_platform = loopback_list();
    unsupported_platform["claude-code"]["versions"][0]["artifacts"]
        .as_object_mut()
        .unwrap()
        .remove("linux-x64");
    for (harnesses, code) in [
        (not_listed, "not_listed"),
        (update_required, "update_required"),
        (unsupported_platform, "unsupported_platform"),
        (loopback_list(), "no_list"),
        (loopback_list(), "list_expired"),
        (loopback_list(), "clock_wrong"),
        (loopback_list(), "list_damaged"),
        (loopback_list(), "install_state_damaged"),
        (loopback_list(), "unsafe_path"),
    ] {
        let rig = match code {
            "no_list" => Rig::without_list(),
            _ => Rig::for_wire_with_list(harnesses),
        };
        match code {
            "list_expired" => rig.expire_list(),
            "clock_wrong" => rig.set_clock("2039-12-05T12:00:00Z".parse().unwrap()),
            "list_damaged" => {
                fs::write(rig.path("harness-versions.high-water.json"), "bad").unwrap()
            }
            "install_state_damaged" => {
                rig.seed_for_wire();
                fs::write(rig.path("harnesses/claude-code/.install-state.json"), "bad").unwrap();
            }
            "unsafe_path" => {
                let entry = rig.seed_for_wire();
                fs::remove_file(&entry).unwrap();
                symlink(rig.script("foreign/claude", "exit 4"), entry).unwrap();
            }
            _ => {}
        }
        let mut wire = Recorder::new(daemon, &rig).await;
        wire.record(
            capture,
            &format!("refusal-{}", code.replace('_', "-")),
            INSTALL,
            claude(),
            Outcome::ConfirmedRefusal(code),
        )
        .await;
        assert_eq!(rig.store().job_state(CLAUDE).unwrap(), None, "{code}");
    }
}

/// A second install of the same program while the first question waits for its answer.
async fn record_open_question(capture: &mut Capture, daemon: &Daemon) {
    let rig = Rig::for_wire_with_list(loopback_list());
    let mut wire = Recorder::new(daemon, &rig).await;
    call(&mut wire.wire, CALL + 1, INSTALL, claude()).await;
    question(&mut wire.wire, INSTALL).await;
    let refused = wire
        .record(
            capture,
            "refusal-already-asking",
            INSTALL,
            claude(),
            Outcome::Refusal("busy"),
        )
        .await;
    assert_eq!(refused["detail"]["reason"], "already_asking");
}

async fn record_download(capture: &mut Capture, daemon: &Daemon) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/claude.tgz", server.local_addr().unwrap());
    let rig = Rig::for_wire_with_list(list(&url));
    rig.script("bin/claude.exe", "echo '2.1.9 (Claude Code)'");
    let mut wire = Recorder::new(daemon, &rig).await;
    let initial = wire
        .record(
            capture,
            "download-start",
            INSTALL,
            claude(),
            Outcome::Confirmed,
        )
        .await;
    let mut pending = receive_download(&server).await;
    let before = wire.status(capture, "download-before-headers").await;
    assert_eq!(before["result"]["harnesses"][0], initial["result"]);
    let row = &initial["result"];
    assert_eq!(row["state"], "installing");
    assert_eq!(row["received_bytes"], 0);
    assert!(row.get("total_bytes").is_none());
    assert!(row.get("reason").is_none());

    let joined = wire
        .record(
            capture,
            "download-joined",
            INSTALL,
            claude(),
            Outcome::Confirmed,
        )
        .await;
    assert_eq!(joined, initial);

    pending
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nba")
        .await
        .unwrap();
    let job = || rig.store().job_state(CLAUDE).unwrap();
    until(|| {
        matches!(
            job(),
            Some(JobState::Running(DownloadProgress {
                total_bytes: Some(4),
                received_bytes: 2,
            }))
        )
    })
    .await;
    let progress = wire.status(capture, "download-in-progress").await;
    let row = &progress["result"]["harnesses"][0];
    assert_eq!(row["state"], "installing");
    assert_eq!(row["total_bytes"], 4);
    assert_eq!(row["received_bytes"], 2);

    // Complete the body with bytes that do not match the listed digest.
    pending.write_all(b"d!").await.unwrap();
    drop(pending);
    until(|| matches!(job(), Some(JobState::Failed { .. }))).await;
    let failed = wire.status(capture, "download-failed").await;
    let row = &failed["result"]["harnesses"][0];
    assert_eq!(row["state"], "failed");
    assert_eq!(row["received_bytes"], 4);
    assert_eq!(row["source"], "person");
    assert_eq!(row["label"], "known_broken");
    assert!(row["reason"].as_str().unwrap().contains("SHA-256"));
    assert_eq!(row["reason_code"], "checksum_mismatch");
    assert_eq!(wire.status(capture, "download-failed-poll").await, failed);

    let retry = wire
        .record(
            capture,
            "download-retry",
            INSTALL,
            claude(),
            Outcome::Confirmed,
        )
        .await;
    assert_eq!(retry, initial);
    let mut pending = receive_download(&server).await;
    pending
        .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
        .await
        .unwrap();
    drop(pending);
    until(|| matches!(job(), Some(JobState::Failed { .. }))).await;
    let early = wire
        .status(capture, "download-failed-before-transfer")
        .await;
    let row = &early["result"]["harnesses"][0];
    assert_eq!(row["state"], "failed");
    assert_eq!(row["received_bytes"], 0);
    assert!(row.get("total_bytes").is_none());
    assert!(row["reason"].as_str().unwrap().contains("503"));
    assert_eq!(row["reason_code"], "download_failed");

    wire.record(
        capture,
        "download-too-long-start",
        INSTALL,
        claude(),
        Outcome::Confirmed,
    )
    .await;
    let mut pending = receive_download(&server).await;
    pending
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n")
        .await
        .unwrap();
    until(|| matches!(job(), Some(JobState::Failed { .. }))).await;
    let long = wire.status(capture, "download-too-long").await;
    let row = &long["result"]["harnesses"][0];
    assert_eq!(row["reason_code"], "checksum_mismatch");
}

/// One failed row for each cause the cases above don't meet.
async fn record_failed_rows(capture: &mut Capture, daemon: &Daemon) {
    let rig = Rig::for_wire_with_list(loopback_list());
    let mut wire = Recorder::new(daemon, &rig).await;
    // A test can't fill the disk under a job, so the job ends with the error a download
    // onto a full device ended with.
    let full = crate::harness_install::download_tests::disk_full().await;
    rig.store().fail_job(CLAUDE, full);
    let failed = wire.status(capture, "failed-disk-full").await;
    assert_eq!(failed["result"]["harnesses"][0]["reason_code"], "disk_full");
    // Nor does it wait two minutes for a program that doesn't answer.
    let slow = crate::harness_install::InstallError::failed(
        crate::harness_install::FailureCause::TookTooLong,
        "--version did not finish within 120 seconds",
    );
    rig.store().fail_job(CLAUDE, slow);
    let failed = wire.status(capture, "failed-took-too-long").await;
    assert_eq!(
        failed["result"]["harnesses"][0]["reason_code"],
        "took_too_long"
    );

    for (case, code) in [
        ("failed-unsafe-path", "unsafe_path"),
        ("failed-internal", "internal"),
    ] {
        let rig = Rig::for_wire_with_list(loopback_list());
        let entry = rig.seed_for_wire();
        if code == "internal" {
            fs::write(rig.path("harnesses/claude-code/.install-state.json"), "bad").unwrap();
        } else {
            fs::remove_file(&entry).unwrap();
            symlink(rig.script("foreign/claude", "exit 4"), entry).unwrap();
        }
        let mut wire = Recorder::new(daemon, &rig).await;
        let failed = wire.status(capture, case).await;
        let row = &failed["result"]["harnesses"][0];
        assert_eq!(row["state"], "failed", "{row}");
        assert_eq!(row["reason_code"], code, "{row}");
    }
}

/// One failed row for each word of `connection`.
async fn record_connections(capture: &mut Capture, daemon: &Daemon) {
    use crate::{harness_install::download_tests::not_connected, runner::connection::Fault};

    // A real one: the server's certificate is signed by nobody.
    let server = crate::upstream_tls::tests::untrusted_server().await;
    let rig = Rig::for_wire_with_list(list(&format!("https://{server}/claude.tgz")));
    let mut wire = Recorder::new(daemon, &rig).await;
    wire.record(
        capture,
        "failed-tls-untrusted-start",
        INSTALL,
        claude(),
        Outcome::Confirmed,
    )
    .await;
    until(|| {
        matches!(
            rig.store().job_state(CLAUDE).unwrap(),
            Some(JobState::Failed { .. })
        )
    })
    .await;
    let row = async |wire: &mut Recorder<'_>, capture: &mut Capture, case: &str, word: &str| {
        let failed = wire.status(capture, case).await;
        let row = &failed["result"]["harnesses"][0];
        assert_eq!(row["reason_code"], "download_failed", "{row}");
        assert_eq!(row["connection"], word, "{row}");
    };
    row(&mut wire, capture, "failed-tls-untrusted", "tls_untrusted").await;

    // A proxy is set for a whole process, and these certificates need a clock or a name of their
    // own. So the job ends with the error that such a download ends with.
    let proxy = "The proxy http://proxy.example:3128 from the environment variables";
    for (case, words, fault) in [
        (
            "failed-tls-expired",
            "the server's certificate has expired or isn't valid yet".to_owned(),
            Fault::Expired,
        ),
        (
            "failed-tls-wrong-host",
            "the server's certificate belongs to another address".to_owned(),
            Fault::WrongHost,
        ),
        (
            "failed-proxy-unreachable",
            format!("{proxy} didn't answer."),
            Fault::ProxyUnreachable,
        ),
        (
            "failed-proxy-refused",
            format!("{proxy} refused the connection to this server (403)."),
            Fault::ProxyRefused,
        ),
        (
            "failed-proxy-wants-sign-in",
            format!("{proxy} wants a name and password."),
            Fault::ProxyWantsSignIn,
        ),
    ] {
        rig.store().fail_job(CLAUDE, not_connected(&words, fault));
        row(&mut wire, capture, case, fault.code()).await;
    }
}

/// A person's own Pi that can't be used: only `reason` says why.
async fn record_unusable_pi(capture: &mut Capture, daemon: &Daemon) {
    let rig = Rig::searching(loopback_list(), &["npm/bin"]);
    rig.npm_pi("npm", "1.11.0", "v24.1.0");
    let mut wire = Recorder::new(daemon, &rig).await;
    // No test can change the package at that very moment.
    rig.reader.store().fail(
        PI,
        "Pi was changed while CortexKit copied it, which an update does. Try again.",
    );
    let failed = wire.status(capture, "pi-changed-while-copied").await;
    let row = &failed["result"]["harnesses"][3];
    assert_eq!(row["state"], "failed");
    assert_eq!(row.get("reason_code"), None);

    let rig = Rig::searching(loopback_list(), &["npm/bin"]);
    rig.npm_pi("npm", "1.11.0", "v24.1.0");
    let package = rig.path(&format!(
        "npm/lib/node_modules/{}/package.json",
        crate::pi_program::find::PACKAGE
    ));
    let manifest = fs::read_to_string(&package).unwrap();
    // More than any Node that the computer of the test itself has.
    fs::write(&package, manifest.replace(">=22.19.0", ">=99.0.0")).unwrap();
    let mut wire = Recorder::new(daemon, &rig).await;
    let failed = wire.status(capture, "pi-needs-newer-node").await;
    let row = &failed["result"]["harnesses"][3];
    assert_eq!(row["state"], "failed", "{row}");
    assert_eq!(row.get("reason_code"), None);
}

async fn record_remove(capture: &mut Capture, daemon: &Daemon) {
    let rig = Rig::for_wire_with_list(loopback_list());
    let entry = rig.seed_for_wire();
    let rollback = rig.path("harnesses/claude-code/2.1.400/package/claude");
    rig.script("bin/agy.exe", "echo 1.5.29");
    rig.config(json!({"format": 2, "pi": {}}));
    let mut wire = Recorder::new(daemon, &rig).await;
    let ready = wire.status(capture, "status-ready").await;
    assert_eq!(ready["result"]["harnesses"][0]["state"], "ready");

    let pin = rig
        .store()
        .selected(CLAUDE, SelectionMode::Launch)
        .unwrap()
        .unwrap()
        .guard;
    assert!(pin.is_some());
    wire.record(
        capture,
        "refusal-busy",
        REMOVE,
        claude(),
        Outcome::Refusal("busy"),
    )
    .await;
    assert!(entry.is_file() && rollback.is_file());
    drop(pin);

    let removed = wire
        .record(
            capture,
            "remove-recorded",
            REMOVE,
            claude(),
            Outcome::Confirmed,
        )
        .await;
    assert_eq!(removed["result"]["state"], "not_installed");
    assert!(!entry.exists() && !rollback.exists());
    let empty = wire
        .record(
            capture,
            "remove-nothing-recorded",
            REMOVE,
            claude(),
            Outcome::Confirmed,
        )
        .await;
    assert_eq!(empty, removed);
}

const OPENCODE: DiscoverableHarness = DiscoverableHarness::OpenCode;

fn opencode() -> Value {
    json!({"harness":"opencode"})
}

/// The usual list with `entry` as its OpenCode. The sizes in it are round numbers, because
/// those of the test's own archives change with the compiler that builds them.
fn opencode_list(mut entry: Value) -> Value {
    entry["artifacts"]["linux-x64"]["bytes"] = json!(129_000_000);
    for plugin in entry["sign_ins"]["plugins"].as_array_mut().unwrap() {
        for package in plugin["packages"].as_array_mut().unwrap() {
            package["bytes"] = json!(2_000_000);
        }
    }
    let mut harnesses = loopback_list();
    harnesses["opencode"] = json!({"default": entry["version"], "versions": [entry]});
    harnesses
}

async fn opencode_ended(rig: &Rig) {
    until(|| {
        !matches!(
            rig.store().job_state(OPENCODE).unwrap(),
            Some(JobState::Running(_))
        )
    })
    .await;
}

async fn record_opencode_failure(capture: &mut Capture, daemon: &Daemon) {
    const FIRST: (&str, &str) = ("@cortexkit/opencode-anthropic-auth", "2.29.0");
    let npm = Registry::start().await;
    let mut entry = npm.opencode("2.6.7", "20261224-1");
    // No program at all, but one of the listed digest: the downloads come before the look
    // into them.
    let program = npm.put("@opencode/cli-linux-x64", "2.6.7", vec![0; 4096]);
    entry["artifacts"]["linux-x64"]["sha256"] = program["sha256"].clone();
    // Not the file that the list names.
    npm.put(FIRST.0, FIRST.1, vec![0; 512]);
    npm.hold(FIRST.0, FIRST.1, 100);
    let rig = Rig::for_wire_with_list(opencode_list(entry));
    let mut wire = Recorder::new(daemon, &rig).await;

    let before = wire.status(capture, "opencode-before").await;
    let row = &before["result"]["harnesses"][2];
    assert_eq!(row["state"], "not_installed");
    // Eight packages, each counted once although plugins share some.
    assert_eq!(row["download_bytes"], 145_000_000);
    let started = wire
        .record(
            capture,
            "opencode-install",
            INSTALL,
            opencode(),
            Outcome::Confirmed,
        )
        .await;
    assert_eq!(started["result"]["state"], "installing");
    assert_eq!(started["result"]["total_bytes"], 145_000_000);
    let received = || match rig.store().job_state(OPENCODE).unwrap() {
        Some(JobState::Running(progress)) => progress.received_bytes,
        other => panic!("not running: {other:?}"),
    };
    until(|| received() == 4196).await;
    let running = wire.status(capture, "opencode-in-progress").await;
    let row = &running["result"]["harnesses"][2];
    assert_eq!(row["state"], "installing");
    assert_eq!(row["received_bytes"], 4196);
    assert_eq!(row["total_bytes"], 145_000_000);
    npm.go_on();
    opencode_ended(&rig).await;
    let failed = wire.status(capture, "opencode-failed").await;
    let row = &failed["result"]["harnesses"][2];
    assert_eq!(row["state"], "failed");
    assert_eq!(row["reason_code"], "checksum_mismatch");
    assert_eq!(row["received_bytes"], 4096 + 512);
}

async fn record_opencode(capture: &mut Capture, daemon: &Daemon) {
    let npm = Registry::start().await;
    let first = npm.opencode("2.6.7", "20261224-1");
    let mut rig = Rig::for_wire_with_list(opencode_list(first));
    {
        let mut wire = Recorder::new(daemon, &rig).await;
        rig.reader
            .install(opencode().to_string().as_bytes())
            .await
            .unwrap();
        opencode_ended(&rig).await;
        let ready = wire.status(capture, "opencode-ready").await;
        let row = &ready["result"]["harnesses"][2];
        assert_eq!(row["state"], "ready", "{row}");
        assert_eq!(row["source"], "thalamus");
        assert_eq!(row["update_available"], false);
        let kept = wire
            .record(
                capture,
                "opencode-install-kept",
                INSTALL,
                opencode(),
                Outcome::Confirmed,
            )
            .await;
        assert_eq!(kept["result"], *row);
    }

    // The same program with newer sign-in plugins.
    rig.relist(2, opencode_list(npm.opencode("2.6.7", "20261225-1")));
    {
        let mut wire = Recorder::new(daemon, &rig).await;
        let old = wire.status(capture, "opencode-update-available").await;
        let row = &old["result"]["harnesses"][2];
        assert_eq!(
            (&row["state"], &row["version"]),
            (&json!("ready"), &json!("2.6.7"))
        );
        assert_eq!(row["update_available"], true);
        npm.hold("@opencode/cli-linux-x64", "2.6.7", 1);
        let updating = wire
            .record(
                capture,
                "opencode-update",
                INSTALL,
                opencode(),
                Outcome::Confirmed,
            )
            .await;
        assert_eq!(updating["result"]["state"], "installing");
        npm.go_on();
        opencode_ended(&rig).await;
        let removed = wire
            .record(
                capture,
                "opencode-remove",
                REMOVE,
                opencode(),
                Outcome::Confirmed,
            )
            .await;
        assert_eq!(removed["result"]["state"], "not_installed");
    }

    // A list that has gone on to a version that needs a newer build, and one that has expired.
    let mut unknown = opencode_list(npm.opencode("2.6.7", "20261226-1"));
    unknown["opencode"]["default"] = json!("99.0.0");
    unknown["opencode"]["versions"][0]["version"] = json!("99.0.0");
    unknown["opencode"]["versions"][0]["min_level"] =
        json!(crate::harness_versions::HARNESS_LIST_LEVEL + 1);
    let rig = Rig::for_wire_with_list(unknown);
    let mut wire = Recorder::new(daemon, &rig).await;
    wire.record(
        capture,
        "opencode-refusal-update-required",
        INSTALL,
        opencode(),
        Outcome::ConfirmedRefusal("update_required"),
    )
    .await;
    let rows = wire.status(capture, "opencode-too-new").await;
    assert_eq!(rows["result"]["harnesses"][2]["can_install"], false);
    assert_eq!(rows["result"]["harnesses"][0]["can_install"], true);
    rig.expire_list();
    let empty = Rig::without_list();
    let mut without = Recorder::new(daemon, &empty).await;
    for (wire, case) in [
        (&mut wire, "status-list-expired"),
        (&mut without, "status-no-list"),
    ] {
        let rows = wire.status(capture, case).await;
        let rows = rows["result"]["harnesses"].as_array().unwrap();
        assert!(rows.iter().all(|row| row["can_install"] == false));
    }
}

/// The person has an OpenCode 2, which CortexKit doesn't use until it's asked to, and then an
/// OpenCode 1 alone.
async fn record_own_opencode(capture: &mut Capture, daemon: &Daemon) {
    const FIRST: (&str, &str) = ("@cortexkit/opencode-anthropic-auth", "2.29.0");
    let npm = Registry::start().await;
    let list = opencode_list(npm.opencode("2.6.7", "20261224-1"));
    let rig = Rig::for_wire_with_list(list.clone());
    opencode_tests::own(&rig, "opencode", "2.6.7");
    let opencode_row = |reply: &Value| reply["result"]["harnesses"][2].clone();
    {
        let mut wire = Recorder::new(daemon, &rig).await;
        let found = opencode_row(&wire.status(capture, "opencode-own-found").await);
        assert_eq!(found["state"], "not_installed");
        assert_eq!(found["source"], "person");
        assert_eq!(found["can_install"], true);
        // The eight packages of the plugins, without a program.
        assert_eq!(found["download_bytes"], 16_000_000);

        npm.hold(FIRST.0, FIRST.1, 100);
        let started = wire
            .record(
                capture,
                "opencode-own-install",
                INSTALL,
                opencode(),
                Outcome::Confirmed,
            )
            .await;
        assert_eq!(started["result"]["state"], "installing");
        let received = || match rig.store().job_state(SIGN_INS).unwrap() {
            Some(JobState::Running(progress)) => progress.received_bytes,
            other => panic!("not running: {other:?}"),
        };
        until(|| received() == 100).await;
        let running = opencode_row(&wire.status(capture, "opencode-own-installing").await);
        assert_eq!(running["state"], "installing");
        assert_eq!(running["received_bytes"], 100);
        npm.go_on();
        until(|| {
            !matches!(
                rig.store().job_state(SIGN_INS).unwrap(),
                Some(JobState::Running(_))
            )
        })
        .await;
        let ready = opencode_row(&wire.status(capture, "opencode-own-ready").await);
        assert_eq!(ready["state"], "ready", "{ready}");
        assert_eq!(ready["source"], "person");
        let removed = wire
            .record(
                capture,
                "opencode-own-remove",
                REMOVE,
                opencode(),
                Outcome::Confirmed,
            )
            .await;
        assert_eq!(removed["result"], found);
    }

    let rig = Rig::for_wire_with_list(list);
    opencode_tests::own(&rig, "opencode", "1.19.5");
    let mut wire = Recorder::new(daemon, &rig).await;
    let old = opencode_row(&wire.status(capture, "opencode-1-only").await);
    assert_eq!(old["state"], "needs_update");
}

/// The computer has only an OpenCode 1. An import from OpenCode goes on once CortexKit has
/// installed its own OpenCode 2, so its refusal is the one that an app offers an install for.
async fn record_import_with_opencode_1(capture: &mut Capture) {
    use crate::runner::{import::app, program_refusal::NoProgram, stand_in::fixture_for};

    let status: Value = serde_json::from_str(&capture.0["opencode-1-only.reply.json"]).unwrap();
    let row = &status["result"]["harnesses"][2];
    assert_eq!(row["can_install"], true);
    // The runner that answers the import finds the program of that status.
    let missing = NoProgram::Outdated(row["reason"].as_str().unwrap().to_owned());
    let f = fixture_for("opencode2");
    f.runner.set_harness_move_root(f._dir.path().to_owned());
    *f.host.program.lock().unwrap() = Some(Some(missing));
    let params = json!({"request_key":"prepare-example", "import_id":"import-example",
        "source":{"harness":"opencode2","session":"ses_0a11b22c3ffeExample000001"},
        "tag_floor":0});
    let body = json!({"method":app::PREPARE, "params":params});
    let request = app::decode(&serde_json::to_vec(&body).unwrap()).unwrap();
    let refused = app::serve(&f.runner, request, false).await.unwrap_err();
    assert_eq!(refused.code, "harness_not_installed");
    capture.body("opencode-1-only-import", "params", &params);
    capture.body("opencode-1-only-import", "reply", &json!(refused));
}

const PI: DiscoverableHarness = DiscoverableHarness::Pi;

fn pi() -> Value {
    json!({"harness":"pi"})
}

/// The usual list with `set` as Pi's sign-in plugins.
fn pi_list(set: &Value) -> Value {
    let mut harnesses = loopback_list();
    harnesses["pi"] = json!({"default": "1.11.0", "sign_ins": [set],
        "versions": [{"version": "1.11.0", "label": "verified"}]});
    harnesses
}

/// `set` with round sizes, which don't change with the program that packs the test's files.
fn round(mut set: Value) -> Value {
    for plugin in set["plugins"].as_array_mut().unwrap() {
        for package in plugin["packages"].as_array_mut().unwrap() {
            package["bytes"] = json!(2_000_000);
        }
    }
    set
}

async fn record_pi_failure(capture: &mut Capture, daemon: &Daemon) {
    const FIRST: (&str, &str) = ("@cortexkit/pi-anthropic-auth", "2.29.0-1");
    let npm = Registry::start().await;
    let set = round(npm.pi_sign_ins("1", "*"));
    // Not the file that the list names.
    npm.put(FIRST.0, FIRST.1, vec![0; 512]);
    npm.hold(FIRST.0, FIRST.1, 100);
    {
        // Searches with the file names of Windows, so that a Pi of the computer that runs the
        // test isn't found.
        let rig = Rig::for_wire_with_list(pi_list(&set));
        let mut wire = Recorder::new(daemon, &rig).await;
        let refused = wire
            .record(
                capture,
                "refusal-harness-not-installed",
                INSTALL,
                pi(),
                Outcome::ConfirmedRefusal("harness_not_installed"),
            )
            .await;
        assert!(refused["message"].as_str().unwrap().contains("npm install"));
    }

    let rig = Rig::searching(pi_list(&set), &["npm/bin"]);
    let _programs = Programs::new(rig.reader.clone());
    let mut wire = Recorder::new(daemon, &rig).await;
    rig.npm_pi("npm", "1.11.0", "v24.1.0");
    let found = wire.status(capture, "pi-found").await;
    let row = &found["result"]["harnesses"][3];
    assert_eq!(
        (&row["state"], &row["source"], &row["version"]),
        (&json!("not_installed"), &json!("person"), &json!("1.11.0"))
    );
    assert_eq!(row["can_install"], true);
    assert_eq!(row["download_bytes"], 16_000_000);
    let started = wire
        .record(capture, "pi-install", INSTALL, pi(), Outcome::Confirmed)
        .await;
    assert_eq!(started["result"]["state"], "installing");
    assert_eq!(started["result"]["total_bytes"], 16_000_000);
    until(|| {
        matches!(
            rig.store().job_state(PI).unwrap(),
            Some(JobState::Running(progress)) if progress.received_bytes == 100
        )
    })
    .await;
    let running = wire.status(capture, "pi-in-progress").await;
    let row = &running["result"]["harnesses"][3];
    assert_eq!(row["state"], "installing");
    assert_eq!(row["received_bytes"], 100);
    npm.go_on();
    until(|| {
        matches!(
            rig.store().job_state(PI).unwrap(),
            Some(JobState::Failed { .. })
        )
    })
    .await;
    let failed = wire.status(capture, "pi-failed").await;
    let row = &failed["result"]["harnesses"][3];
    assert_eq!(
        (&row["state"], &row["reason_code"]),
        (&json!("failed"), &json!("checksum_mismatch"))
    );
}

async fn record_pi(capture: &mut Capture, daemon: &Daemon) {
    let npm = Registry::start().await;
    let set = npm.pi_sign_ins("1", "*");
    let mut rig = Rig::searching(pi_list(&set), &["npm/bin"]);
    let theirs = rig.npm_pi("npm", "1.11.0", "v24.1.0");
    {
        let programs = Programs::new(rig.reader.clone());
        let started = programs.pi.launch(&Default::default()).await;
        assert!(started.is_ok(), "{:?}", rig.store().job_state(PI));
    }
    rig.relist(2, pi_list(&round(set)));
    let _programs = Programs::new(rig.reader.clone());
    let mut wire = Recorder::new(daemon, &rig).await;
    let ready = wire.status(capture, "pi-ready").await;
    let row = &ready["result"]["harnesses"][3];
    assert_eq!(
        (&row["state"], &row["source"]),
        (&json!("ready"), &json!("person"))
    );
    let kept = wire
        .record(
            capture,
            "pi-install-kept",
            INSTALL,
            pi(),
            Outcome::Confirmed,
        )
        .await;
    assert_eq!(kept["result"], *row);
    let removed = wire
        .record(capture, "pi-remove", REMOVE, pi(), Outcome::Confirmed)
        .await;
    assert_eq!(removed["result"]["state"], "not_installed");
    assert_eq!(removed["result"]["version"], "1.11.0");
    assert!(theirs.exists(), "the person's own stays");

    let rig = Rig::searching(loopback_list(), &["npm/bin"]);
    rig.npm_pi("npm", "1.5.2", "v24.1.0");
    let mut wire = Recorder::new(daemon, &rig).await;
    let old = wire.status(capture, "pi-too-old").await;
    let row = &old["result"]["harnesses"][3];
    assert_eq!(row["state"], "needs_update");
    assert_eq!(
        row["reason"],
        "Pi 1.5.2 is too old for CortexKit. It needs Pi 1.6.0 or newer."
    );
}

// One function above for each program and outcome. Another program adds its own, with cases
// that start with its name, and a section to the set's README.
#[tokio::test]
async fn harness_management_install_vectors_match_recorded_wire_bodies() {
    crate::runner::causes::without_causes_for_test(record_install_vectors()).await;
}

async fn record_install_vectors() {
    let daemon = Daemon::new();
    let mut capture = Capture::default();
    record_explicit_paths(&mut capture, &daemon).await;
    record_refusals(&mut capture, &daemon).await;
    record_open_question(&mut capture, &daemon).await;
    record_download(&mut capture, &daemon).await;
    record_failed_rows(&mut capture, &daemon).await;
    record_connections(&mut capture, &daemon).await;
    record_remove(&mut capture, &daemon).await;
    record_opencode_failure(&mut capture, &daemon).await;
    record_opencode(&mut capture, &daemon).await;
    record_own_opencode(&mut capture, &daemon).await;
    record_import_with_opencode_1(&mut capture).await;
    record_pi_failure(&mut capture, &daemon).await;
    record_pi(&mut capture, &daemon).await;
    record_unusable_pi(&mut capture, &daemon).await;
    capture.finish(VECTORS, OUTPUT);
}
