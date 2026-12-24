use std::{io::Cursor, path::Path, process::Command};

use ed25519_dalek::{Signer, SigningKey};
use flate2::{write::GzEncoder, Compression};
use tokio::net::TcpStream;

use super::*;

const CC: DiscoverableHarness = DiscoverableHarness::ClaudeCode;
const CLAUDE: &[u8] = br#"{"harness":"claude-code"}"#;
const AGY: &[u8] = br#"{"harness":"antigravity"}"#;
const STATE: &str = "harnesses/claude-code/.install-state.json";
const ENTRY: &str = "package/claude";
const DEFAULT: &str = "2.1.10";

async fn install(rig: &Rig, params: &[u8]) -> Result<Value, crate::runner::Refusal> {
    let dirs = [rig.path("bin"), rig.path("later")];
    rig.reader
        .install_with(params, &test_paths(&dirs))
        .await
        .map(|reply| json!({"result": super::bare(serde_json::to_value(reply.result).unwrap())}))
}

async fn remove(rig: &Rig, params: &[u8]) -> Result<Value, crate::runner::Refusal> {
    let dirs = [rig.path("bin"), rig.path("later")];
    rig.reader
        .remove_with(params, &test_paths(&dirs))
        .await
        .map(|reply| json!({"result": super::bare(serde_json::to_value(reply.result).unwrap())}))
}

fn test_paths(dirs: &[PathBuf]) -> SearchPaths<'_> {
    SearchPaths {
        platform: SearchPlatform::Windows,
        path_dirs: dirs,
        home: None,
        local_app_data: None,
    }
}

fn job(rig: &Rig) -> Option<JobState> {
    rig.reader.store.job_state(CC).unwrap()
}

fn selected(rig: &Rig) -> String {
    rig.reader
        .store
        .selected(CC, SelectionMode::Status)
        .unwrap()
        .unwrap()
        .version
}

fn inventory(rig: &Rig, version: &str, digest: &str) -> (PathBuf, Value) {
    let folder = format!("harnesses/claude-code/{version}");
    let entry = rig.script(
        &format!("{folder}/{ENTRY}"),
        &format!("echo '{version} (Claude Code)'"),
    );
    let bytes = fs::read(&entry).unwrap();
    let record = json!({
        "artifact":{"sha256":digest,"kind":"tgz","entry":ENTRY},
        "directory":fs::metadata(rig.path(&folder)).unwrap().ino(), "phase":"committed",
        "inventory":{ENTRY:{"size":bytes.len(),"sha256":format!("{:x}", Sha256::digest(&bytes))}},
    });
    (entry, record)
}

pub(super) fn seed(rig: &Rig, active: &str, rollback: Option<&str>) -> PathBuf {
    let (entry, record) = inventory(rig, active, &"1".repeat(64));
    let mut versions = json!({active:record});
    if let Some(rollback) = rollback {
        let (_, record) = inventory(rig, rollback, &"1".repeat(64));
        versions[rollback] = record;
    }
    fs::write(
        rig.path(STATE),
        json!({"selected":active,"rollback":rollback,"versions":versions}).to_string(),
    )
    .unwrap();
    entry
}

fn disk_state(rig: &Rig) -> Value {
    serde_json::from_slice(&fs::read(rig.path(STATE)).unwrap()).unwrap()
}

pub(super) fn signed_bundle(harnesses: Value) -> Vec<u8> {
    // Reuse the public RFC 8032 example signer already trusted by the list fixtures.
    let signer = SigningKey::from_bytes(b"\x4c\xcd\x08\x9b\x28\xff\x96\xda\x9d\xb6\xc3\x46\xec\x11\x4e\x0f\x5b\x8a\x31\x9f\x35\xab\xa6\x24\xda\x8c\xf6\xed\x4f\xb8\xa6\xfb");
    let document = json!({
        "format":"harness-versions/v1", "seq":1, "issued_at":fixture::now().to_string(),
        "valid_until":fixture::expired().to_string(), "harnesses":harnesses,
    })
    .to_string();
    let digest = Sha256::digest(&document);
    let sig = signer.sign(&[b"harness-versions/v1\0".as_slice(), &digest].concat());
    let signature: String = sig.to_bytes().iter().map(|b| format!("{b:02x}")).collect();
    serde_json::to_vec(
        &json!({"document":document,"key_id":"3d4017c3e843895a","signature":signature}),
    )
    .unwrap()
}

pub(crate) fn listed(version: &str, min_level: u32, artifacts: Value) -> Value {
    json!({"claude-code":{"default":version,"versions":[{
        "version":version,"label":"verified","min_level":min_level,"artifacts":artifacts
    }]}})
}

#[tokio::test]
async fn mutation_decoding_refuses_before_changing_job_or_install_state() {
    let rig = Rig::new();
    rig.config(json!({"format":2}));
    let entry = rig.selected("echo '2.1.10 (Claude Code)'");
    for (params, code) in [
        (b"{}".as_slice(), "invalid_params"),
        (br#"["claude-code"]"#, "invalid_params"),
        (br#"{"harness":null}"#, "invalid_params"),
        (
            br#"{"harness":"claude-code","unexpected":true}"#,
            "invalid_params",
        ),
        (br#"{"harness":"other"}"#, "invalid_params"),
        (br#"{"harness":"opencode"}"#, "unsupported_harness"),
        (br#"{"harness":"pi"}"#, "unsupported_harness"),
    ] {
        assert_eq!(rig.reader.install(params).await.unwrap_err().code, code);
        assert_eq!(rig.reader.check_remove(params).unwrap_err().code, code);
        assert_eq!(rig.reader.remove(params).await.unwrap_err().code, code);
    }
    assert!(entry.is_file());
    assert_eq!(job(&rig), None);
    assert_eq!(
        rig.reader
            .status(b"{}")
            .await
            .unwrap()
            .result
            .harnesses
            .len(),
        4
    );
    for malformed in [b"null".as_slice(), b"[]"] {
        assert_eq!(
            rig.reader.status(malformed).await.unwrap_err().code,
            "invalid_params"
        );
    }
}

#[tokio::test]
async fn mutation_install_refuses_all_unusable_explicit_paths_without_fallback() {
    let rig = Rig::new();
    let log = rig.path("personal-runs");
    rig.script(
        "bin/claude.exe",
        &format!(
            "echo unexpected >> '{}'; echo '2.1.10 (Claude Code)'",
            log.display()
        ),
    );
    let managed = rig.selected("echo '2.1.10 (Claude Code)'");
    let alias = rig.path("alias");
    symlink(managed, &alias).unwrap();
    let failed = rig.script("failed", "exit 4");
    let broken = rig.script("broken", "echo '2.1.9 (Claude Code)'");
    for (path, reason) in [
        (rig.path("missing"), "No such file"),
        (rig.path("bin"), "not a regular file"),
        (alias, "managed storage"),
        (failed, "exited unsuccessfully"),
        (broken, "Exits while reading café"),
    ] {
        let config =
            rig.config(json!({"format":2,"claude_code":{"executable":path,"version":"stale"}}));
        let refused = install(&rig, CLAUDE).await.unwrap_err();
        assert_eq!(refused.code, "harness_broken");
        assert!(refused.message.contains(reason), "{}", refused.message);
        assert_eq!(json!(refused.message), rig.rows(&config).await[0]["reason"]);
    }
    let good = rig.script("explicit", "echo '2.1.10 (Claude Code)'");
    let config =
        rig.config(json!({"format":2,"claude_code":{"executable":good,"version":"stale"}}));
    let row = &rig.rows(&config).await[0];
    assert_eq!(row["source"], "config");
    assert_eq!(install(&rig, CLAUDE).await.unwrap(), json!({"result":row}));
    assert!(!log.exists());
    assert_eq!(job(&rig), None);
}

#[tokio::test]
async fn mutation_antigravity_finds_the_personal_copy_when_disabled_but_honors_a_present_section() {
    let rig = Rig::new();
    let log = rig.path("personal-runs");
    let agy = rig.script(
        "bin/agy.exe",
        &format!("echo run >> '{}'; echo 1.5.29", log.display()),
    );
    let bytes = fs::read(&agy).unwrap();
    let config = rig.config(json!({"format":2})); // Antigravity's session setting defaults to false.
    let person = &rig.rows(&config).await[1];
    assert_eq!(person["source"], "person");
    assert_eq!(person["path"], json!(agy));
    assert_eq!(install(&rig, AGY).await.unwrap(), json!({"result":person}));
    assert_eq!(fs::read(&agy).unwrap(), bytes);
    assert_eq!(fs::read_to_string(&log).unwrap(), "run\n");
    rig.expired.store(true, Ordering::SeqCst);
    let unlabeled = &rig.rows(&config).await[1];
    assert_eq!(unlabeled["label"], "not_verified_yet");
    assert_eq!(
        install(&rig, AGY).await.unwrap(),
        json!({"result":unlabeled})
    );
    assert_eq!(fs::read(&agy).unwrap(), bytes);
    rig.expired.store(false, Ordering::SeqCst);

    let counted_path = rig.path("bin/agy.exe");
    fs::remove_file(&counted_path).unwrap();
    rig.script(
        "bin/agy.exe",
        &format!("echo wrong >> '{}'; echo 1.5.29", log.display()),
    );
    let explicit = rig.script("explicit-agy", "echo 1.5.30");
    let config =
        rig.config(json!({"format":2,"antigravity":{"executable":explicit,"version":"stale"}}));
    let configured = &rig.rows(&config).await[1];
    assert_eq!(configured["source"], "config");
    assert_eq!(configured["version"], "1.5.30");
    assert_eq!(
        install(&rig, AGY).await.unwrap(),
        json!({"result":configured})
    );
    fs::remove_file(&explicit).unwrap();
    assert_eq!(install(&rig, AGY).await.unwrap_err().code, "harness_broken");
    assert_eq!(fs::read_to_string(log).unwrap(), "run\n");
    assert_eq!(
        rig.reader
            .store
            .job_state(DiscoverableHarness::Antigravity)
            .unwrap(),
        None
    );
    assert!(!rig.path("harnesses").exists());
}

#[tokio::test]
async fn mutation_install_checks_damage_before_private_noop_but_after_personal_copy() {
    let rig = Rig::new();
    let config = rig.config(json!({"format":2}));
    let entry = seed(&rig, DEFAULT, Some("2.1.8"));
    let state = fs::read(rig.path(STATE)).unwrap();
    let rollback = rig.path("harnesses/claude-code/2.1.8/package/claude");
    fs::remove_file(&rollback).unwrap();
    symlink(&entry, &rollback).unwrap();
    assert_eq!(install(&rig, CLAUDE).await.unwrap_err().code, "unsafe_path");
    assert_eq!(remove(&rig, CLAUDE).await.unwrap_err().code, "unsafe_path");
    assert!(fs::symlink_metadata(rollback).unwrap().is_symlink());
    assert_eq!(rig.rows(&config).await[0]["state"], "ready");
    assert_eq!(selected(&rig), DEFAULT);

    fs::write(rig.path(STATE), "broken JSON").unwrap();
    assert_eq!(
        install(&rig, CLAUDE).await.unwrap_err().code,
        "install_state_damaged"
    );
    assert_eq!(
        remove(&rig, CLAUDE).await.unwrap_err().code,
        "install_state_damaged"
    );
    let copy = rig.script("bin/claude.exe", "echo '3.0 (Claude Code)'");
    let same_bytes = fs::read(&copy).unwrap();
    assert_eq!(
        install(&rig, CLAUDE).await.unwrap()["result"]["path"],
        json!(copy)
    );
    assert_eq!(fs::read(&copy).unwrap(), same_bytes);
    fs::remove_file(copy).unwrap();

    fs::write(rig.path(STATE), state).unwrap();
    fs::write(
        rig.path("harness-versions.high-water.json"),
        "not a watermark",
    )
    .unwrap();
    assert_eq!(
        install(&rig, CLAUDE).await.unwrap_err().code,
        "list_damaged"
    );
    let row = &rig.rows(&config).await[0];
    assert_eq!(row["state"], "ready");
    assert_eq!(row["label"], "not_verified_yet");
    assert_eq!(selected(&rig), DEFAULT);
    assert_eq!(job(&rig), None);
    assert_eq!(
        Command::new(entry).output().unwrap().stdout,
        b"2.1.10 (Claude Code)\n"
    );
}

#[tokio::test]
async fn mutation_install_keeps_a_usable_private_copy_until_a_new_default_is_needed() {
    let artifact = json!({"linux-x64":{"url":"http://example.invalid/claude.tgz","entry":ENTRY,
        "kind":"tgz","sha256":"1".repeat(64)}});
    let rig = Rig::with_bundle(&signed_bundle(listed("2.1.400", 1, artifact)));
    let config = rig.config(json!({"format":2}));
    for (installed, expired) in [
        ("2.1.400", false),
        ("2.01.0400", false),
        ("2.1.401", false),
        ("1.2-RC", true),
    ] {
        rig.expired.store(expired, Ordering::SeqCst);
        let entry = seed(&rig, installed, None);
        let bytes = fs::read(&entry).unwrap();
        let expected = &rig.rows(&config).await[0];
        assert_eq!(expected["state"], "ready");
        assert_eq!(expected["version"], installed);
        assert_eq!(
            install(&rig, CLAUDE).await.unwrap(),
            json!({"result":expected})
        );
        assert_eq!(selected(&rig), installed);
        assert_eq!(fs::read(entry).unwrap(), bytes);
        assert_eq!(job(&rig), None);
    }
}

#[tokio::test]
async fn mutation_install_refuses_each_ineligible_default_without_a_usable_copy() {
    let rig = Rig::new();
    rig.config(json!({"format":2}));
    rig.expired.store(true, Ordering::SeqCst);
    assert_eq!(install(&rig, CLAUDE).await.unwrap_err().code, "no_list");
    assert_eq!(job(&rig), None);
    for (harnesses, code) in [
        (listed("2", 1, json!({})), "unsupported_platform"),
        (listed("2", 2, json!({})), "update_required"),
        (
            json!({"pi":{"default":"1","versions":[{"version":"1","label":"verified"}]}}),
            "not_listed",
        ),
    ] {
        let rig = Rig::with_bundle(&signed_bundle(harnesses));
        rig.config(json!({"format":2}));
        assert_eq!(install(&rig, CLAUDE).await.unwrap_err().code, code);
        assert!(!rig.path("harnesses").exists());
        assert_eq!(job(&rig), None);
    }
}

pub(crate) async fn receive(listener: &TcpListener) -> TcpStream {
    timeout(Duration::from_secs(5), async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
        }
        assert!(
            request.starts_with(b"GET /claude.tgz HTTP/1.1\r\n"),
            "{request:?}"
        );
        stream
    })
    .await
    .unwrap()
}

pub(crate) async fn respond(mut stream: TcpStream, body: &[u8]) {
    stream
        .write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).as_bytes())
        .await
        .unwrap();
    stream.write_all(body).await.unwrap();
}

pub(crate) fn archive(version: &str) -> Vec<u8> {
    let temp = tempfile::tempdir().unwrap();
    let executable = temp.path().join("probe");
    let output = Command::new("cc")
        .arg(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/harness-install/native-version.c"),
        )
        .arg(format!("-DPROBE_OUTPUT=\"{version} (Claude Code)\""))
        .arg("-o")
        .arg(&executable)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let executable = fs::read(executable).unwrap();
    let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
    let mut header = tar::Header::new_ustar();
    header.set_mode(0o755);
    header.set_size(executable.len() as u64);
    header.set_cksum();
    tar.append_data(&mut header, ENTRY, Cursor::new(executable))
        .unwrap();
    tar.into_inner().unwrap().finish().unwrap()
}

#[tokio::test]
async fn mutation_install_joins_polls_retries_and_downloads_a_strictly_newer_default() {
    let (old, newer) = ("2.1.400", "2.1.401");
    let archive = archive(newer);
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/claude.tgz", server.local_addr().unwrap());
    let artifact = json!({"linux-x64":{"url":url,"entry":ENTRY,"kind":"tgz",
        "sha256":format!("{:x}", Sha256::digest(&archive))}});
    let rig = Rig::with_bundle(&signed_bundle(listed(newer, 1, artifact)));
    let config = rig.config(json!({"format":2}));
    let old_entry = seed(&rig, old, None);
    let old_bytes = fs::read(&old_entry).unwrap();
    let initial = install(&rig, CLAUDE).await.unwrap();
    assert_eq!(
        initial,
        json!({"result":{
            "harness":"claude-code", "state":"installing", "source":"thalamus", "path":old_entry,
            "version":old, "label":"not_verified_yet", "update_available":true, "received_bytes":0,
        }})
    );
    let pending = receive(&server).await;
    assert_eq!(install(&rig, CLAUDE).await.unwrap(), initial);
    // A running job joins even when a new explicit path would refuse a new install.
    rig.config(
        json!({"format":2,"claude_code":{"executable":rig.path("missing"),"version":"stale"}}),
    );
    let joined = install(&rig, CLAUDE).await.unwrap();
    assert_eq!(joined["result"]["state"], "installing");
    assert_eq!(joined["result"]["source"], "config");
    rig.config(json!({"format":2}));
    assert_eq!(rig.reader.check_remove(CLAUDE).unwrap_err().code, "busy");
    assert_eq!(remove(&rig, CLAUDE).await.unwrap_err().code, "busy");

    let mut damaged = archive.clone();
    damaged[0] ^= 1;
    respond(pending, &damaged).await;
    until(|| matches!(job(&rig), Some(JobState::Failed { .. }))).await;
    let failed = &rig.rows(&config).await[0];
    assert_eq!(failed["state"], "failed");
    assert!(
        failed["reason"].as_str().unwrap().contains("SHA-256"),
        "{failed}"
    );
    assert_eq!(failed["received_bytes"], archive.len());
    assert_eq!(selected(&rig), old);
    assert_eq!(
        rig.reader
            .install(br#"{"harness":"unknown"}"#)
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    assert_eq!(rig.rows(&config).await[0], *failed);
    rig.reader.check_remove(CLAUDE).unwrap();
    assert_eq!(rig.rows(&config).await[0], *failed);

    assert_eq!(install(&rig, CLAUDE).await.unwrap(), initial);
    respond(receive(&server).await, &archive).await;
    until(|| !matches!(job(&rig), Some(JobState::Running(_)))).await;
    assert_eq!(job(&rig), None);
    assert_eq!(selected(&rig), newer);
    assert_eq!(disk_state(&rig)["rollback"], old);
    assert_eq!(fs::read(old_entry).unwrap(), old_bytes);
    let ready = &rig.rows(&config).await[0];
    assert_eq!(ready["version"], newer);
    assert_eq!(ready["state"], "ready");
}

#[tokio::test]
async fn mutation_install_reselects_a_different_incomparable_default_and_preserves_rollback() {
    let rig = Rig::new();
    let config = rig.config(json!({"format":2}));
    let old = "1.2-RC";
    let entry = seed(&rig, old, Some(DEFAULT));
    let bytes = fs::read(&entry).unwrap();
    let target = rig.path(&format!("harnesses/claude-code/{DEFAULT}/{ENTRY}"));
    let target_inode = fs::metadata(&target).unwrap().ino();
    let initial = install(&rig, CLAUDE).await.unwrap();
    assert_eq!(initial["result"]["state"], "installing");
    assert_eq!(initial["result"]["update_available"], false);
    assert_eq!(initial["result"]["received_bytes"], 0);
    until(|| !matches!(job(&rig), Some(JobState::Running(_)))).await;
    assert_eq!(job(&rig), None);
    let ready = &rig.rows(&config).await[0];
    assert_eq!(ready["state"], "ready");
    assert_eq!(ready["path"], json!(target));
    assert_eq!(selected(&rig), DEFAULT);
    assert_eq!(disk_state(&rig)["rollback"], old);
    assert_eq!(fs::metadata(target).unwrap().ino(), target_inode);
    assert_eq!(fs::read(entry).unwrap(), bytes);
}

#[tokio::test]
async fn mutation_confirmed_noops_clear_a_prior_failure_without_starting_another_job() {
    let artifact = json!({"linux-x64":{"url":"http://example.invalid/claude.tgz","entry":ENTRY,
        "kind":"tgz","sha256":"1".repeat(64)}});
    let bundle = signed_bundle(listed(DEFAULT, 1, artifact));
    for next in ["config", "broken_config", "person", "thalamus", "remove"] {
        let rig = Rig::with_bundle(&bundle);
        let config = rig.config(json!({"format":2}));
        assert_eq!(
            install(&rig, CLAUDE).await.unwrap()["result"]["state"],
            "installing"
        );
        until(|| matches!(job(&rig), Some(JobState::Failed { .. }))).await;
        let failed = &rig.rows(&config).await[0];
        assert_eq!(failed["state"], "failed");
        assert_eq!(failed["received_bytes"], 0);
        assert!(failed.get("total_bytes").is_none());

        if next == "thalamus" {
            seed(&rig, DEFAULT, None);
        } else if next == "person" {
            rig.script("bin/claude.exe", "echo '3.0 (Claude Code)'");
        } else if next.ends_with("config") {
            let path = if next == "config" {
                rig.script("explicit", "echo '3.0 (Claude Code)'")
            } else {
                rig.path("missing")
            };
            rig.config(json!({"format":2,"claude_code":{"executable":path,"version":"stale"}}));
        }

        if next == "remove" {
            assert_eq!(
                remove(&rig, CLAUDE).await.unwrap()["result"]["state"],
                "not_installed"
            );
        } else if next == "broken_config" {
            assert_eq!(
                install(&rig, CLAUDE).await.unwrap_err().code,
                "harness_broken"
            );
        } else {
            assert_eq!(
                install(&rig, CLAUDE).await.unwrap()["result"]["source"],
                next
            );
        }
        assert_eq!(job(&rig), None, "failure not cleared after {next}");
    }
}

#[tokio::test]
async fn mutation_remove_rechecks_pins_and_deletes_only_recorded_versions() {
    let rig = Rig::new();
    rig.config(json!({"format":2}));
    let active = seed(&rig, DEFAULT, Some("2.1.8"));
    let rollback = rig.path("harnesses/claude-code/2.1.8/package/claude");
    let foreign = rig.script("harnesses/claude-code/foreign/foreign", "echo foreign");
    let other = rig.script("hosts/launch-record", "echo hosts");
    rig.reader.check_remove(CLAUDE).unwrap();
    let pinned = rig
        .reader
        .store
        .selected(CC, SelectionMode::Launch)
        .unwrap()
        .unwrap();
    assert_eq!(rig.reader.check_remove(CLAUDE).unwrap_err().code, "busy");
    assert_eq!(remove(&rig, CLAUDE).await.unwrap_err().code, "busy");
    assert!(active.is_file() && rollback.is_file());
    drop(pinned);

    let person = rig.script("bin/claude.exe", "echo '2.1.10 (Claude Code)'");
    let bytes = fs::read(&person).unwrap();
    let reply = remove(&rig, CLAUDE).await.unwrap();
    assert_eq!(reply["result"]["source"], "person");
    assert_eq!(reply["result"]["path"], json!(person));
    assert_eq!(remove(&rig, CLAUDE).await.unwrap(), reply);
    assert!(!active.exists() && !rollback.exists());
    assert!(foreign.is_file() && other.is_file());
    assert_eq!(fs::read(person).unwrap(), bytes);
}
