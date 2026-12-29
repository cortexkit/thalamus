use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, Write},
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    process::Command,
    time::Duration,
};

use cortexkit_trust::TrustRoot;
use ed25519_dalek::{Signer, SigningKey};
use flate2::{write::GzEncoder, Compression};
use jiff::Timestamp;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tar::{EntryType, Header};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
    time,
};

use super::*;
use crate::{
    harness_discovery::SelectionMode,
    harness_versions::{Artifact, ListState, Trust},
};

const CC: Harness = Harness::ClaudeCode;
const AG: Harness = Harness::Antigravity;
const ENTRY: &str = "package/claude";
const OLD_EXECUTABLE: &[u8] = b"#!/bin/sh\nif [ \"$1\" = --version ]; then echo '1 (Claude Code)'; else printf 'working version one'; fi\n";
const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/harness-install"
);

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn target(version: &str, url: String, kind: &str, entry: &str, bytes: &[u8]) -> InstallTarget {
    InstallTarget::from(&EligibleDefault {
        version,
        artifact: &Artifact {
            url,
            kind: kind.into(),
            entry: entry.into(),
            sha256: sha256(bytes),
            bytes: None,
        },
        sign_ins: None,
    })
}

struct Rig {
    temp: tempfile::TempDir,
    store: InstallStore,
}

impl Rig {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        fs::create_dir(root.join("hosts")).unwrap();
        fs::write(root.join("hosts/launch-record"), b"unrelated host identity").unwrap();
        let store = InstallStore::new(root);
        Self { temp, store }
    }

    fn begin(&self, harness: Harness, target: InstallTarget) -> Result<InstallJob> {
        self.store.begin(harness, target)
    }

    fn old_selection(&self) {
        self.select_old(OLD_EXECUTABLE);
    }

    fn select_old(&self, executable: &[u8]) {
        let old = target("1", String::new(), "tgz", ENTRY, b"old");
        let mut job = self.begin(CC, old.clone()).unwrap();
        let package = job.create_stage().unwrap().join("package");
        fs::create_dir(&package).unwrap();
        let binary = package.join("claude");
        thalamus_harness::test_support::write_executable(&binary, executable).unwrap();
        job.record_placement(|| Ok(old.clone())).unwrap();
        job.publish_placement().unwrap();
        job.commit("1", OutgoingSelection::None, || Ok(old))
            .unwrap();
    }

    fn assert_unchanged(&self) {
        let copy = self
            .store
            .selected(CC, SelectionMode::Launch)
            .unwrap()
            .unwrap();
        assert_eq!(copy.version, "1");
        let output = Command::new(self.store.layout(CC).child(&copy.version).join(copy.entry))
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"working version one");
        assert_eq!(self.store.layout(CC).read().unwrap().versions.len(), 1);
        for harness in [CC, AG] {
            let layout = self.store.layout(harness);
            assert!(!layout.child("2").exists());
            let mut names: Vec<_> = layout
                .names()
                .unwrap()
                .into_iter()
                .map(|name| name.into_string().unwrap())
                .collect();
            names.sort();
            if harness == CC {
                assert_eq!(names, [".install-state.json", "1"]);
            } else {
                assert!(names.is_empty(), "unexpected files: {names:?}");
            }
        }
        assert_eq!(
            fs::read(self.temp.path().join("hosts/launch-record")).unwrap(),
            b"unrelated host identity"
        );
    }
}

fn fail<T>(outcome: Result<T>, reason: &str) {
    let Err(error) = outcome else {
        panic!("expected a failure containing {reason:?}")
    };
    assert!(
        error.reason.contains(reason),
        "expected {reason:?}, got {error}"
    );
}

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

async fn request(server: TcpListener) -> (TcpStream, String) {
    let (mut client, _) = server.accept().await.unwrap();
    let head = request_head(&mut client).await;
    (client, head)
}

async fn request_head(client: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        assert!(bytes.len() < 8192);
        bytes.push(client.read_u8().await.unwrap());
    }
    String::from_utf8(bytes).unwrap()
}

async fn serve(body: Vec<u8>) -> (String, tokio::task::JoinHandle<String>) {
    let server = listener().await;
    let url = format!(
        "http://{}/a%2fb?encoded=%2B&x=3",
        server.local_addr().unwrap()
    );
    let worker = tokio::spawn(async move {
        let (mut socket, seen) = request(server).await;
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
        socket.write_all(head.as_bytes()).await.unwrap();
        socket.write_all(&body).await.unwrap();
        seen
    });
    (url, worker)
}

fn tar_member(output: &mut Vec<u8>, name: &str, kind: EntryType, bytes: &[u8]) {
    let mut header = Header::new_ustar();
    // The test writer can make headers that the library's path writer would reject.
    header.as_mut_bytes()[..name.len()].copy_from_slice(name.as_bytes());
    header.set_mode(0o755);
    header.set_size(bytes.len() as u64);
    header.set_entry_type(kind);
    header.set_cksum();
    output.extend_from_slice(header.as_bytes());
    output.extend_from_slice(bytes);
    output.resize(output.len().next_multiple_of(512), 0);
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(bytes).unwrap();
    gzip.finish().unwrap()
}

fn tar_end(mut tar: Vec<u8>) -> Vec<u8> {
    tar.resize(tar.len() + 1024, 0);
    gzip(&tar)
}

fn tar_file(name: &str, bytes: &[u8]) -> Vec<u8> {
    let mut tar = Vec::new();
    tar_member(&mut tar, name, EntryType::Regular, bytes);
    tar_end(tar)
}

fn header(platform: ArtifactPlatform) -> Vec<u8> {
    use ArtifactPlatform::*;
    let mut bytes = vec![0_u8; 128];
    match platform {
        LinuxX64 | LinuxArm64 => {
            bytes[..7].copy_from_slice(b"\x7fELF\x02\x01\x01");
            bytes[16] = 2;
            bytes[18] = if platform == LinuxX64 { 62 } else { 183 };
            bytes[20] = 1;
            bytes[52] = 64;
        }
        DarwinArm64 => {
            bytes[..8].copy_from_slice(b"\xcf\xfa\xed\xfe\x0c\x00\x00\x01");
            bytes[12] = 2;
        }
        DarwinX64 => {
            bytes[..8].copy_from_slice(b"\xcf\xfa\xed\xfe\x07\x00\x00\x01");
            bytes[12] = 2;
        }
        Win32X64 | Win32Arm64 => {
            bytes[..2].copy_from_slice(b"MZ");
            bytes[60] = 64;
            bytes[64..68].copy_from_slice(b"PE\0\0");
            bytes[68..70].copy_from_slice(if platform == Win32X64 {
                &[0x64, 0x86]
            } else {
                &[0x64, 0xaa]
            });
            bytes[84] = 2;
            bytes[86] = 2;
            bytes[88..90].copy_from_slice(&[0x0b, 0x02]);
        }
    }
    bytes
}

#[derive(Deserialize)]
struct Case {
    harness: String,
    platform: String,
    kind: String,
    entry: String,
}

impl Case {
    fn platform(&self) -> ArtifactPlatform {
        use ArtifactPlatform::*;
        [
            LinuxX64,
            LinuxArm64,
            DarwinArm64,
            DarwinX64,
            Win32X64,
            Win32Arm64,
        ]
        .into_iter()
        .find(|p| p.as_str() == self.platform)
        .unwrap()
    }

    fn harness(&self) -> Harness {
        [CC, AG]
            .into_iter()
            .find(|h| crate::harness_versions::Harness::from(*h).as_str() == self.harness)
            .unwrap()
    }
}

// Reuse the public RFC 8032 examples already used by the list-reader tests; these only
// sign the synthetic loopback fixtures, so the real reader verifies the exact test list.
fn fixture_signer() -> SigningKey {
    SigningKey::from_bytes(b"\x4c\xcd\x08\x9b\x28\xff\x96\xda\x9d\xb6\xc3\x46\xec\x11\x4e\x0f\x5b\x8a\x31\x9f\x35\xab\xa6\x24\xda\x8c\xf6\xed\x4f\xb8\xa6\xfb")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn signed(document: Value, domain: &[u8], key_id: &str, key: &SigningKey) -> Vec<u8> {
    let document = document.to_string();
    let bytes = [domain, &Sha256::digest(&document)].concat();
    serde_json::to_vec(&json!({"document":document, "key_id":key_id, "signature":hex(&key.sign(&bytes).to_bytes())})).unwrap()
}

const ISSUED: &str = "2040-01-01T00:00:00Z";
const EXPIRES: &str = "2040-01-02T00:00:00Z";
/// Nothing is installed from the list any more.
const TOO_OLD: &str = "2040-04-01T00:00:00Z";

fn fixture_trust(state: &str) -> Trust {
    let root = SigningKey::from_bytes(b"\x9d\x61\xb1\x9d\xef\xfd\x5a\x60\xba\x84\x4a\xf4\x92\xec\x2c\xc4\x44\x49\xc5\x69\x7b\x32\x69\x19\x70\x3b\xac\x03\x1c\xae\x7f\x60");
    let keys = signed(
        json!({
            "format":"cortexkit-keys/v1", "seq":1, "issued_at":ISSUED,
            "keys":[{"purpose":"harness-versions", "key_id":"3d4017c3e843895a", "state":state,
                "public_key":hex(fixture_signer().verifying_key().as_bytes())}]
        }),
        b"cortexkit-keys/v1\0",
        "fixture-root",
        &root,
    );
    let keys = cortexkit_trust::verify(
        &keys,
        &TrustRoot {
            key_id: "fixture-root".into(),
            public_key: root.verifying_key(),
        },
    )
    .unwrap();
    Trust::Fleet(Box::new(keys))
}

fn signed_list(seq: u64, harnesses: Value) -> Vec<u8> {
    signed(
        json!({"format":"harness-versions/v1", "seq":seq, "issued_at":ISSUED,
            "valid_until":EXPIRES, "harnesses":harnesses}),
        b"harness-versions/v1\0",
        "3d4017c3e843895a",
        &fixture_signer(),
    )
}

fn sealed_list(bodies: &BTreeMap<String, BTreeMap<String, Value>>) -> (Timestamp, Trust, Vec<u8>) {
    let harnesses = bodies.iter().map(|(harness, artifacts)| {
        (harness.clone(), json!({"default":"2", "versions":[{"version":"2", "label":"verified", "artifacts":artifacts}]}))
    }).collect();
    (
        ISSUED.parse().unwrap(),
        fixture_trust("active"),
        signed_list(1, Value::Object(harnesses)),
    )
}

#[path = "commit_tests.rs"]
mod commit_tests;

#[tokio::test]
async fn artifact_staging_signed_archives_and_bare_files_cover_each_platform() {
    let rig = Rig::new();
    let cases: Vec<Case> = serde_json::from_slice(include_bytes!(
        "../../tests/fixtures/harness-install/platform-artifacts.json"
    ))
    .unwrap();
    assert_eq!(cases.len(), 12);
    let mut listed = BTreeMap::<String, BTreeMap<String, Value>>::new();
    let mut digests = BTreeSet::new();
    let mut pending = Vec::new();
    for case in cases {
        let raw = header(case.platform());
        let body = if case.kind == "file" {
            raw.clone()
        } else {
            tar_file(&case.entry, &raw)
        };
        let digest = sha256(&body);
        assert!(digests.insert(digest.clone()));
        let (url, worker) = serve(body.clone()).await;
        listed.entry(case.harness.clone()).or_default().insert(
            case.platform.clone(),
            json!({
                "url":url, "kind":case.kind, "entry":case.entry, "sha256":digest,
            }),
        );
        pending.push((case, raw, body.len() as u64, worker));
    }
    let (now, trust, bytes) = sealed_list(&listed);
    let list = ListState::open(rig.temp.path(), Some(&trust), now, Some(&bytes));
    for (case, raw, length, worker) in pending {
        let harness = case.harness();
        let eligible = list
            .eligible_default(harness.into(), &case.platform, Some(&trust), now)
            .unwrap();
        let target = InstallTarget::from(&eligible);
        // These are architecture headers, not runnable images. Exercise the same
        // staging pipeline, stopping before the production native-only probe.
        let mut progress = Vec::new();
        let mut job = rig
            .begin(harness, target.clone())
            .unwrap()
            .download_for(case.platform(), |p| progress.push(p))
            .await
            .unwrap();
        assert!(worker
            .await
            .unwrap()
            .starts_with("GET /a%2fb?encoded=%2B&x=3 HTTP/1.1\r\n"));
        assert_eq!(progress.first(), Some(&DownloadProgress::default()));
        assert_eq!(
            progress[1],
            DownloadProgress {
                received_bytes: 0,
                total_bytes: Some(length)
            }
        );
        assert_eq!(progress.last().unwrap().received_bytes, length);
        assert_eq!(fs::read(job.staged_entry().unwrap()).unwrap(), raw);
        job.clear_scratch();
        job.record_placement(|| Ok(target.clone())).unwrap();
        let state = serde_json::to_value(rig.store.layout(harness).read().unwrap()).unwrap();
        let inventory = state["versions"]["2"]["inventory"].as_object().unwrap();
        assert_eq!(inventory.len(), 1);
        assert_eq!(inventory[&case.entry]["sha256"], sha256(&raw));
        job.publish_placement().unwrap();
        assert_eq!(
            fs::read(rig.store.layout(harness).child("2").join(&case.entry)).unwrap(),
            raw
        );
        job.abort().unwrap();
    }
}

#[test]
fn macos_artifact_headers_reject_the_other_cpu() {
    use ArtifactPlatform::{DarwinArm64, DarwinX64};
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("executable");
    for (actual, wrong) in [(DarwinX64, DarwinArm64), (DarwinArm64, DarwinX64)] {
        fs::write(&path, header(actual)).unwrap();
        actual.check_entry(&path).unwrap();
        fail(
            wrong.check_entry(&path),
            &format!("executable header does not match {}", wrong.as_str()),
        );
    }
}

#[tokio::test]
async fn artifact_staging_refuses_tampering_before_unpacking() {
    let rig = Rig::new();
    rig.old_selection();
    let platform = ArtifactPlatform::LinuxX64;
    let original = tar_file(ENTRY, &header(platform));
    let mut tampered = original.clone();
    tampered[0] ^= 1;
    let length = tampered.len() as u64;
    let (url, worker) = serve(tampered).await;
    let mut last = DownloadProgress::default();
    let job = rig
        .begin(CC, target("2", url, "tgz", ENTRY, &original))
        .unwrap();
    fail(job.download_for(platform, |p| last = p).await, "SHA-256");
    worker.await.unwrap();
    assert_eq!(last.received_bytes, length);
    rig.assert_unchanged();
}

#[tokio::test]
async fn artifact_staging_refuses_zip_and_wrong_elf_or_pe_headers() {
    let rig = Rig::new();
    rig.old_selection();
    let platform = ArtifactPlatform::LinuxX64;
    for (harness, platform, kind, entry, bytes) in [
        (
            CC,
            ArtifactPlatform::LinuxArm64,
            "tgz",
            ENTRY,
            tar_file(ENTRY, &header(platform)),
        ),
        (
            AG,
            ArtifactPlatform::Win32Arm64,
            "file",
            "cli_windows_arm64.exe",
            header(ArtifactPlatform::Win32X64),
        ),
    ] {
        let (url, worker) = serve(bytes.clone()).await;
        let job = rig
            .begin(harness, target("2", url, kind, entry, &bytes))
            .unwrap();
        fail(
            job.download_for(platform, |_| ()).await,
            "header does not match",
        );
        worker.await.unwrap();
        rig.assert_unchanged();
    }
    let zip = rig
        .begin(
            CC,
            target("2", "http://127.0.0.1/unused".into(), "zip", ENTRY, b"zip"),
        )
        .unwrap();
    fail(zip.download_for(platform, |_| ()).await, "kind or entry");
    rig.assert_unchanged();
}

fn pax_path(name: &str) -> Vec<u8> {
    let field = format!(" path={name}\n");
    let mut length = 1 + field.len();
    while length != length.to_string().len() + field.len() {
        length = length.to_string().len() + field.len();
    }
    format!("{length}{field}").into_bytes()
}

#[tokio::test]
async fn artifact_staging_accepts_one_entry_pax_and_implicit_then_explicit_directories() {
    let rig = Rig::new();
    let mut tar = Vec::new();
    let entry = header(ArtifactPlatform::LinuxX64);
    tar_member(
        &mut tar,
        "PaxHeader",
        EntryType::XHeader,
        &pax_path("./package/claude"),
    );
    tar_member(&mut tar, "placeholder", EntryType::Regular, &entry);
    tar_member(&mut tar, "./package/", EntryType::Directory, &[]);
    let bytes = tar_end(tar);
    let (url, worker) = serve(bytes.clone()).await;
    let job = rig
        .begin(CC, target("2", url, "tgz", ENTRY, &bytes))
        .unwrap()
        .download_for(ArtifactPlatform::LinuxX64, |_| ())
        .await
        .unwrap();
    assert_eq!(fs::read(job.staged_entry().unwrap()).unwrap(), entry);
    job.abort().unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn artifact_staging_rejects_archive_entries_that_are_unsafe_or_incomplete() {
    let rig = Rig::new();
    rig.old_selection();
    let platform = ArtifactPlatform::LinuxX64;
    let executable = header(platform);
    let mut valid = Vec::new();
    tar_member(&mut valid, ENTRY, EntryType::Regular, &executable);
    let mut cases = Vec::new();
    for kind in [
        EntryType::Symlink,
        EntryType::Link,
        EntryType::Fifo,
        EntryType::Char,
        EntryType::Block,
        EntryType::XGlobalHeader,
        EntryType::GNULongName,
        EntryType::GNUSparse,
    ] {
        let mut tar = valid.clone();
        tar_member(&mut tar, "another", kind, &[]);
        cases.push((tar_end(tar), "disallowed tar entry type"));
    }
    for (name, reason) in [
        (ENTRY, "duplicate"),
        ("./package/claude", "duplicate"),
        ("Package/claude", "colliding"),
        ("../escape", "not a safe relative"),
        ("/escape", "not a safe relative"),
        ("package\\escape", "not a safe relative"),
        ("package/CON.txt", "not a portable path"),
    ] {
        let mut tar = valid.clone();
        tar_member(&mut tar, name, EntryType::Regular, b"not allowed");
        cases.push((tar_end(tar), reason));
    }
    let mut pax = valid.clone();
    tar_member(
        &mut pax,
        "PaxHeader",
        EntryType::XHeader,
        &pax_path("../escape"),
    );
    tar_member(&mut pax, "placeholder", EntryType::Regular, b"not allowed");
    cases.push((tar_end(pax), "not a safe relative"));
    cases.push((
        tar_file("package/license", b"no binary"),
        "missing expected tar entry",
    ));
    cases.push((gzip(&valid), "invalid artifact archive"));
    let mut corrupt = tar_end(valid.clone());
    let checksum = corrupt.len() - 8;
    corrupt[checksum] ^= 1;
    cases.push((corrupt, "invalid artifact archive"));
    valid.resize(valid.len() + 1024, 0);
    valid.extend_from_slice(b"hidden trailing data");
    cases.push((gzip(&valid), "unexpected data after end of tar"));
    for (bytes, reason) in cases {
        let (url, worker) = serve(bytes.clone()).await;
        let job = rig
            .begin(CC, target("2", url, "tgz", ENTRY, &bytes))
            .unwrap();
        fail(job.download_for(platform, |_| ()).await, reason);
        worker.await.unwrap();
        rig.assert_unchanged();
        assert!(!rig.temp.path().join("escape").exists());
    }
}

#[test]
fn artifact_staging_interrupted_extraction_cleans_a_partially_written_tree() {
    let rig = Rig::new();
    rig.old_selection();
    let target = target("2", String::new(), "tgz", ENTRY, b"unused");
    let mut job = rig.begin(CC, target.clone()).unwrap();
    let root = job.create_stage().unwrap().to_path_buf();
    let mut tar = Vec::new();
    tar_member(
        &mut tar,
        ENTRY,
        EntryType::Regular,
        &header(ArtifactPlatform::LinuxX64),
    );
    tar_member(
        &mut tar,
        "package/license",
        EntryType::Regular,
        b"second file",
    );
    let tar = tar_end(tar);
    let result = archive::extract(io::Cursor::new(tar), &root, &target.artifact, || {
        if root.join(ENTRY).exists() {
            Err(InstallError::new(
                ErrorCode::InstallFailed,
                "injected interruption",
            ))
        } else {
            Ok(())
        }
    });
    fail(result, "injected interruption");
    assert!(root.join(ENTRY).exists());
    job.abort().unwrap();
    assert!(!root.exists());
    rig.assert_unchanged();
}

/// Supplies an archive in two chunks and runs `between` before handing over the second one.
struct Interrupted<F> {
    chunks: [io::Cursor<Vec<u8>>; 2],
    between: Option<F>,
}

impl<F: FnOnce()> io::Read for Interrupted<F> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let count = io::Read::read(&mut self.chunks[0], output)?;
        if count > 0 {
            return Ok(count);
        }
        if let Some(between) = self.between.take() {
            between();
        }
        io::Read::read(&mut self.chunks[1], output)
    }
}

impl<F> io::Seek for Interrupted<F> {
    fn seek(&mut self, _: io::SeekFrom) -> io::Result<u64> {
        Err(io::Error::other(
            "a tar archive is read once, from its start",
        ))
    }
}

#[test]
fn artifact_staging_never_extracts_into_a_replaced_staging_folder() {
    let rig = Rig::new();
    rig.old_selection();
    let mut job = rig
        .begin(CC, target("2", String::new(), "tgz", ENTRY, b"unused"))
        .unwrap();
    let stage = job.create_stage().unwrap().to_path_buf();
    let moved = rig.temp.path().join("moved");

    let platform = ArtifactPlatform::LinuxX64;
    let mut first = Vec::new();
    tar_member(&mut first, ENTRY, EntryType::Regular, &header(platform));
    let mut second = Vec::new();
    tar_member(&mut second, "package/license", EntryType::Regular, b"text");
    // Each entry is a gzip stream of its own, so the reader asks for the second one only
    // after the first file is on disk.
    let source = Interrupted {
        chunks: [gzip(&first), tar_end(second)].map(io::Cursor::new),
        between: Some(|| {
            assert!(stage.join(ENTRY).is_file());
            fs::rename(&stage, &moved).unwrap();
            // The parent of the second entry exists here too, so only the check of the
            // folder's identity can prevent the write.
            fs::create_dir_all(stage.join("package")).unwrap();
        }),
    };
    fail(
        job.unpack(Some(source), Vec::new(), platform),
        "different identity",
    );
    drop(job);

    assert!(moved.join(ENTRY).is_file());
    let mut left = fs::read_dir(&stage).unwrap();
    assert_eq!(left.next().unwrap().unwrap().file_name(), "package");
    assert!(left.next().is_none());
    let mut package = fs::read_dir(stage.join("package")).unwrap();
    assert!(package.next().is_none(), "wrote into the replacement");
}

#[tokio::test]
async fn artifact_staging_refuses_symlinked_parents_and_a_swap_during_download() {
    use std::os::unix::fs::symlink;

    for suffix in ["harnesses", "harnesses/claude-code"] {
        let rig = Rig::new();
        let outside = tempfile::tempdir().unwrap();
        let path = rig.temp.path().join(suffix);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        symlink(outside.path(), path).unwrap();
        fail(
            rig.begin(
                CC,
                target(
                    "2",
                    "http://127.0.0.1/unused".into(),
                    "tgz",
                    ENTRY,
                    b"unused",
                ),
            ),
            "not a real directory",
        );
        assert!(fs::read_dir(outside.path()).unwrap().next().is_none());
    }

    let rig = Rig::new();
    rig.old_selection();
    let outside = tempfile::tempdir().unwrap();
    let platform = ArtifactPlatform::LinuxX64;
    let bytes = tar_file(ENTRY, &header(platform));
    let server = listener().await;
    let url = url(server.local_addr().unwrap());
    let job = rig
        .begin(CC, target("2", url, "tgz", ENTRY, &bytes))
        .unwrap();
    let pending = tokio::spawn(job.download_for(platform, |_| ()));
    let (mut client, _) = request(server).await;
    let harness = rig.temp.path().join("harnesses/claude-code");
    let saved = rig.temp.path().join("saved");
    fs::rename(&harness, &saved).unwrap();
    symlink(outside.path(), &harness).unwrap();
    client
        .write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", bytes.len()).as_bytes())
        .await
        .unwrap();
    client.write_all(&bytes).await.unwrap();
    fail(pending.await.unwrap(), "not a real directory");
    assert!(fs::read_dir(outside.path()).unwrap().next().is_none());
    assert_eq!(
        fs::read(saved.join("1/package/claude")).unwrap(),
        OLD_EXECUTABLE
    );
    assert_eq!(
        fs::read(rig.temp.path().join("hosts/launch-record")).unwrap(),
        b"unrelated host identity"
    );
}

fn url(address: SocketAddr) -> String {
    format!("http://{address}/artifact")
}

async fn stalled(
    rig: &Rig,
) -> (
    TcpStream,
    watch::Receiver<DownloadProgress>,
    tokio::task::JoinHandle<Result<InstallJob>>,
) {
    let server = listener().await;
    let artifact = target(
        "2",
        url(server.local_addr().unwrap()),
        "tgz",
        ENTRY,
        b"never complete",
    );
    let job = rig.begin(CC, artifact).unwrap();
    let (writer, progress) = watch::channel(DownloadProgress::default());
    let pending = tokio::spawn(job.download_for(ArtifactPlatform::LinuxX64, move |p| {
        writer.send_replace(p);
    }));
    let (socket, _) = request(server).await;
    (socket, progress, pending)
}

struct ClockGuard(tokio::task::JoinHandle<()>);

impl ClockGuard {
    fn new() -> Self {
        // Keep the paused clock from auto-advancing while localhost I/O is pending.
        Self(tokio::spawn(async {
            loop {
                tokio::task::yield_now().await;
            }
        }))
    }
}

impl Drop for ClockGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn artifact_staging_header_deadline_keeps_progress_at_zero_and_cleans_up() {
    let _clock = ClockGuard::new();
    let rig = Rig::new();
    rig.old_selection();

    let (mut socket, mut progress, pending) = stalled(&rig).await;
    time::advance(Duration::from_secs(299)).await;
    socket
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n")
        .await
        .unwrap();
    progress
        .wait_for(|p| p.total_bytes == Some(100))
        .await
        .expect("headers within five minutes must still be accepted");
    assert_eq!(progress.borrow().received_bytes, 0);
    drop(socket);
    fail(pending.await.unwrap(), "cannot read artifact body");
    rig.assert_unchanged();

    let (_socket, progress, pending) = stalled(&rig).await;
    assert_eq!(*progress.borrow(), DownloadProgress::default());
    time::advance(Duration::from_secs(299)).await;
    assert!(!pending.is_finished());
    fail(rig.store.remove(CC), "install state is in use");
    time::advance(Duration::from_millis(1001)).await;
    fail(
        pending.await.unwrap(),
        "headers did not arrive within 5 minutes",
    );
    assert_eq!(*progress.borrow(), DownloadProgress::default());
    rig.assert_unchanged();
}

#[tokio::test(start_paused = true)]
async fn artifact_staging_idle_deadline_reports_last_bytes_without_a_length() {
    let _clock = ClockGuard::new();
    let rig = Rig::new();
    rig.old_selection();
    let (mut socket, mut progress, pending) = stalled(&rig).await;
    socket
        .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n")
        .await
        .unwrap();
    progress.wait_for(|p| p.received_bytes == 3).await.unwrap();
    assert_eq!(progress.borrow().total_bytes, None);
    time::advance(Duration::from_secs(59)).await;
    socket.write_all(b"2\r\nde\r\n").await.unwrap();
    progress.wait_for(|p| p.received_bytes == 5).await.unwrap();
    time::advance(Duration::from_secs(59)).await;
    assert!(!pending.is_finished());
    time::advance(Duration::from_millis(1001)).await;
    fail(pending.await.unwrap(), "no bytes for 60 seconds");
    assert_eq!(
        *progress.borrow(),
        DownloadProgress {
            received_bytes: 5,
            total_bytes: None
        }
    );
    rig.assert_unchanged();
}

#[tokio::test(start_paused = true)]
async fn artifact_staging_total_deadline_wins_even_with_periodic_body_bytes() {
    let _clock = ClockGuard::new();
    let rig = Rig::new();
    rig.old_selection();
    let (mut socket, mut progress, pending) = stalled(&rig).await;
    socket
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 200\r\n\r\na")
        .await
        .unwrap();
    progress.wait_for(|p| p.received_bytes == 1).await.unwrap();
    for expected in 2..=144 {
        time::advance(Duration::from_secs(50)).await;
        socket.write_all(b"b").await.unwrap();
        progress
            .wait_for(|p| p.received_bytes == expected)
            .await
            .unwrap();
    }
    time::advance(Duration::from_secs(49)).await;
    assert!(!pending.is_finished());
    time::advance(Duration::from_millis(1001)).await;
    fail(pending.await.unwrap(), "did not complete within 2 hours");
    assert_eq!(
        *progress.borrow(),
        DownloadProgress {
            received_bytes: 144,
            total_bytes: Some(200)
        }
    );
    rig.assert_unchanged();
}

#[tokio::test]
async fn artifact_staging_refuses_nonliteral_hosts_before_any_transfer() {
    let rig = Rig::new();
    rig.old_selection();
    let platform = ArtifactPlatform::LinuxX64;
    for host in [
        "localhost",
        "127.0.0.2",
        "127.1",
        "2130706433",
        "[::ffff:127.0.0.1]",
        "external.invalid",
    ] {
        let job = rig
            .begin(
                CC,
                target(
                    "2",
                    format!("http://{host}/archive"),
                    "tgz",
                    ENTRY,
                    b"unused",
                ),
            )
            .unwrap();
        let mut progress = Vec::new();
        fail(
            job.download_for(platform, |p| progress.push(p)).await,
            "not its publisher's",
        );
        assert_eq!(progress, [DownloadProgress::default()]);
        rig.assert_unchanged();
    }
    assert!(download::loopback_uri("http://[::1]:8068/b%2fc?").is_ok());
    assert!(download::loopback_uri("http://user@127.0.0.1:42/admin").is_err());
}

#[test]
fn artifact_staging_redirects_do_not_contact_a_target_or_environment_proxy() {
    const CHILD: &str = "THALAMUS_ARTIFACT_PROXY_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(check_redirects());
        return;
    }
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let proxy_url = url(proxy.local_addr().unwrap());
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args([
        "--exact",
        concat!(
            "harness_install::job::staging_tests::",
            "artifact_staging_redirects_do_not_contact_a_target_or_environment_proxy"
        ),
    ]);
    command
        .env(CHILD, "1")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy");
    for env in [
        "http_proxy",
        "HTTP_PROXY",
        "https_proxy",
        "HTTPS_PROXY",
        "all_proxy",
        "ALL_PROXY",
    ] {
        command.env(env, &proxy_url);
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "child did not run the test"
    );
    assert!(matches!(proxy.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock));
}

async fn check_redirects() {
    let rig = Rig::new();
    rig.old_selection();
    let destination = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    destination.set_nonblocking(true).unwrap();
    let port = destination.local_addr().unwrap().port();
    for host in ["127.0.0.1", "localhost"] {
        let redirect = listener().await;
        let job = rig
            .begin(
                CC,
                target(
                    "2",
                    url(redirect.local_addr().unwrap()),
                    "tgz",
                    ENTRY,
                    b"unused",
                ),
            )
            .unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = request(redirect).await;
            socket.write_all(format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{host}:{port}/other\r\nContent-Length: 0\r\n\r\n").as_bytes()).await.unwrap();
        });
        let mut progress = Vec::new();
        fail(
            job.download_for(ArtifactPlatform::LinuxX64, |p| progress.push(p))
                .await,
            "redirected: 307",
        );
        assert_eq!(progress, [DownloadProgress::default()]);
        server.await.unwrap();
        rig.assert_unchanged();
    }
    assert!(
        matches!(destination.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock)
    );
}

fn native_fixture(folder: &Path, stdout: &str) -> Vec<u8> {
    let executable = folder.join("native-version");
    let output = Command::new("cc")
        .arg(format!("-DPROBE_OUTPUT=\"{stdout}\""))
        .arg(Path::new(FIXTURES).join("native-version.c"))
        .arg("-o")
        .arg(&executable)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    fs::read(executable).unwrap()
}

#[tokio::test]
async fn artifact_staging_native_probes_both_harnesses_and_refuses_a_version_mismatch() {
    let rig = Rig::new();
    let fixture = tempfile::tempdir().unwrap();
    rig.old_selection();
    let bytes = tar_file(ENTRY, &native_fixture(fixture.path(), "2.0 (Claude Code)"));
    let (url, worker) = serve(bytes.clone()).await;
    let job = rig
        .begin(CC, target("2", url, "tgz", ENTRY, &bytes))
        .unwrap();
    fail(
        job.download_and_stage(|_| ()).await,
        "reported \"2.0\", expected \"2\"",
    );
    worker.await.unwrap();
    rig.assert_unchanged();

    for (harness, kind, entry, version, stdout) in [
        (CC, "tgz", ENTRY, "2", "2 (Claude Code)"),
        (AG, "tar.gz", "antigravity", "1.5.29", "1.5.29"),
    ] {
        let bytes = tar_file(entry, &native_fixture(fixture.path(), stdout));
        let (url, worker) = serve(bytes.clone()).await;
        let target = target(version, url, kind, entry, &bytes);
        let mut job = rig
            .begin(harness, target.clone())
            .unwrap()
            .download_and_stage(|_| ())
            .await
            .unwrap();
        assert!(job.scratch.is_none());
        job.record_placement(|| Ok(target.clone())).unwrap();
        job.publish_placement().unwrap();
        let outgoing = if harness == CC {
            OutgoingSelection::Usable("1")
        } else {
            OutgoingSelection::None
        };
        job.commit(version, outgoing, || Ok(target)).unwrap();
        assert_eq!(
            rig.store
                .selected(harness, SelectionMode::Status)
                .unwrap()
                .unwrap()
                .version,
            version
        );
        worker.await.unwrap();
    }
}

/// A zip of `members`: each one's name, Unix mode and bytes.
fn zip_file(members: &[(&str, u32, &[u8])]) -> Vec<u8> {
    let mut zip = zip::ZipWriter::new(io::Cursor::new(Vec::new()));
    for &(name, mode, bytes) in members {
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated)
            .unix_permissions(mode);
        match name.strip_suffix('/') {
            Some(folder) => zip.add_directory(folder, options).unwrap(),
            None if mode & 0o170_000 == 0o120_000 => {
                let to = std::str::from_utf8(bytes).unwrap();
                zip.add_symlink(name, to, options).unwrap();
            }
            None => {
                zip.start_file(name, options).unwrap();
                zip.write_all(bytes).unwrap();
            }
        }
    }
    zip.finish().unwrap().into_inner()
}

/// Google's own release for Windows is a zip with the bare program in it.
#[tokio::test]
async fn a_windows_agent_is_staged_from_its_zip() {
    const PROGRAM: &str = "antigravity.exe";
    let rig = Rig::new();
    rig.old_selection();
    for platform in [ArtifactPlatform::Win32X64, ArtifactPlatform::Win32Arm64] {
        let program = header(platform);
        let body = zip_file(&[
            (PROGRAM, 0o600, &program),
            ("docs/", 0o755, b""),
            ("docs/LICENSE", 0o644, b"license"),
        ]);
        let (url, worker) = serve(body.clone()).await;
        let job = rig
            .begin(AG, target("2", url, "zip", PROGRAM, &body))
            .unwrap()
            .download_for(platform, |_| ())
            .await
            .unwrap();
        worker.await.unwrap();
        assert_eq!(fs::read(job.staged_entry().unwrap()).unwrap(), program);
        let stage = job.staged_entry().unwrap().parent().unwrap().to_owned();
        assert_eq!(fs::read(stage.join("docs/LICENSE")).unwrap(), b"license");
        job.abort().unwrap();
        rig.assert_unchanged();
    }

    let platform = ArtifactPlatform::Win32X64;
    let program = header(platform);
    let other = header(ArtifactPlatform::Win32Arm64);
    let whole = zip_file(&[(PROGRAM, 0o600, &program)]);
    let mut damaged = whole.clone();
    // Inside the compressed program, after the entry's own 30 bytes and its name.
    damaged[30 + PROGRAM.len() + 8] ^= 0xff;
    for (body, reason) in [
        (
            zip_file(&[("agent.exe", 0o600, &program)]),
            "missing expected zip entry",
        ),
        (
            zip_file(&[(PROGRAM, 0o600, &other)]),
            "header does not match",
        ),
        (
            zip_file(&[(PROGRAM, 0o600, &program), ("../escape", 0o600, b"x")]),
            "invalid artifact archive",
        ),
        (
            zip_file(&[(PROGRAM, 0o600, &program), ("NUL", 0o600, b"x")]),
            "not a portable path",
        ),
        (
            zip_file(&[(PROGRAM, 0o600, &program), ("ANTIGRAVITY.EXE", 0o600, b"x")]),
            "duplicate or colliding path",
        ),
        (
            zip_file(&[(PROGRAM, 0o120_777, b"C:\\\\Windows\\\\System32\\\\cmd.exe")]),
            "disallowed zip entry mode",
        ),
        (
            whole[..whole.len() - 1].to_vec(),
            "invalid artifact archive",
        ),
        (damaged, "cannot extract artifact"),
        (b"not a zip".to_vec(), "invalid artifact archive"),
    ] {
        let (url, worker) = serve(body.clone()).await;
        let job = rig
            .begin(AG, target("2", url, "zip", PROGRAM, &body))
            .unwrap();
        fail(job.download_for(platform, |_| ()).await, reason);
        worker.await.unwrap();
        rig.assert_unchanged();
        assert!(!rig.temp.path().join("escape").exists());
    }
}
