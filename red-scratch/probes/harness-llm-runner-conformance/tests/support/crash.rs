use cortexkit_role_harness::HarnessError;
use serde_json::Value;
use std::{
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::Path,
    time::Duration,
};
use thalamus_harness_module::process_identity::{self, ProcessIdentity};

pub fn private_dir(path: &Path) -> Result<(), HarnessError> {
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .map_err(error)?;
    let metadata = std::fs::symlink_metadata(path).map_err(error)?;
    if !metadata.is_dir() || metadata.uid() != unsafe { libc::geteuid() } {
        return Err(error(
            "scratch directory must be owned by the current user and must not be a symlink",
        ));
    }
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).map_err(error)
}
pub fn require_private(path: &Path) -> Result<(), HarnessError> {
    let metadata = std::fs::symlink_metadata(path).map_err(error)?;
    if !metadata.is_dir()
        || metadata.permissions().mode() & 0o777 != 0o700
        || metadata.uid() != unsafe { libc::geteuid() }
    {
        return Err(error(
            "crash directory must be owned by the current user, non-symlink and owner-only (0700)",
        ));
    }
    Ok(())
}
fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}
pub fn arm(dir: &Path, point: &str) -> Result<(), HarnessError> {
    require_private(dir)?;
    let _ = std::fs::remove_file(dir.join("reached"));
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(dir.join("arm"))
        .map_err(error)?;
    file.write_all(point.as_bytes()).map_err(error)
}
pub async fn reached(dir: &Path, point: &str) -> Result<ProcessIdentity, HarnessError> {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match std::fs::read(dir.join("reached")) {
                Ok(bytes) => return decode(&bytes, point),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                Err(e) => return Err(error(e)),
            }
        }
    })
    .await
    .map_err(error)?
}
fn decode(bytes: &[u8], point: &str) -> Result<ProcessIdentity, HarnessError> {
    let value: Value = serde_json::from_slice(bytes).map_err(error)?;
    if value["point"] != point || value.as_object().map(|o| o.len()) != Some(3) {
        return Err(error("invalid crash acknowledgement"));
    }
    let pid = value["pid"]
        .as_i64()
        .and_then(|pid| i32::try_from(pid).ok())
        .filter(|pid| *pid > 1)
        .ok_or_else(|| error("invalid runner pid"))?;
    let identity: ProcessIdentity =
        serde_json::from_value(value["identity"].clone()).map_err(error)?;
    if identity.pid != pid as u32 || identity.start.is_empty() {
        return Err(error("invalid runner creation identity"));
    }
    Ok(identity)
}
/// Signals the runner named by an acknowledgement, only while the process at its PID still has
/// the start time, group and user the runner recorded for itself; never its group.
pub fn signal(identity: &ProcessIdentity, signal: i32) -> Result<(), HarnessError> {
    if process_identity::signal_process(identity, signal).map_err(error)? {
        Ok(())
    } else {
        Err(error("recorded runner is gone"))
    }
}

#[test]
fn arming_refuses_public_symlink_and_already_armed_directories() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(arm(dir.path(), "Terminal").is_err());
    private_dir(dir.path()).unwrap();
    arm(dir.path(), "Terminal").unwrap();
    assert_eq!(
        std::fs::metadata(dir.path().join("arm"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert!(arm(dir.path(), "Terminal").is_err());
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(dir.path(), &link).unwrap();
    assert!(arm(&link, "Terminal").is_err());
    assert!(private_dir(&link).is_err());
}
#[test]
fn acknowledgement_is_exact_and_cannot_address_process_groups() {
    assert_eq!(
        decode(br#"{"point":"Terminal","pid":234,"identity":{"pid":234,"group":234,"uid":1000,"start":"boot:1"}}"#, "Terminal").unwrap().pid,
        234
    );
    for bytes in [
        br#"{"point":"SendRecorded","pid":234}"#.as_slice(),
        br#"{"point":"Terminal","pid":-1}"#,
        br#"{"point":"Terminal","pid":1}"#,
        br#"{"point":"Terminal","pid":234,"content":"secret"}"#,
    ] {
        assert!(decode(bytes, "Terminal").is_err());
    }
}
/// An acknowledgement can outlive its runner, and the kernel can hand its PID to another
/// process. That process must not be signalled.
#[test]
fn acknowledged_runner_with_another_start_is_not_signalled() {
    let mut unrelated = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let mut recorded = process_identity::read_identity(unrelated.id())
        .unwrap()
        .unwrap();
    recorded.start.push_str("-earlier-runner");
    let acknowledgement =
        serde_json::json!({"point":"Terminal","pid":unrelated.id(),"identity":recorded});
    let decoded = decode(&serde_json::to_vec(&acknowledgement).unwrap(), "Terminal").unwrap();
    let refused = signal(&decoded, libc::SIGKILL);
    std::thread::sleep(Duration::from_millis(100));
    let alive = unrelated.try_wait().unwrap().is_none();
    let _ = unrelated.kill();
    let _ = unrelated.wait();
    assert!(refused.is_err(), "a reused runner PID was accepted");
    assert!(alive, "the process now at the runner's PID was signalled");
}
/// Really kills a process (its own child), so it runs on Linux only; the acknowledgement it
/// writes is built from `/proc`.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn real_signal_reaps_a_process_and_restart_sees_the_same_durable_root() {
    use std::os::unix::process::ExitStatusExt;
    let root = tempfile::tempdir().unwrap();
    private_dir(root.path()).unwrap();
    arm(root.path(), "Terminal").unwrap();
    // Like the runner's crash hook, the process acknowledges with its own identity, read the
    // way `process_identity` reads it on Linux: the boot id and its start time in ticks.
    let script = "import json,os,pathlib,time; p=pathlib.Path('.'); (p/'durable').write_text('committed'); \
        stat=pathlib.Path('/proc/self/stat').read_text(); f=stat[stat.rfind(')')+2:].split(); \
        boot=pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip(); \
        me=dict(pid=os.getpid(),group=int(f[2]),uid=os.geteuid(),start=boot+':'+f[19]); \
        (p/'ack.tmp').write_text(json.dumps({'point':(p/'arm').read_text(),'pid':os.getpid(),'identity':me})); \
        (p/'ack.tmp').replace(p/'reached'); time.sleep(60)";
    let mut child = std::process::Command::new("python3")
        .args(["-c", script])
        .current_dir(root.path())
        .spawn()
        .unwrap();
    let pid = reached(root.path(), "Terminal").await.unwrap();
    assert_eq!(pid.pid, child.id());
    signal(&pid, libc::SIGKILL).unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
    let restarted = std::process::Command::new("python3")
        .args([
            "-c",
            "import pathlib; assert pathlib.Path('durable').read_text() == 'committed'",
        ])
        .current_dir(root.path())
        .status()
        .unwrap();
    assert!(restarted.success());
}
