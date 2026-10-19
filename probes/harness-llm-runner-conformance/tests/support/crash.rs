use cortexkit_role_harness::HarnessError;
use serde_json::Value;
use std::{
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::Path,
    time::Duration,
};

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
pub async fn reached(dir: &Path, point: &str) -> Result<i32, HarnessError> {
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
fn decode(bytes: &[u8], point: &str) -> Result<i32, HarnessError> {
    let value: Value = serde_json::from_slice(bytes).map_err(error)?;
    if value["point"] != point || value.as_object().map(|o| o.len()) != Some(2) {
        return Err(error("invalid crash acknowledgement"));
    }
    value["pid"]
        .as_i64()
        .and_then(|pid| i32::try_from(pid).ok())
        .filter(|pid| *pid > 1)
        .ok_or_else(|| error("invalid runner pid"))
}
pub fn signal(pid: i32, signal: i32) -> Result<(), HarnessError> {
    if unsafe { libc::kill(pid, signal) } == 0 {
        Ok(())
    } else {
        Err(error(std::io::Error::last_os_error()))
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
        decode(br#"{"point":"Terminal","pid":234}"#, "Terminal").unwrap(),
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
#[tokio::test]
async fn real_signal_reaps_a_process_and_restart_sees_the_same_durable_root() {
    use std::os::unix::process::ExitStatusExt;
    let root = tempfile::tempdir().unwrap();
    private_dir(root.path()).unwrap();
    arm(root.path(), "Terminal").unwrap();
    let mut child = std::process::Command::new("python3").args(["-c", "import json,os,pathlib,time; p=pathlib.Path('.'); (p/'durable').write_text('committed'); (p/'ack.tmp').write_text(json.dumps({'point':(p/'arm').read_text(),'pid':os.getpid()})); (p/'ack.tmp').replace(p/'reached'); time.sleep(60)"]).current_dir(root.path()).spawn().unwrap();
    let pid = reached(root.path(), "Terminal").await.unwrap();
    assert_eq!(pid, child.id() as i32);
    signal(pid, libc::SIGKILL).unwrap();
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
