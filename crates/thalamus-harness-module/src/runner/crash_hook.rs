//! Named crash points for the published `llm-runner/v1` conformance kit.
//!
//! Compiled only with the test-only `runner-crash-hooks` feature. A normal build has
//! neither this module nor any read of its environment variable, so setting the
//! variable on a shipped binary does nothing.
//!
//! The conformance rig arms one point by writing its exact name (one of
//! `cortexkit_role_llm_runner::points`) to `arm` in the owner-only directory named by
//! [`CRASH_DIR_ENV`]. When the runner reaches that point, immediately after the durable
//! write that defines it, the process stops itself with SIGSTOP. Only then does a
//! helper publish `reached`, holding the point, PID and kernel creation identity. The rig answers by
//! killing the stopped process with SIGKILL, so nothing after the point can reach
//! storage, and then restarts the runner on the same state root.

use std::{
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
};

/// The owner-only directory holding `arm` and, once a point is reached, `reached`.
pub(crate) const CRASH_DIR_ENV: &str = "THALAMUS_RUNNER_CRASH_DIR";

/// Stop the whole process if `point` is the armed point; otherwise return at once.
///
/// Never returns when the point is armed: the process is stopped and the rig kills
/// it. If stopping fails, the calling thread still blocks forever, so the runner
/// cannot write anything past the point while the rig's wait times out.
pub(crate) fn reached(point: &str) {
    let Some(dir) = std::env::var_os(CRASH_DIR_ENV).map(PathBuf::from) else {
        return;
    };
    if !owner_only(&dir) || std::fs::read_to_string(dir.join("arm")).ok().as_deref() != Some(point)
    {
        return;
    }
    // Consume the arm, so a runner restarted on the same root cannot stop again at
    // this point by accident.
    let _ = std::fs::remove_file(dir.join("arm"));
    let pid = std::process::id();
    let Ok(Some(identity)) = thalamus_harness::process_identity::read_identity(pid) else {
        return;
    };
    let pending = dir.join("reached.pending");
    let written = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&pending)
        .and_then(|mut file| {
            file.write_all(
                serde_json::json!({"point": point, "pid": pid, "identity": identity})
                    .to_string()
                    .as_bytes(),
            )?;
            file.sync_all()
        });
    if written.is_ok() {
        // The helper stops this process first and publishes the acknowledgement
        // second, with an atomic rename. So the rig can never see `reached` while any
        // thread of the runner is still running. Absolute paths, because the module
        // may run without PATH; `kill` is a shell builtin.
        // The helper's final stdout line also permits a blocking pipe barrier,
        // without polling or sleeping in process-crash tests.
        let _ = Command::new("/bin/sh")
            .args([
                "-c",
                r#"kill -STOP "$1" && /bin/mv -f "$2" "$3" && printf 'RUNNER_CRASH_REACHED ' && /bin/cat "$3" && printf '\n'"#,
                "runner-crash-hook",
            ])
            .arg(pid.to_string())
            .arg(&pending)
            .arg(dir.join("reached"))
            .status();
    }
    loop {
        std::thread::park();
    }
}

/// The directory must be a real directory (not a symlink) with mode 0700. Another
/// account's 0700 directory is unreadable to this process, so its `arm` can never
/// match; only the account running the runner can arm a stop or read the answer.
pub(crate) fn owner_only(dir: &Path) -> bool {
    std::fs::symlink_metadata(dir)
        .is_ok_and(|m| m.is_dir() && m.permissions().mode() & 0o777 == 0o700)
}
