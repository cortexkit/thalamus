//! Named crash points for the published `llm-runner/v1` conformance kit.
//!
//! Compiled only with the test-only `runner-crash-hooks` feature, which builds only with
//! debug assertions (a release build with it fails to compile). A normal build has
//! neither this module nor any read of its environment variable, so setting the
//! variable on a shipped binary does nothing.
//!
//! The conformance rig arms one point by writing its exact name (one of
//! `cortexkit_role_llm_runner::points`) to `arm` in the owner-only directory named by
//! [`CRASH_DIR_ENV`]. When the runner reaches that point, immediately after the durable
//! write that defines it, a helper stops the process before publishing `reached`, which
//! holds the point, PID and kernel creation identity. The rig kills the stopped runner
//! and restarts it on the same state root. At `RELEASE_PENDING` the marker is published
//! without stopping, so the pending reply can reach the rig before it kills the runner.

use std::{
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
};

/// The owner-only directory holding `arm` and, once a point is reached, `reached`.
pub(crate) const CRASH_DIR_ENV: &str = "THALAMUS_RUNNER_CRASH_DIR";

#[cfg(debug_assertions)]
mod handoff {
    use super::*;
    use std::{
        os::unix::fs::MetadataExt,
        sync::{
            atomic::{AtomicBool, Ordering},
            OnceLock,
        },
    };

    const MARKER: &str = "restart-survival-handoff-barrier/v1";
    const BOUND: std::time::Duration = std::time::Duration::from_secs(120);
    static ARMED: OnceLock<Option<Barrier>> = OnceLock::new();

    struct Barrier {
        folder: PathBuf,
        send_id: String,
        used: AtomicBool,
    }

    fn from_folder(folder: PathBuf, user: u32) -> Option<Barrier> {
        let metadata = std::fs::symlink_metadata(&folder).ok()?;
        if !metadata.is_dir() || metadata.uid() != user || metadata.mode() & 0o777 != 0o700 {
            return None;
        }
        let armed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(folder.join("arm")).ok()?).ok()?;
        if armed["marker"] != MARKER {
            return None;
        }
        let send_id = armed["send_id"].as_str()?.to_owned();
        if send_id.is_empty() {
            return None;
        }
        Some(Barrier {
            folder,
            send_id,
            used: AtomicBool::new(false),
        })
    }

    /// Sample the environment and validate the owner-only schedule once at startup.
    /// An unarmed send consults only the cached option, not the filesystem.
    pub(crate) fn arm() {
        ARMED.get_or_init(|| {
            std::env::var_os("THALAMUS_RESTART_HANDOFF_DIR").and_then(|folder| {
                let own = thalamus_harness::process_identity::read_identity(std::process::id())
                    .ok()??;
                from_folder(folder.into(), own.uid)
            })
        });
    }

    pub(crate) async fn wait(run: &str, send: &str) {
        let Some(Some(barrier)) = ARMED.get() else {
            return;
        };
        wait_at(barrier, run, send).await;
    }

    pub(crate) fn matches(send: &str) -> bool {
        ARMED
            .get()
            .and_then(Option::as_ref)
            .is_some_and(|barrier| barrier.send_id == send && !barrier.used.load(Ordering::SeqCst))
    }

    async fn wait_at(barrier: &Barrier, run: &str, send: &str) {
        if barrier.used.swap(true, Ordering::SeqCst) {
            return;
        }
        let Ok(Some(identity)) =
            thalamus_harness::process_identity::read_identity(std::process::id())
        else {
            return;
        };
        let pending = barrier.folder.join("reached.pending");
        let written = std::fs::write(
            &pending,
            serde_json::json!({"marker":MARKER,"identity":identity,"run_id":run,"send_id":send})
                .to_string(),
        )
        .and_then(|()| std::fs::rename(pending, barrier.folder.join("reached")));
        if written.is_err() {
            return;
        }
        let deadline = tokio::time::Instant::now() + BOUND;
        while !barrier.folder.join("release").exists() {
            if tokio::time::Instant::now() >= deadline {
                tracing::warn!(target:"runner", "the test-only send handoff barrier expired after 120 seconds");
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    #[test]
    fn a_handoff_schedule_is_armed_only_from_the_owned_private_directory() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let tmp = tempfile::tempdir().unwrap();
        let folder = tmp.path().join("schedule");
        std::fs::create_dir(&folder).unwrap();
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(
            folder.join("arm"),
            serde_json::json!({"marker":MARKER,"send_id":"send"}).to_string(),
        )
        .unwrap();
        let user = std::fs::metadata(tmp.path()).unwrap().uid();
        assert!(from_folder(folder.clone(), user).is_some());
        assert!(from_folder(folder.clone(), user.wrapping_add(1)).is_none());
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(from_folder(folder.clone(), user).is_none());
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o700)).unwrap();
        let link = tmp.path().join("link");
        symlink(&folder, &link).unwrap();
        assert!(from_folder(link, user).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_lost_handoff_release_cannot_wait_past_120_seconds() {
        let tmp = tempfile::tempdir().unwrap();
        let barrier = std::sync::Arc::new(Barrier {
            folder: tmp.path().into(),
            send_id: "send".into(),
            used: AtomicBool::new(false),
        });
        let task = tokio::spawn({
            let barrier = barrier.clone();
            async move { wait_at(&barrier, "run", "send").await }
        });
        tokio::task::yield_now().await;
        assert!(tmp.path().join("reached").exists());
        tokio::time::advance(std::time::Duration::from_secs(119)).await;
        assert!(!task.is_finished());
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(
            task.is_finished(),
            "a lost release waited past its 120-second bound"
        );
        task.await.unwrap();
    }
}

#[cfg(debug_assertions)]
pub(super) use handoff::{
    arm as arm_handoff, matches as handoff_matches, wait as wait_after_handoff,
};

/// Stop the whole process if `point` is the armed point; otherwise return at once.
///
/// Never returns when the point is armed: the process is stopped and the rig kills
/// it. If stopping fails, the calling thread still blocks forever, so the runner
/// cannot write anything past the point while the rig's wait times out.
pub(crate) fn reached(point: &str) {
    record_point(point, true);
}

/// The test must receive the pending reply before it kills the process. Publish its
/// identity without stopping it, so the reply can cross the module's connection.
pub(crate) fn release_pending() {
    record_point(cortexkit_role_llm_runner::points::RELEASE_PENDING, false);
}

fn record_point(point: &str, stop: bool) {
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
        if !stop {
            let _ = std::fs::rename(&pending, dir.join("reached"));
            return;
        }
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
    if !stop {
        return;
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
