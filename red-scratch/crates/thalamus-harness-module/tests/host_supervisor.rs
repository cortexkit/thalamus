#[cfg(windows)]
#[path = "host_supervisor/windows.rs"]
mod windows;

#[cfg(target_os = "linux")]
use cortexkit_test_support::ckdev_binary;
#[cfg(target_os = "linux")]
use std::io::{BufRead, BufReader};
#[cfg(target_os = "linux")]
use std::os::unix::process::ExitStatusExt;
#[cfg(target_os = "linux")]
use std::process::{Command, Stdio};
#[cfg(target_os = "linux")]
use thalamus_host_supervisor::{Environment, PreparedWatch};

/// The holder and keeper cases run the module image that `ckdev_binary` staged, in its
/// hidden holder mode.
#[path = "support/holders.rs"]
#[cfg(target_os = "linux")]
mod holders;
#[path = "support/scratch.rs"]
#[cfg(target_os = "linux")]
mod scratch;

/// The module image as `ckdev_binary` staged it (a `ckdev-` copy on the machine's own disk).
#[cfg(target_os = "linux")]
fn module_image() -> std::path::PathBuf {
    ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"))
}

#[test]
#[cfg(target_os = "linux")]
fn version_skew_refuses_launch_by_name_without_starting_a_host() {
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let scratch = tempfile::tempdir().unwrap();
    let marker = scratch.path().join("host-started");
    let command = || {
        let mut command = Command::new("/bin/sh");
        command
            .args([
                "-c",
                "trap '' TERM; printf started > \"$1\"; exec /bin/sleep 8",
                "host",
            ])
            .arg(&marker)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        command
    };
    let mut refused = command();
    let prepared = PreparedWatch::install(
        &mut refused,
        &binary,
        "different-module-build",
        &[],
        Environment::Inherit,
    )
    .unwrap();
    let supervisor = refused.spawn().unwrap();
    match prepared.finish(supervisor) {
        Err(error) => {
            assert!(thalamus_host_supervisor::is_version_skew(&error), "{error}");
            assert_eq!(error.to_string(), "host_supervisor_version_skew");
        }
        Ok((mut watch, _)) => {
            watch.close_owner();
            watch.wait_supervisor().unwrap();
            panic!("mismatched supervisor forked a host");
        }
    }
    assert!(
        !marker.exists(),
        "host started under a mismatched supervisor"
    );
    let exit = Command::new(&binary)
        .args([
            thalamus_host_supervisor::SUPERVISOR_ARGUMENT,
            "different-module-build",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(
        exit.code(),
        Some(thalamus_host_supervisor::VERSION_SKEW_EXIT_CODE)
    );

    // A restarted module supplies its newly compiled identity; the refusal must
    // not poison the next matching launch or leave a failed host behind.
    let mut matching = command();
    let prepared = PreparedWatch::install(
        &mut matching,
        &binary,
        &thalamus_harness_module::supervisor_build_identity(),
        &[],
        Environment::Inherit,
    )
    .unwrap();
    let supervisor = matching.spawn().unwrap();
    let (mut watch, _) = prepared.finish(supervisor).unwrap();
    watch.start().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while !marker.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    watch.close_owner();
    watch.wait_supervisor().unwrap();
    assert_eq!(std::fs::read_to_string(marker).unwrap(), "started");
}

#[test]
#[cfg(target_os = "linux")]
fn real_module_reexecs_its_hidden_supervisor_before_runtime_setup() {
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "trap '' TERM; echo ready; exec /bin/sleep 8"])
        .env_clear()
        .env("SUBC_CONFIG", "/no/such/daemon-config")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let prepared = PreparedWatch::install(
        &mut command,
        &binary,
        &thalamus_harness_module::supervisor_build_identity(),
        &[],
        Environment::Clear,
    )
    .unwrap();
    let mut supervisor = command.spawn().unwrap();
    let stdout = supervisor.stdout.take().unwrap();
    let (mut watch, _) = prepared.finish(supervisor).unwrap();
    watch.start().unwrap();
    let mut ready = String::new();
    BufReader::new(stdout).read_line(&mut ready).unwrap();
    let image = std::fs::read_link(format!("/proc/{}/exe", watch.supervisor_id())).unwrap();
    watch.close_owner();
    let status = watch.exit_notice().wait().unwrap();
    assert!(watch.wait_supervisor().unwrap().success());
    assert_eq!(ready, "ready\n");
    assert_eq!(
        image,
        std::fs::canonicalize(binary).unwrap(),
        "module did not re-exec itself"
    );
    assert_eq!(status.signal(), Some(libc::SIGKILL));
}
