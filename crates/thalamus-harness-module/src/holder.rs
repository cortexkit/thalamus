//! Holders: the process each held host runs under, so the host outlives a module restart.
//!
//! A holder is this module's own image re-executed in a hidden mode
//! ([`HOLDER_ARGUMENT`]). It is the host's only gatekeeper. Its child is the keeper, the host
//! supervisor in keeper mode, and the keeper's child is the host:
//! holder → keeper → host. Every one of them stays in the module's process group, the
//! containment the daemon keeps across a restart and ends on a terminal stop, and none of
//! them keeps the module's stdout or stderr.
//!
//! The holder is a new process rather than a changed `thalamus-host-supervisor`. The
//! supervisor is a fresh single-threaded image that does one thing: it is its host's
//! parent, watches whoever launched it, and stops the host (SIGTERM to the host's pid, then
//! SIGKILL 500 ms later, then reap) when that launcher dies or asks. That is exactly
//! the keeper's part, so the keeper is that supervisor, launched by the holder in keeper
//! mode. The holder needs what the supervisor deliberately lacks: an async runtime, loopback
//! listeners, JSON, a record file and a protocol that outlives module builds.
//!
//! Each held host has, in `<module data>/holders/` (owner-only):
//! - `<host id>.json`, the holder record ([`record`]): written first by the module that
//!   launches the holder, before it releases the holder, and only by the holder after that;
//! - `<host id>.secret`, which the holder creates when it starts and a module instance
//!   reads to prove itself on the control protocol ([`secret`]);
//! - `<host id>.stop-report` (JSON), the keeper's stop report: the host's direct children
//!   before each signal of a stop, which nothing signals;
//! - `<host id>.holder.log` and `<host id>.host.log`, the stderr of the holder and keeper
//!   and the output of the host (masked and capped at [`host_log::HOST_LOG_BYTES`] per
//!   launch), each with a `.prev` beside it, the previous launch's: a launch moves the log
//!   to `.prev` and starts it fresh ([`record::open_launch_log`]), so a host id never holds
//!   more than two generations of either log.
//!
//! The launch, in order ([`launch`] on the module's side, [`process`] on the holder's):
//! 1. The module spawns the holder and hands it the launch spec on its stdin.
//! 2. The holder creates its secret, binds its control listener and announces the
//!    listener on its stdout.
//! 3. The module captures the holder's identity and writes the first record, naming the
//!    holder, the host id and the control endpoint, then releases the holder on its stdin.
//!    A holder whose stdin ends before the release exits and launches nothing.
//! 4. The holder launches the keeper, records the keeper's identity, asks the keeper to fork
//!    the host, records the host's identity, and only then lets the host run (START).
//!
//! A kill of the module, the holder or the keeper at any point leaves either no host and a
//! record whose recorded processes are all proven gone, or a recorded host a later module
//! instance can adopt. A missing keeper identity means no keeper or host ran; a missing host
//! identity means no host ran.

/// Write one line to the holder's stderr, which is its log file. A write that fails, on a
/// full disk say, is ignored: `eprintln!` panics when its write fails, and a panic would end
/// whatever task logged, the holder's watcher included, leaving a host nothing watches.
macro_rules! log_line {
    ($($arg:tt)*) => {{
        use std::io::Write as _;
        let _ = writeln!(std::io::stderr(), $($arg)*);
    }};
}

pub(crate) mod attached;
pub(crate) mod classify;
pub mod client;
pub mod compat;
pub mod digest;
pub(crate) mod events;
#[cfg(all(unix, feature = "test-support", debug_assertions))]
mod grant_witness;
pub mod host_calls;
pub mod host_log;
mod ops;
mod overrides;
pub mod plugin;
pub mod process;
pub mod protocol;
pub mod proxy;
pub mod record;
#[cfg(all(unix, feature = "test-support", debug_assertions))]
mod request_recorder;
pub mod rpc;
pub mod secret;

pub use client::{launch, HolderLaunch, LaunchError, LaunchSpec};
#[cfg(windows)]
mod windows;
pub use client::HolderChild;
#[cfg(windows)]
pub(crate) use process::windows_keeper_entry;

/// The hidden first argument that runs this image as a holder.
pub const HOLDER_ARGUMENT: &str = "--internal-thalamus-holder";

/// The control protocol this build speaks, newest first. A holder can outlive many module
/// builds, so a build keeps serving older versions while any holder may still speak them.
pub const HOLDER_PROTOCOLS: &[&str] = &[protocol::HOLDER_PROTOCOL];

/// The keeper protocol: the host supervisor's, whose launch arguments and startup words
/// the holder and its keeper share.
pub const KEEPER_PROTOCOL: &str = thalamus_host_supervisor::SUPERVISOR_PROTOCOL;

/// How long a module start waits for a holder's answer, to `describe` or to `hello`, before
/// it judges the holder from its record alone and leaves its host Unknown: degraded by name,
/// no second host, no signal. A start waits on every holder at once, so this bounds each
/// phase whatever the number of holders.
pub const HELLO_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// How often a module asks an Unknown holder again; it adopts the host once the holder
/// answers.
pub const REASK_EVERY: std::time::Duration = std::time::Duration::from_secs(30);

/// [`HELLO_WAIT`], or the test override's.
pub fn hello_wait() -> std::time::Duration {
    overrides::get()
        .hello_wait_ms
        .map_or(HELLO_WAIT, std::time::Duration::from_millis)
}

/// [`REASK_EVERY`], or the test override's.
pub fn reask_every() -> std::time::Duration {
    overrides::get()
        .reask_ms
        .map_or(REASK_EVERY, std::time::Duration::from_millis)
}

/// This module process's name on the control protocol: the instance a holder records with
/// the generation it attached at, so a reconnect of the same instance is told apart from a
/// stale one.
pub fn instance() -> &'static str {
    static INSTANCE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    INSTANCE.get_or_init(|| format!("{}-{}", std::process::id(), secret::random_hex(8)))
}

/// The executable a holder runs: this module's own image, as a host supervisor launch
/// re-executes it (`/proc/self/exe` on Linux, this build's pinned file elsewhere). A test
/// build names it in `THALAMUS_TEST_HOLDER_IMAGE`, since a test binary can't run as a holder.
pub fn image() -> std::io::Result<std::path::PathBuf> {
    #[cfg(any(test, feature = "test-support"))]
    if let Some(image) = std::env::var_os("THALAMUS_TEST_HOLDER_IMAGE") {
        return Ok(image.into());
    }
    #[cfg(test)]
    {
        test_image()
    }
    #[cfg(not(test))]
    thalamus_host_supervisor::self_executable()
}

/// Hosts, holders and compatibility probes are not daemon modules. Close-on-exec protects
/// the adopted descriptors; stripping their names also prevents a child from
/// mistaking a reused descriptor number for a registration or nonce handoff.
///
/// The module's own `CLAUSTRUM_SUBC_CONNECTION` (its vault connection) is stripped too, but
/// a value the launch sets itself is kept: the configuration's `env` for a host names the
/// connection that host's sign-in plugins use. A `SUBC_` name is stripped even when set,
/// since it can only name a descriptor or nonce the module was given.
pub(crate) fn isolate_environment(command: &mut std::process::Command) {
    let set: Vec<_> = command
        .get_envs()
        .filter(|(_, value)| value.is_some())
        .map(|(name, _)| name.to_owned())
        .collect();
    let names: Vec<_> = std::env::vars_os()
        .map(|(name, _)| name)
        .chain(set.iter().cloned())
        .filter(|name| {
            name.to_string_lossy().starts_with("SUBC_")
                || (name == "CLAUSTRUM_SUBC_CONNECTION" && !set.contains(name))
        })
        .collect();
    for name in names {
        command.env_remove(name);
    }
}

#[cfg(test)]
mod isolate_tests {
    /// A host's configured vault connection reaches it; a configured `SUBC_` name doesn't.
    #[test]
    fn a_configured_vault_connection_is_kept_and_a_subc_name_is_not() {
        let mut command = std::process::Command::new("true");
        command.env("CLAUSTRUM_SUBC_CONNECTION", "/vault/claustrum.json");
        command.env("SUBC_REGISTRATION_FD", "7");
        super::isolate_environment(&mut command);
        let envs: Vec<_> = command
            .get_envs()
            .map(|(name, value)| (name.to_owned(), value.map(ToOwned::to_owned)))
            .collect();
        assert!(envs.contains(&(
            "CLAUSTRUM_SUBC_CONNECTION".into(),
            Some("/vault/claustrum.json".into())
        )));
        assert!(envs.contains(&("SUBC_REGISTRATION_FD".into(), None)));
    }
}

/// The module binary built from this tree, for a unit test with no image named: built once
/// per test process with the cargo that runs the tests, into the same target folder.
#[cfg(test)]
fn test_image() -> std::io::Result<std::path::PathBuf> {
    static BUILT: std::sync::OnceLock<Result<std::path::PathBuf, String>> =
        std::sync::OnceLock::new();
    BUILT
        .get_or_init(|| {
            let cargo = std::env::var_os("CARGO").ok_or("CARGO is not set")?;
            let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .ancestors()
                .nth(2)
                .ok_or("no workspace root")?
                .to_path_buf();
            let mut build = std::process::Command::new(cargo);
            build.args([
                "build",
                "-p",
                "thalamus-harness-module",
                "--bin",
                "ck-thalamus-harness",
            ]);
            // The nested build publishes to the executable path the integration tests
            // launch. Match their features so the rebuilt image keeps the test-only code
            // those tests expect.
            let features: &[&str] = &[
                #[cfg(feature = "test-support")]
                "test-support",
                #[cfg(feature = "keeper-test-seams")]
                "keeper-test-seams",
                #[cfg(feature = "restart-survival-real")]
                "restart-survival-real",
                #[cfg(feature = "runner-crash-hooks")]
                "runner-crash-hooks",
            ];
            for feature in features {
                build.args(["--features", feature]);
            }
            let status = build
                .current_dir(&root)
                .status()
                .map_err(|error| error.to_string())?;
            if !status.success() {
                return Err(format!("building the holder image failed: {status}"));
            }
            let target = std::env::var_os("CARGO_TARGET_DIR")
                .map(std::path::PathBuf::from)
                .map(|target| {
                    if target.is_absolute() {
                        target
                    } else {
                        root.join(target)
                    }
                })
                .unwrap_or_else(|| root.join("target"));
            Ok(target.join("debug").join(format!(
                "ck-thalamus-harness{}",
                std::env::consts::EXE_SUFFIX
            )))
        })
        .clone()
        .map_err(std::io::Error::other)
}

/// The folder of holder records and secrets inside the module's data folder.
pub fn holders_dir(data: &std::path::Path) -> std::path::PathBuf {
    data.join("holders")
}

/// Run this process as a holder when its first argument asks for it. Call it in `main`
/// right after the supervisor entry, before configuration, logging or a runtime.
pub fn holder_entry() -> Option<i32> {
    let mut args = std::env::args_os();
    args.next();
    if args.next().as_deref() != Some(std::ffi::OsStr::new(HOLDER_ARGUMENT)) {
        return None;
    }
    if args.next().as_deref() != Some(std::ffi::OsStr::new(&crate::supervisor_build_identity())) {
        log_line!("holder_version_skew");
        return Some(thalamus_host_supervisor::VERSION_SKEW_EXIT_CODE);
    }
    Some(process::run())
}

#[cfg(test)]
mod tests {
    #[cfg(all(feature = "test-support", unix))]
    #[tokio::test]
    async fn a_nested_holder_build_keeps_the_test_read_grant_request() {
        use super::{client, protocol, LaunchSpec};

        let root = tempfile::tempdir().unwrap();
        let image = cortexkit_test_support::ckdev_binary(super::test_image().unwrap());
        let secret = super::secret::random_hex(32);
        let spec = LaunchSpec {
            host_id: "test-read-grant".into(),
            kind: "test".into(),
            program: "/bin/sleep".into(),
            args: vec!["600".into()],
            ..LaunchSpec::default()
        };
        let mut holder = client::launch(root.path(), &image, &spec, &secret).unwrap();
        let credentials = client::Credentials::of(Some(secret.as_bytes()), &holder.record).unwrap();
        let answer = tokio::time::timeout(super::HELLO_WAIT, async {
            let mut module = client::hello(&credentials, "reader", 1).await?;
            module.read_grant_for_test().await
        })
        .await;
        let _ = holder.child.kill();
        holder.child.wait().unwrap();

        // A holder that recognizes the request refuses it because this host has no proxy.
        // A holder built without test-support closes the attachment instead.
        let error = answer
            .unwrap()
            .expect_err("a host without a proxy granted reads");
        assert!(
            matches!(
                &error,
                client::ClientError::Refused { code, message }
                    if code == protocol::code::BAD_REQUEST && message == "the host has no read listener"
            ),
            "{error:?}"
        );
    }

    /// A start's wait on a holder and its re-ask interval keep their production values.
    #[test]
    fn the_start_waits_keep_their_production_values() {
        assert_eq!(super::HELLO_WAIT, std::time::Duration::from_secs(10));
        assert_eq!(super::REASK_EVERY, std::time::Duration::from_secs(30));
    }
}
