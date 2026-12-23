//! Test helpers for the runner's own tests and for the harness module's tests, which use
//! them through the runner's `test-support` feature: a store opened the way the module
//! opens it, scratch folders, and small platform helpers.
use crate::management::SharedLedger;
use crate::MODULE_ID;
use cortexkit_store::SqliteStore;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subc_protocol::ModuleHelloAckBody;
use thalamus_harness::ledger::{HoldLimit, Ledger};

#[path = "../../thalamus-harness-module/tests/support/scratch.rs"]
pub mod scratch;

/// A temporary stand-in for a data root already resolved by module startup.
pub fn module_data_dir() -> tempfile::TempDir {
    let temp = std::env::temp_dir();
    #[cfg(unix)]
    let temp = temp.canonicalize().expect("system temporary directory");
    tempfile::tempdir_in(temp).unwrap()
}

/// Call this before a test captures its own thread's log lines. While only one subscriber
/// exists, tracing asks the thread that reaches a log line first whether anybody wants it,
/// and keeps the answer: when that is another test's thread, the capturing test misses the
/// line. A second subscriber that stays makes tracing ask all of them.
pub fn no_log_line_is_lost() {
    static SECOND: std::sync::LazyLock<tracing::Dispatch> =
        std::sync::LazyLock::new(|| tracing::Dispatch::new(tracing_subscriber::registry()));
    std::sync::LazyLock::force(&SECOND);
}

// Reads the payer store through a runner test seam, so only a test-seams build has it.
#[cfg(any(test, feature = "test-seams"))]
pub mod payer_refusal;

/// A store and delivery ledger at `path`, opened as the module's start opens them: with
/// the removals journal, the runner store's migrations and the high-water clocks. (The
/// module's own start also rechecks the migration chains against its preflight and
/// finishes an installed backup restore, neither of which applies to a new test store.)
pub fn open(path: &Path) -> (Arc<SqliteStore>, SharedLedger) {
    let descriptor: StorageDescriptor = serde_json::from_value(ack(path).storage.unwrap()).unwrap();
    let store = Arc::new(crate::removals::open(&descriptor).unwrap());
    crate::store_schema::migrate_main(&store).unwrap();
    let high_water = crate::high_water::open(store.clone(), path).unwrap();
    let ledger = Ledger::open(store.clone(), HoldLimit(60_000))
        .unwrap()
        .with_high_water(high_water);
    (store, Arc::new(Mutex::new(ledger)))
}

pub fn ack(path: &Path) -> ModuleHelloAckBody {
    ModuleHelloAckBody {
        resume_token: None,
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(
            serde_json::to_value(StorageDescriptor {
                module_id: MODULE_ID.into(),
                storage_namespace: MODULE_ID.into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.display().to_string(),
                },
            })
            .unwrap(),
        ),
    }
}

/// Waits, up to `within`, until the store lease of the store at `path`, which an instance
/// in this process has just let go, is free.
///
/// When the last handle to the old instance's store goes, the store's drop starts. It
/// closes the store's connections first (a WAL checkpoint, slow on a loaded disk) and
/// lets the lease go last. So a handle count of zero doesn't yet mean the old instance
/// is gone, any more than a module process that is still exiting is gone; the daemon
/// waits for that process to exit before it starts the next one. A lease still held once
/// `within` has passed fails, naming what the OS says holds it.
pub fn await_lease(path: &Path, within: Duration) {
    let descriptor: StorageDescriptor = serde_json::from_value(ack(path).storage.unwrap()).unwrap();
    let started = std::time::Instant::now();
    // What held the lease when it was first found held, if it was.
    let mut held = None;
    loop {
        match cortexkit_store::acquire_store_lease(&descriptor) {
            Ok(lease) => {
                drop(lease);
                break;
            }
            Err(cortexkit_store::StoreError::Lease(error))
                if error.to_string().contains("held by a live writer")
                    && started.elapsed() < within =>
            {
                held.get_or_insert_with(|| lease_holders(path.parent().unwrap()));
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!(
                "the old instance's store lease: {error}; {}",
                lease_holders(path.parent().unwrap())
            ),
        }
    }
    if let Some(held) = held {
        eprintln!(
            "the old instance's store lease was still held after its last store handle went \
             ({held}); it was let go {:?} later",
            started.elapsed()
        );
    }
}

/// What holds each store lease in `dir`, as the OS reports it: the process holding the
/// lock on each `*.lease` file (`/proc/locks`), whether that process is this one, its
/// state, and every process with the file open. Linux only; elsewhere it says so.
#[cfg(target_os = "linux")]
pub fn lease_holders(dir: &Path) -> String {
    use std::os::unix::fs::MetadataExt;
    let Ok(locks) = std::fs::read_to_string("/proc/locks") else {
        return "no /proc/locks here".to_owned();
    };
    let mut report = Vec::new();
    for file in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = file.path();
        if path
            .extension()
            .is_none_or(|extension| extension != "lease")
        {
            continue;
        }
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        let inode = format!(":{} ", meta.ino());
        let holders: Vec<String> = locks
            .lines()
            .filter(|line| line.contains(&inode))
            .filter_map(|line| line.split_whitespace().nth(4).map(str::to_owned))
            .map(|pid| {
                let state = std::fs::read_to_string(format!("/proc/{pid}/status"))
                    .ok()
                    .and_then(|status| {
                        status
                            .lines()
                            .find(|line| line.starts_with("State:"))
                            .map(|line| line.trim_start_matches("State:").trim().to_owned())
                    })
                    .unwrap_or_else(|| "gone".to_owned());
                let this = pid == std::process::id().to_string();
                format!("pid {pid} (this test process: {this}, state {state})")
            })
            .collect();
        let open: Vec<String> = std::fs::read_dir("/proc")
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|process| {
                let pid = process.file_name().to_string_lossy().into_owned();
                pid.parse::<u32>().ok()?;
                let fds = std::fs::read_dir(process.path().join("fd")).ok()?;
                fds.flatten()
                    .any(|fd| std::fs::read_link(fd.path()).is_ok_and(|target| target == path))
                    .then_some(pid)
            })
            .collect();
        report.push(format!(
            "{}: locked by [{}], open in [{}]",
            path.display(),
            holders.join(", "),
            open.join(", ")
        ));
    }
    report.join("; ")
}

#[cfg(not(target_os = "linux"))]
pub fn lease_holders(_dir: &Path) -> String {
    "no /proc/locks here".to_owned()
}

pub fn process_cpu_us() -> u64 {
    #[cfg(unix)]
    {
        let at = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
        at.tv_sec as u64 * 1_000_000 + at.tv_nsec as u64 / 1_000
    }
    #[cfg(windows)]
    thalamus_harness::test_support::process_cpu_us()
}

pub fn assert_private_file(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = path.metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{}: {mode:o}", path.display());
    }
    #[cfg(windows)]
    broca_owner_only::validate(path).unwrap();
}

pub fn absolute_path(path: &str) -> std::path::PathBuf {
    assert!(path.starts_with('/'), "the fixture path must have a root");
    #[cfg(unix)]
    return path.into();
    #[cfg(windows)]
    format!("C:{path}").into()
}

#[cfg(unix)]
pub use std::os::unix::fs::symlink as symlink_dir;
#[cfg(windows)]
pub use std::os::windows::fs::symlink_dir;
