//! The module's start must leave SQLite's own file locks on the store in place.
//!
//! POSIX record locks belong to the process, and closing any descriptor of a file drops
//! every lock the process holds on it. For as long as a store is open, SQLite keeps one
//! such lock on the store's `-shm` file, on byte 128: it tells another process that opens
//! the store that its shared memory is in use. Code that opens and closes the store's
//! files itself, after SQLite has them open, loses that lock without SQLite knowing. The
//! next process to open the store (a backup, a reader) then resets the shared memory
//! under the module, which dies with a bus error at its next read or write.
#![cfg(unix)]

use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use subc_protocol::ModuleHelloAckBody;

/// Set for the second process: the file whose lock it looks at.
const PROBED: &str = "THALAMUS_STORE_LOCK_PROBED";

/// The byte SQLite locks in a store's `-shm` file while the store is open
/// (`UNIX_SHM_DMS` in SQLite's `os_unix.c`).
const SQLITE_IN_USE_BYTE: libc::off_t = 128;

/// The second process of the test below, and nothing when run by itself: it says whether
/// another process holds a lock on that byte of the file [`PROBED`] names. It has to be
/// another process, because a process can't ask about its own locks.
#[test]
fn says_who_holds_the_stores_shared_memory_lock() {
    let Some(path) = std::env::var_os(PROBED) else {
        return;
    };
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_bytes()).unwrap();
    // SAFETY: the path is NUL-terminated and lives across the call; the descriptor is this
    // function's own, and the lock record is a plain value the kernel fills in.
    unsafe {
        let descriptor = libc::open(path.as_ptr(), libc::O_RDWR);
        assert!(descriptor >= 0, "the shared-memory file opens");
        let mut lock: libc::flock = std::mem::zeroed();
        lock.l_type = libc::F_WRLCK as libc::c_short;
        lock.l_whence = libc::SEEK_SET as libc::c_short;
        lock.l_start = SQLITE_IN_USE_BYTE;
        lock.l_len = 1;
        assert_eq!(libc::fcntl(descriptor, libc::F_GETLK, &mut lock), 0);
        if lock.l_type == libc::F_UNLCK as libc::c_short {
            println!("STORE_LOCK free");
        } else {
            println!("STORE_LOCK held_by {}", lock.l_pid);
        }
        libc::close(descriptor);
    }
}

#[test]
fn a_start_keeps_sqlites_lock_on_the_stores_shared_memory() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("store.db");
    let ack = ModuleHelloAckBody {
        resume_token: None,
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(
            serde_json::to_value(StorageDescriptor {
                module_id: thalamus_harness_module::MODULE_ID.into(),
                storage_namespace: thalamus_harness_module::MODULE_ID.into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.display().to_string(),
                },
            })
            .unwrap(),
        ),
    };
    // What a start does to its store: open it, check its versions, open the ledger.
    let _open = thalamus_harness_module::wire::open_ledger(&ack).unwrap();
    let shared_memory = folder.path().join("store.db-shm");
    assert!(
        shared_memory.exists(),
        "an open store has its shared memory"
    );
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "says_who_holds_the_stores_shared_memory_lock",
            "--nocapture",
        ])
        .env(PROBED, &shared_memory)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&output.stdout);
    assert!(
        said.contains(&format!("STORE_LOCK held_by {}", std::process::id())),
        "the start dropped SQLite's lock on the store's shared memory; the second process said: {said}"
    );
}
