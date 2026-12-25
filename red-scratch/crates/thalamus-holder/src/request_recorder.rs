//! Passive native HTTP evidence for the conformance probe. The holder, not the
//! replaceable module, records dispatches into a probe-owned, bounded file.

use std::{
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    os::unix::fs::MetadataExt,
    path::Path,
    sync::{
        mpsc::{sync_channel, SyncSender},
        OnceLock,
    },
};

const MARKER: &str = "restart-survival-host-audit/v1";
const MAX_BYTES: usize = 256 * 1024;
static ARMED: OnceLock<Option<Recorder>> = OnceLock::new();

struct Recorder {
    queue: SyncSender<Vec<u8>>,
}

pub(super) fn open(
    path: &Path,
    state: &Path,
    user: u32,
    marker: &str,
    arming: &str,
) -> Option<File> {
    let parent = path.parent()?.canonicalize().ok()?;
    let state = state.canonicalize().ok()?;
    if parent.starts_with(state) {
        return None;
    }
    let directory = std::fs::metadata(&parent).ok()?;
    let before = std::fs::symlink_metadata(path).ok()?;
    if !directory.is_dir()
        || directory.uid() != user
        || directory.mode() & 0o777 != 0o700
        || !before.is_file()
        || before.uid() != user
        || before.mode() & 0o777 != 0o600
        || before.len() > MAX_BYTES as u64
    {
        return None;
    }
    let file = OpenOptions::new().read(true).append(true).open(path).ok()?;
    let after = file.metadata().ok()?;
    if (before.dev(), before.ino()) != (after.dev(), after.ino()) {
        return None;
    }
    let mut header = Vec::new();
    BufReader::new((&file).take(4096))
        .read_until(b'\n', &mut header)
        .ok()?;
    let header: serde_json::Value = serde_json::from_slice(&header).ok()?;
    (header["marker"] == marker && header["arming"] == arming && !arming.is_empty()).then_some(file)
}

fn append(file: &mut File, row: &[u8]) -> std::io::Result<bool> {
    // Only this background thread locks or touches the file. Independent holders
    // share one global cap, even if their queues drain at the same time.
    file.lock()?;
    let result = (|| {
        if file.metadata()?.len().saturating_add(row.len() as u64) > MAX_BYTES as u64 {
            return Ok(false);
        }
        file.write_all(row)?;
        Ok(true)
    })();
    let unlock = file.unlock();
    result.and_then(|written| unlock.map(|()| written))
}

fn writer(mut file: File, receiver: std::sync::mpsc::Receiver<Vec<u8>>) {
    for row in receiver {
        if !matches!(append(&mut file, &row), Ok(true)) {
            break;
        }
    }
}

impl Recorder {
    fn new(file: File) -> Option<Self> {
        let (queue, receiver) = sync_channel(256);
        std::thread::Builder::new()
            .name("test-host-audit".into())
            .spawn(move || writer(file, receiver))
            .ok()?;
        Some(Self { queue })
    }

    fn record(&self, generation: u64, method: &str, path: &str) {
        let row = serde_json::json!({"method":method,"path":path.split('?').next().unwrap_or("/"),
            "generation":generation,"time":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                .ok().and_then(|time| u64::try_from(time.as_millis()).ok()).unwrap_or(0)});
        self.enqueue(row);
    }

    fn enqueue(&self, row: serde_json::Value) {
        if let Ok(mut row) = serde_json::to_vec(&row) {
            row.push(b'\n');
            // No file I/O, blocking channel send or await on the forwarding path.
            // A full queue, failed writer or reached cap never changes a host call.
            let _ = self.queue.try_send(row);
        }
    }
}

pub(super) fn arm(module_data: &Path) {
    ARMED.get_or_init(|| {
        let path = super::overrides::get().host_request_recorder.as_ref()?;
        let arming = super::overrides::get().evidence_arming.as_deref()?;
        let user = thalamus_harness::process_identity::read_identity(std::process::id())
            .ok()??
            .uid;
        Recorder::new(open(path, module_data, user, MARKER, arming)?)
    });
}

pub(super) fn record(generation: u64, method: &str, path: &str) {
    if let Some(Some(recorder)) = ARMED.get() {
        recorder.record(generation, method, path);
    }
}

pub(super) fn lifecycle(
    label: &str,
    generation: u64,
    identity: Option<&thalamus_harness::process_identity::ProcessIdentity>,
) {
    if let Some(Some(recorder)) = ARMED.get() {
        recorder.enqueue(
            serde_json::json!({"label":label,"generation":generation,"host_identity":identity,
            "time":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).ok()
                .and_then(|time|u64::try_from(time.as_millis()).ok()).unwrap_or(0)}),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    fn fixture() -> (
        tempfile::TempDir,
        std::path::PathBuf,
        std::path::PathBuf,
        u32,
    ) {
        let root = tempfile::tempdir().unwrap();
        let audit = root.path().join("audit");
        let state = root.path().join("module-state");
        std::fs::create_dir(&audit).unwrap();
        std::fs::create_dir(&state).unwrap();
        std::fs::set_permissions(&audit, std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = audit.join("calls");
        std::fs::write(
            &path,
            format!(
                "{}\n",
                serde_json::json!({"marker":MARKER,"arming":"current-arming"})
            ),
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let user = std::fs::metadata(&path).unwrap().uid();
        (root, path, state, user)
    }

    #[test]
    fn host_audit_arms_only_for_an_owned_private_file_outside_module_state() {
        let (_root, path, state, user) = fixture();
        assert!(open(&path, &state, user, MARKER, "current-arming").is_some());
        assert!(open(
            &path,
            &state,
            user.wrapping_add(1),
            MARKER,
            "current-arming"
        )
        .is_none());
        assert!(open(
            &path,
            path.parent().unwrap(),
            user,
            MARKER,
            "current-arming"
        )
        .is_none());
        let link = path.with_file_name("link");
        symlink(&path, &link).unwrap();
        assert!(open(&link, &state, user, MARKER, "current-arming").is_none());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert!(open(&path, &state, user, MARKER, "current-arming").is_none());
    }

    #[test]
    fn host_audit_records_only_dispatch_metadata_without_a_query() {
        let (_root, path, state, user) = fixture();
        let recorder =
            Recorder::new(open(&path, &state, user, MARKER, "current-arming").unwrap()).unwrap();
        recorder.record(7, "POST", "/session/native/abort?password=secret");
        drop(recorder);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let content = std::fs::read_to_string(&path).unwrap();
            if let Some(line) = content.lines().nth(1) {
                let row: serde_json::Value = serde_json::from_str(line).unwrap();
                assert_eq!(row.as_object().unwrap().len(), 4);
                assert_eq!(row["method"], "POST");
                assert_eq!(row["path"], "/session/native/abort");
                assert_eq!(row["generation"], 7);
                assert!(row["time"].is_u64());
                assert!(!content.contains("secret"));
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no passive dispatch evidence"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    #[test]
    fn host_audit_stops_at_its_cap_and_a_failed_writer_drops_its_queue() {
        let (_root, path, state, user) = fixture();
        let original = std::fs::read(&path).unwrap();
        let (queue, receiver) = sync_channel(4);
        queue.send(vec![b'x'; MAX_BYTES]).unwrap();
        drop(queue);
        writer(
            open(&path, &state, user, MARKER, "current-arming").unwrap(),
            receiver,
        );
        assert_eq!(std::fs::read(&path).unwrap(), original);
        let (queue, receiver) = sync_channel(4);
        queue.send(b"call\n".to_vec()).unwrap();
        writer(File::open(&path).unwrap(), receiver);
        assert!(matches!(
            queue.try_send(vec![]),
            Err(std::sync::mpsc::TrySendError::Disconnected(_))
        ));
    }

    #[test]
    fn a_replacement_holder_appends_only_for_the_same_arming() {
        let (_root, path, state, user) = fixture();
        for generation in [1, 2] {
            let recorder =
                Recorder::new(open(&path, &state, user, MARKER, "current-arming").unwrap())
                    .unwrap();
            recorder.record(generation, "POST", "/native/interrupt");
            drop(recorder);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while std::fs::read_to_string(&path).unwrap().lines().count() != generation as usize + 1
            {
                assert!(std::time::Instant::now() < deadline);
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        assert!(open(&path, &state, user, MARKER, "a-new-arming").is_none());
        let rows: Vec<serde_json::Value> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .skip(1)
            .map(|row| serde_json::from_str(row).unwrap())
            .collect();
        assert_eq!(rows[0]["generation"], 1);
        assert_eq!(rows[1]["generation"], 2);
    }

    #[test]
    fn independent_holder_writers_share_one_hard_size_cap() {
        let (_root, path, state, user) = fixture();
        let mut one = open(&path, &state, user, MARKER, "current-arming").unwrap();
        let mut two = open(&path, &state, user, MARKER, "current-arming").unwrap();
        let initial = std::fs::metadata(&path).unwrap().len() as usize;
        assert!(append(&mut one, &vec![b'x'; MAX_BYTES - initial - 1]).unwrap());
        assert!(!append(&mut two, b"too much").unwrap());
        assert!(append(&mut two, b"\n").unwrap());
        assert_eq!(std::fs::metadata(path).unwrap().len(), MAX_BYTES as u64);
    }
}
