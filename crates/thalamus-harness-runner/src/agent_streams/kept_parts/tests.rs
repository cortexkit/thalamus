use super::*;
use cortexkit_role_llm_runner::display::{DisplayPart, DisplayRow, TextPart};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const SESSION: &str = "11111111111111111111111111111111";
const PART: &str = "33333333333333333333333333333333";

fn engram() -> SpawnIdentity {
    SpawnIdentity {
        incarnation: "test".into(),
        spawn: 1,
    }
}

fn held(engram: &SpawnIdentity) -> HeldPart<'_> {
    HeldPart {
        engram,
        container: SESSION,
        part: PART,
        lifetime: "inc_one",
    }
}

#[test]
fn kept_part_cleanup_log_does_not_name_the_workspace() {
    let text = super::super::tests::capture_log(|| {
        failed_cleanup(
            Path::new("/private/kept-parts/workspace"),
            &io::Error::new(
                io::ErrorKind::PermissionDenied,
                "could not unlink /private/message.md",
            ),
        );
    });
    assert!(text.contains("could not remove the earlier-part workspace"));
    assert!(text.contains("permission_denied"));
    assert!(!text.contains("/private/"));
}

enum Show {
    Readable,
    Missing,
    Unknown,
    Refusal,
    Gone,
}

struct Backup {
    bytes: Vec<u8>,
    digest: String,
    show: Mutex<Show>,
    reads: Mutex<Vec<u64>>,
    deny_after: Option<u64>,
}

impl Backup {
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            digest: hex(&Sha256::digest(&bytes)),
            bytes,
            show: Mutex::new(Show::Readable),
            reads: Mutex::default(),
            deny_after: None,
        }
    }
}

#[async_trait::async_trait]
impl Transport for Backup {
    fn fragment_capability(&self) -> super::super::door::FragmentCapability {
        super::super::door::FragmentCapability::Provided(engram())
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        let start = 173;
        let end = start + self.bytes.len() as u64;
        match method {
            "session.fragments" => {
                if params["after"].is_null() {
                    return Ok(json!({"rows": [], "nextAfter": "second page"}));
                }
                assert_eq!(params["after"], "second page");
                let readable = match &*self.show.lock().unwrap() {
                    Show::Readable => json!(true),
                    Show::Missing => return Ok(json!({"rows": [], "nextAfter": null})),
                    Show::Unknown => json!({"code": "deletion_unknown"}),
                    Show::Refusal => return Err(DoorError::new("unavailable", "door offline")),
                    Show::Gone => return Err(DoorError::new("fragment_gone", "fragment_gone")),
                };
                Ok(json!({"rows": [{
                    "sessionRef": SESSION, "part": PART, "start": start, "end": end, "digest": self.digest,
                    "header": {}, "lifetime": "inc_one", "held_since_ms": 4, "readable": readable,
                    "reason": "unproven_gap", "missing": {"from": end, "to": null}
                }], "nextAfter": null}))
            }
            "session.fragment_read" => {
                assert_eq!(params["sessionRef"], SESSION);
                assert_eq!(params["part"], PART);
                assert_eq!(params["limit"], PAYLOAD_CAP);
                let from = params["start"].as_u64().unwrap();
                self.reads.lock().unwrap().push(from);
                if self.deny_after.is_some_and(|offset| from >= offset) {
                    return Err(DoorError::new("fragment_gone", "fragment_gone"));
                }
                let to = end.min(from + PAYLOAD_CAP as u64);
                let bytes = hex(&self.bytes[(from - start) as usize..(to - start) as usize]);
                Ok(json!({"bytes": bytes, "fromOffset": from, "endOffset": to, "streamEnd": end}))
            }
            "session.fragment_drop" => {
                assert_eq!(params, json!({"sessionRef": SESSION, "part": PART}));
                *self.show.lock().unwrap() = Show::Missing;
                Ok(json!({"dropped": true}))
            }
            _ => panic!("unexpected call: {method}"),
        }
    }
}

fn files(root: &Path, backup: Backup) -> (KeptParts<Backup>, Arc<Backup>) {
    let backup = Arc::new(backup);
    let mut files = KeptParts::open(root, Door::new(backup.clone())).unwrap();
    files.available = |_| Ok(u64::MAX);
    (files, backup)
}

async fn save(files: &KeptParts<Backup>) -> Result<SavedFile, DoorError> {
    files
        .save(
            held(&engram()),
            "Example",
            false,
            |_, spool, _, transcript| {
                assert_eq!(std::fs::read(spool.path()).unwrap(), b"native");
                let row = DisplayRow::new(
                    "assistant",
                    vec![DisplayPart::Text(TextPart::new("0", "Stored words."))],
                );
                transcript.append(&row, None, |_| None).map_err(io_error)
            },
        )
        .await
}

fn empty(root: &Path) -> bool {
    std::fs::read_dir(root.join("kept-parts"))
        .unwrap()
        .next()
        .is_none()
}

#[tokio::test]
async fn kept_parts_refuse_a_digest_mismatch_and_remove_the_workspace() {
    let root = tempfile::tempdir().unwrap();
    let mut backup = Backup::new(b"native".to_vec());
    backup.digest = "00".repeat(32);
    let (files, _) = files(root.path(), backup);
    assert_eq!(
        save(&files).await.unwrap_err().code,
        "fragment_digest_mismatch"
    );
    assert!(empty(root.path()));
}

#[tokio::test]
async fn kept_parts_refusal_on_third_piece_removes_the_workspace() {
    let root = tempfile::tempdir().unwrap();
    let mut backup = Backup::new(vec![b'x'; 2 * PAYLOAD_CAP + 1]);
    backup.deny_after = Some(173 + 2 * PAYLOAD_CAP as u64);
    let (files, backup) = files(root.path(), backup);
    assert_eq!(save(&files).await.unwrap_err().code, "fragment_gone");
    assert_eq!(
        *backup.reads.lock().unwrap(),
        [173, 173 + PAYLOAD_CAP as u64, 173 + 2 * PAYLOAD_CAP as u64]
    );
    assert!(empty(root.path()));
}

#[tokio::test]
async fn kept_parts_require_twice_the_range_and_the_private_work_reserve() {
    let root = tempfile::tempdir().unwrap();
    let (mut files, backup) = files(root.path(), Backup::new(b"native".to_vec()));
    files.available = |_| Ok((512 << 20) + 11);
    let error = save(&files).await.unwrap_err();
    assert_eq!(error.code, "storage_full");
    assert_eq!(error.detail_u64("needed_bytes"), Some((512 << 20) + 12));
    assert!(backup.reads.lock().unwrap().is_empty());
    assert!(empty(root.path()));
}

#[tokio::test]
async fn kept_parts_remove_staged_output_on_write_failure() {
    let root = tempfile::tempdir().unwrap();
    let (files, _) = files(root.path(), Backup::new(b"native".to_vec()));
    let error = files
        .save(
            held(&engram()),
            "Example",
            false,
            |dir, _, _, transcript| {
                let row = DisplayRow::new(
                    "assistant",
                    vec![DisplayPart::Text(TextPart::new("0", "Already staged."))],
                );
                transcript.append(&row, None, |_| None).unwrap();
                std::fs::write(dir.join("unfinished"), "not published").unwrap();
                Err(io_error(io::Error::from(io::ErrorKind::StorageFull)))
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "storage_full");
    assert!(empty(root.path()));
}

#[tokio::test]
async fn kept_parts_relist_and_remove_the_file_after_a_remote_deletion() {
    let root = tempfile::tempdir().unwrap();
    let (files, backup) = files(root.path(), Backup::new(b"native".to_vec()));
    let saved = save(&files).await.unwrap();
    assert!(!empty(root.path()));
    let mut body = vec![0; saved.size as usize];
    let count = files
        .read(held(&engram()), &saved.sha256, 0, &mut body)
        .await
        .unwrap();
    assert_eq!(count as u64, saved.size);
    assert_eq!(saved.sha256, hex(&Sha256::digest(&body)));
    for (state, code) in [
        (Show::Unknown, "kept_part_unreadable"),
        (Show::Refusal, "unavailable"),
    ] {
        *backup.show.lock().unwrap() = state;
        let refusal = files
            .read(held(&engram()), &saved.sha256, 0, &mut body)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, code);
        if code == "kept_part_unreadable" {
            assert_eq!(refusal.detail, Some(json!({"code":"deletion_unknown"})));
        }
        assert!(!empty(root.path()));
    }
    *backup.show.lock().unwrap() = Show::Missing;
    assert_eq!(save(&files).await.unwrap_err().code, "fragment_gone");
    assert!(empty(root.path()));
    assert_eq!(*backup.reads.lock().unwrap(), [173]);
}

#[tokio::test]
async fn kept_parts_remove_stale_bytes_when_a_file_read_is_refused_as_gone() {
    let root = tempfile::tempdir().unwrap();
    let (files, backup) = files(root.path(), Backup::new(b"native".to_vec()));
    let saved = save(&files).await.unwrap();
    *backup.show.lock().unwrap() = Show::Gone;
    let mut buffer = [1];
    assert_eq!(
        files
            .read(held(&engram()), &saved.sha256, 0, &mut buffer)
            .await
            .unwrap_err()
            .code,
        "fragment_gone"
    );
    assert_eq!(buffer, [1]);
    assert!(empty(root.path()));
}

#[cfg(unix)]
#[tokio::test]
async fn kept_parts_publish_only_an_owner_readable_file() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let (files, _) = files(root.path(), Backup::new(b"native".to_vec()));
    save(&files).await.unwrap();
    let mut entries = std::fs::read_dir(&files.root).unwrap();
    let file = entries.next().unwrap().unwrap().path();
    assert!(entries.next().is_none());
    assert_eq!(file.extension().unwrap(), "md");
    assert_eq!(
        std::fs::metadata(file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::metadata(&files.root).unwrap().permissions().mode() & 0o777,
        0o700
    );
}

#[tokio::test(start_paused = true)]
async fn kept_parts_expire_after_the_last_read_not_the_save() {
    let root = tempfile::tempdir().unwrap();
    let (files, _) = files(root.path(), Backup::new(b"native".to_vec()));
    let saved = save(&files).await.unwrap();
    tokio::time::advance(Duration::from_secs(30 * 60)).await;
    assert_eq!(
        files
            .read(held(&engram()), &saved.sha256, 0, &mut [0])
            .await
            .unwrap(),
        1
    );
    tokio::time::advance(Duration::from_secs(30 * 60 + 1)).await;
    assert!(!empty(root.path()));
    tokio::time::advance(Duration::from_secs(30 * 60)).await;
    tokio::task::yield_now().await;
    assert!(empty(root.path()));
}

#[tokio::test]
async fn kept_parts_drop_and_start_clear_only_their_own_directory() {
    let root = tempfile::tempdir().unwrap();
    let (files, backup) = files(root.path(), Backup::new(b"native".to_vec()));
    let sibling = root.path().join("other-file");
    std::fs::write(&sibling, b"leave me").unwrap();
    save(&files).await.unwrap();
    assert!(files.drop_part(held(&engram())).await.unwrap());
    assert!(empty(root.path()));
    std::fs::write(files.root.join("interrupted"), b"prior process").unwrap();
    drop(files);
    KeptParts::open(root.path(), Door::new(backup)).unwrap();
    assert!(empty(root.path()));
    assert_eq!(std::fs::read(sibling).unwrap(), b"leave me");
}

#[tokio::test]
async fn kept_parts_dates_follow_the_local_day_and_omit_the_sealed_prefix() {
    let root = tempfile::tempdir().unwrap();
    let (files, _) = files(root.path(), Backup::new(b"native".to_vec()));
    let files = files.with_test_zone(jiff::tz::TimeZone::get("America/Los_Angeles").unwrap());
    let saved = files
        .save(held(&engram()), "Example", true, |_, _, _, transcript| {
            let row = DisplayRow::new(
                "assistant",
                vec![DisplayPart::Text(TextPart::new("0", "Stored words."))],
            );
            transcript
                .append(&row, Some(1_767_225_600_000), |_| None)
                .map_err(io_error)
        })
        .await
        .unwrap();
    let mut buffer = vec![0; saved.size as usize];
    files
        .read(held(&engram()), &saved.sha256, 0, &mut buffer)
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8(buffer).unwrap(),
        concat!(
            "# Earlier messages (Example): 2025-12-31 to 2025-12-31\n\n",
            "Sealed history before this part is not included.\n\n",
            "## Assistant — 2025-12-31 16:00:00 -08:00\n\nStored words.\n\n",
            "Messages are missing after this point.\n"
        )
    );
}
