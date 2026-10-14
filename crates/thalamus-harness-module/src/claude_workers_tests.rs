use super::*;
use crate::tests::scratch::scratch;
use std::sync::atomic::{AtomicU64, Ordering};
use thalamus_harness_claude::runner::Clock;

struct FakeClock(AtomicU64);
impl Clock for FakeClock {
    fn now(&self) -> Timestamp {
        Timestamp(self.0.load(Ordering::SeqCst))
    }
}
struct Fixture {
    home: PathBuf,
    workers: Workers,
    clock: FakeClock,
}
impl Fixture {
    fn new() -> Self {
        let home = scratch("claude-retention").canonicalize().unwrap();
        let workers = Workers::open(&home.join("thalamus-harness")).unwrap();
        Self {
            home,
            workers,
            clock: FakeClock(AtomicU64::new(1000)),
        }
    }
    fn time(&self, ms: u64) {
        self.clock.0.store(ms, Ordering::SeqCst);
    }
    fn collect(&mut self) {
        self.workers.collect(self.clock.now()).unwrap();
    }
    fn ack(&self, id: &str, at: u64) {
        private_dir(self.workers.ack.parent().unwrap()).unwrap();
        fs::write(&self.workers.ack, format!("{{\"version\": 1, \"read_through\": [{{\"worker_id\": \"{id}\", \"at_ms\": {at}}}]}}\n")).unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.home);
    }
}

#[test]
fn roots_bytes_match_astrocyte_v1_example() {
    let roots = Roots { version: 1, roots: vec![Root {
        worker_id: "w-0123456789abcdef0123456789abcdef".into(),
        path: "/Users/me/.local/share/cortexkit/thalamus-harness/claude-workers/w-0123456789abcdef0123456789abcdef".into(),
        work_class: "claude-code-worker".into(), state: "active".into(), done_at_ms: None, account_ref: None,
    }] };
    let expected = "{\n  \"version\": 1,\n  \"roots\": [\n    {\n      \"worker_id\": \"w-0123456789abcdef0123456789abcdef\",\n      \"path\": \"/Users/me/.local/share/cortexkit/thalamus-harness/claude-workers/w-0123456789abcdef0123456789abcdef\",\n      \"work_class\": \"claude-code-worker\",\n      \"state\": \"active\",\n      \"done_at_ms\": null,\n      \"account_ref\": null\n    }\n  ]\n}\n";
    let mut f = Fixture::new();
    f.workers.save(roots).unwrap();
    let bytes = fs::read(f.workers.parent.join("roots.json")).unwrap();
    assert_eq!(bytes, expected.as_bytes());
}
#[test]
fn roots_replace_atomically_without_changing_open_reader() {
    use std::io::Read;
    use std::os::unix::fs::MetadataExt;
    let mut f = Fixture::new();
    let root = f.workers.create().unwrap();
    let path = f.workers.parent.join("roots.json");
    let old_bytes = fs::read(&path).unwrap();
    let mut reader = fs::File::open(&path).unwrap();
    let inode = reader.metadata().unwrap().ino();
    f.workers.done(&root.worker_id, f.clock.now()).unwrap();
    let mut retained = Vec::new();
    reader.read_to_end(&mut retained).unwrap();
    assert_eq!(
        retained, old_bytes,
        "an open Astrocyte reader must keep the complete previous generation"
    );
    assert_ne!(inode, fs::metadata(&path).unwrap().ino());
    assert_eq!(fs::read(&path).unwrap(), {
        let mut b = serde_json::to_vec_pretty(&f.workers.roots).unwrap();
        b.push(b'\n');
        b
    });
    assert_eq!(fs::read_dir(&f.workers.parent).unwrap().count(), 2);
}
#[test]
fn worker_retention_requires_ack_and_hour_since_done() {
    let mut f = Fixture::new();
    let root = f.workers.create().unwrap();
    f.time(WEEK_MS * 2);
    f.collect();
    assert!(root.path.exists(), "active roots never expire");
    f.time(1000);
    f.workers.done(&root.worker_id, f.clock.now()).unwrap();
    // An early ack does not shorten the post-exit minimum, and no ack does not
    // shorten the seven-day cap even after the minimum has passed.
    f.time(1000 + HOUR_MS);
    f.collect();
    assert!(root.path.exists(), "no ack: retain past one hour");
    f.ack(&root.worker_id, 1000);
    f.time(1000 + HOUR_MS - 1);
    f.collect();
    assert!(root.path.exists());
    f.time(1000 + HOUR_MS);
    f.collect();
    assert!(!root.path.exists());
    assert!(f.workers.roots.roots.is_empty());
}
#[test]
fn late_ack_deletes_immediately_and_no_ack_caps_at_seven_days() {
    let mut f = Fixture::new();
    let late = f.workers.create().unwrap();
    let absent = f.workers.create().unwrap();
    f.workers.done(&late.worker_id, f.clock.now()).unwrap();
    f.workers.done(&absent.worker_id, f.clock.now()).unwrap();
    f.time(1000 + WEEK_MS - 1);
    f.collect();
    assert!(late.path.exists());
    assert!(absent.path.exists());
    f.ack(&late.worker_id, f.clock.now().0);
    f.collect();
    assert!(!late.path.exists());
    assert!(absent.path.exists());
    f.time(1000 + WEEK_MS);
    f.collect();
    assert!(!absent.path.exists());
    assert!(Workers::open(&f.home.join("thalamus-harness"))
        .unwrap()
        .roots
        .roots
        .is_empty());
}
#[test]
fn malformed_ack_does_not_grant_and_recovery_preserves_done_time() {
    let mut f = Fixture::new();
    let root = f.workers.create().unwrap();
    f.workers.recover(f.clock.now()).unwrap();
    f.time(1000 + HOUR_MS);
    f.workers.recover(f.clock.now()).unwrap();
    assert_eq!(f.workers.roots.roots[0].done_at_ms, Some(1000));
    private_dir(f.workers.ack.parent().unwrap()).unwrap();
    fs::write(&f.workers.ack, "broken").unwrap();
    f.collect();
    assert!(root.path.exists());
}
#[test]
fn roots_refuse_symlink_escape() {
    let mut f = Fixture::new();
    let root = f.workers.create().unwrap();
    fs::remove_dir(&root.path).unwrap();
    std::os::unix::fs::symlink(&f.home, &root.path).unwrap();
    assert!(f.workers.collect(Timestamp(WEEK_MS)).is_err());
    assert!(Workers::open(&f.home.join("thalamus-harness")).is_err());
}
