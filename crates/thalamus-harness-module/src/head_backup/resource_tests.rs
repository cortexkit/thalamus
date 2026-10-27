use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub(super) struct Space(AtomicU64);
impl Space {
    pub(super) fn new(bytes: u64) -> Self {
        Self(AtomicU64::new(bytes))
    }
}
impl resources::FreeSpace for Space {
    fn available(&self, _: &Path) -> Result<u64> {
        Ok(self.0.load(Ordering::Relaxed))
    }
}

struct Outage {
    inner: crate::engram_door::tests::FakeClient,
    failing: Arc<AtomicBool>,
}
impl crate::engram_door::Client for Outage {
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, crate::engram_door::DoorError> {
        if method == "session.admit" && self.failing.load(Ordering::Relaxed) {
            return Err(crate::engram_door::DoorError {
                code: "unavailable".into(),
                expected_offset: None,
                cause: None,
            });
        }
        crate::engram_door::Client::call(&self.inner, method, params)
    }
}
fn outage(f: &Fixture) -> (EngramDoor<Outage>, Arc<AtomicBool>) {
    let failing = Arc::new(AtomicBool::new(true));
    (
        EngramDoor::new(Outage {
            inner: f.fake.client(),
            failing: failing.clone(),
        }),
        failing,
    )
}
fn pending(f: &Fixture) -> u64 {
    f.backup
        .store
        .with_conn(|c| {
            c.query_row("SELECT COALESCE(SUM(end-base),0) FROM hs_spool", [], |r| {
                r.get(0)
            })
        })
        .unwrap()
}
fn notice(f: &Fixture, head: &Head, reason: &str) -> bool {
    f.backup
        .runtime
        .lock()
        .unwrap()
        .notices
        .contains(&format!("{}:{reason}", head.reference()))
}

#[test]
fn low_store_space_skips_background_and_refuses_move_prepare_then_recovers() {
    assert_eq!(resources::DISK_FLOOR, 20 * 1024 * 1024 * 1024);
    for harness in ["opencode", "pi"] {
        let mut f = Fixture::new(harness);
        if harness == "pi" {
            f.pi_file();
        }
        let space = Arc::new(Space::new(resources::DISK_FLOOR - 1));
        f.backup.set_space(space.clone());
        let error = f
            .backup
            .tick(&f.door(), 0)
            .expect_err("low disk space permitted a background spool write");
        assert_eq!(error.to_string(), "head_backup_disk_low");
        assert!(notice(&f, &f.head, "head_backup_disk_low"));
        assert!(f.backup.state(&f.head.reference()).unwrap().is_none());
        assert_eq!(pending(&f), 0);
        let prepare = request("agent_data.prepare", &f.head);
        let door = f.door();
        let error = f
            .backup
            .dispatch(&mut f.ledger, &prepare, &door, |l, d| {
                l.agent_data(&prepare, &Idle, d)
            })
            .unwrap_err();
        assert_eq!(error.code, RefusalCode::Busy);
        assert!(error.message.contains("head_backup_disk_low"));
        space.0.store(resources::DISK_FLOOR, Ordering::Relaxed);
        f.tick(60);
        assert!(f.backup.state(&f.head.reference()).unwrap().is_some());
    }
}

#[test]
fn spool_write_rechecks_space_after_preflight_without_affecting_non_heads() {
    for harness in ["opencode", "pi"] {
        let mut f = Fixture::new(harness);
        if harness == "pi" {
            f.pi_file();
        }
        let space = Arc::new(Space::new(resources::DISK_FLOOR));
        f.backup.set_space(space.clone());
        f.tick(0);
        let state = f.state();
        f.backup.disk_room().unwrap();
        // Available space may fall during a long scan. The byte writer must
        // check again before it creates or extends any head payload files.
        space.0.store(resources::DISK_FLOOR - 1, Ordering::Relaxed);
        let cache = if harness == "opencode" {
            &f.backup.opencode.as_ref().unwrap().engine.digests
        } else {
            &f.backup.digests
        };
        let error = cache
            .writer_for(&state.stream.path, Some(&state.stream), &f.head.reference())
            .err()
            .expect("head spool write ignored falling free space");
        assert_eq!(error.to_string(), "head_backup_disk_low");
        assert_eq!(f.state().stream, state.stream);
        let mut ordinary = cache
            .writer_for(&f.dir.path().join("ordinary-spool"), None, "non-head")
            .unwrap();
        ordinary.write_all(b"legacy non-head bytes").unwrap();
        ordinary.finish().unwrap();
    }
}

#[test]
fn pi_first_copy_and_outage_keep_one_bounded_batch_and_resume_exact_bytes() {
    assert_eq!(resources::HEAD_CAP, 64 * 1024 * 1024);
    let mut f = Fixture::new("pi");
    f.backup.limits = resources::Limits {
        head: 64 * 1024,
        total: 128 * 1024,
    };
    let path = f.pi_file();
    let mut native = fs::OpenOptions::new().append(true).open(&path).unwrap();
    let bytes = vec![b'p'; 32 * 1024];
    for _ in 0..6 {
        native.write_all(&bytes).unwrap();
    }
    let (door, failing) = outage(&f);
    assert!(f.backup.tick(&door, 0).is_err());
    let first = f.state();
    assert!(first.stream.length > 0);
    assert!(first.native_offset < fs::metadata(&path).unwrap().len());
    assert!(first.stream.length <= f.backup.limits.head);
    assert_eq!(pending(&f), first.stream.length);
    // The door outage is not the spool cap: its notice names the failed
    // admission and must not also claim backpressure.
    assert!(!notice(&f, &f.head, "head_backup_backpressure"));
    assert!(notice(&f, &f.head, "head_backup_admission"));
    native.write_all(b"bytes written during outage").unwrap();
    assert!(f.backup.tick(&door, 60).is_err());
    assert_eq!(f.state().stream, first.stream);
    assert_eq!(pending(&f), first.stream.length);
    let prepare = request("agent_data.prepare", &f.head);
    let error = f
        .backup
        .dispatch(&mut f.ledger, &prepare, &door, |l, d| {
            l.agent_data(&prepare, &Idle, d)
        })
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::Busy);
    assert!(error.message.contains("head_backup_admission"));
    assert_eq!(f.state().stream, first.stream);
    let mut reopened = Backup::open(
        f.backup.store.clone(),
        f.backup.config.clone(),
        f.backup.opencode.clone(),
    )
    .unwrap();
    reopened.set_space(f.backup.space.clone());
    reopened.limits = resources::Limits {
        head: f.backup.limits.head,
        total: f.backup.limits.total,
    };
    reopened.set_source(Arc::new(Heads(vec![f.head.clone()])));
    f.backup = reopened;
    f.backup.tick(&door, 90).unwrap();
    assert_eq!(f.state().stream, first.stream);
    failing.store(false, Ordering::Relaxed);
    let mut batches = 1;
    // Small batches still use the real upload path; its final tail waits for the backstop.
    for now in (3..10).map(|tick| tick * 60).chain([4000]) {
        let before = f.state().stream.length;
        f.backup.tick(&door, now).unwrap();
        let appended = f.state().stream.length - before;
        assert!(appended <= f.backup.limits.head);
        batches += usize::from(appended > 0);
    }
    assert!(
        batches >= 3,
        "first copy did not cross several bounded batches"
    );
    assert_eq!(pending(&f), 0);
    let mut restored = Vec::new();
    pi::unwrap(&f.full_stream(&f.state().stream), &mut restored).unwrap();
    assert_eq!(restored, fs::read(path).unwrap());
}

#[test]
fn opencode_first_copy_and_outage_preserve_dirty_rows_and_tombstones() {
    let mut f = Fixture::new("opencode");
    f.backup.limits = resources::Limits {
        head: 64 * 1024,
        total: 128 * 1024,
    };
    let database = f.database();
    let data = format!(
        "{{\"type\":\"text\",\"text\":\"{}\",\"time\":{{\"end\":1}}}}",
        "q".repeat(8 * 1024)
    );
    for id in 0..20 {
        database
            .execute(
                "INSERT INTO part VALUES (?1,'msg-head','head',1,1,?2)",
                params![format!("part-{id:03}"), data],
            )
            .unwrap();
    }
    let (door, failing) = outage(&f);
    assert!(f.backup.tick(&door, 0).is_err());
    let first = f.state();
    assert!(first.stream.length > 0);
    assert!(first.stream.length <= f.backup.limits.head);
    assert!(f.backup.remaining(&f.head, &first).unwrap());
    // These rows must reach the first cut, or later removal would not require a tombstone.
    let first_keys = f.folded_keys();
    assert!(first_keys.contains(&"part-000".to_owned()));
    assert!(first_keys.contains(&"part-002".to_owned()));
    database
        .execute(
            "UPDATE part SET data='changed during outage',time_updated=2 WHERE id='part-000'",
            [],
        )
        .unwrap();
    database
        .execute("DELETE FROM part WHERE id='part-002'", [])
        .unwrap();
    assert!(f.backup.tick(&door, 60).is_err());
    assert_eq!(f.state().stream, first.stream);
    assert_eq!(pending(&f), first.stream.length);
    let mut reopened = Backup::open(
        f.backup.store.clone(),
        f.backup.config.clone(),
        f.backup.opencode.clone(),
    )
    .unwrap();
    reopened.set_space(f.backup.space.clone());
    reopened.limits = resources::Limits {
        head: f.backup.limits.head,
        total: f.backup.limits.total,
    };
    reopened.set_source(Arc::new(Heads(vec![f.head.clone()])));
    f.backup = reopened;
    assert_eq!(f.state().stream, first.stream);
    failing.store(false, Ordering::Relaxed);
    let mut batches = 1;
    for now in (3..10).map(|tick| tick * 60).chain([4000]) {
        let before = f.state().stream.length;
        f.backup.tick(&door, now).unwrap();
        let appended = f.state().stream.length - before;
        assert!(appended <= f.backup.limits.head);
        batches += usize::from(appended > 0);
    }
    assert!(
        batches >= 3,
        "first copy did not cross several bounded batches"
    );
    assert_eq!(pending(&f), 0);
    assert!(!f.backup.remaining(&f.head, &f.state()).unwrap());
    let p = f.backup.opencode.as_ref().unwrap();
    let (fold, _) = crate::agent_data::container::fold(
        &p.engine,
        &f.full_stream(&f.state().stream),
        &f.head.reference(),
    )
    .unwrap();
    let mut parts = std::collections::BTreeMap::new();
    fold.visit(|record| {
        if let Record::Row {
            table, key, row, ..
        } = record
        {
            if table == "part" {
                parts.insert(key, row["data"].clone());
            }
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(parts.len(), 19);
    assert!(!parts.contains_key("part-002"));
    assert_eq!(
        parts["part-000"],
        Cell::Text("changed during outage".into())
    );
    for id in 1..20 {
        if id != 2 {
            assert_eq!(parts[&format!("part-{id:03}")], Cell::Text(data.clone()));
        }
    }
}

#[test]
fn aggregate_backpressure_caps_all_heads_and_resumes_after_drain() {
    assert_eq!(resources::TOTAL_CAP, 512 * 1024 * 1024);
    let mut f = Fixture::new("pi");
    // Scale the same production budget calculation down to exercise several
    // heads and restarts without writing half a gigabyte in every unit run.
    f.backup.limits = resources::Limits {
        head: 16 * 1024,
        total: 32 * 1024,
    };
    let mut heads = Vec::new();
    let mut paths = Vec::new();
    for i in 0..4 {
        let head = Head {
            name: format!("head-{i}"),
            native_id: format!("head-{i}"),
            ..f.head.clone()
        };
        let folder = pi::project_directory(
            f.backup.config.pi_sessions.as_deref().unwrap(),
            &head.project_root,
        );
        fs::create_dir_all(&folder).unwrap();
        let path = folder.join(format!("time_{}.jsonl", head.native_id));
        fs::write(
            &path,
            format!(
                "{}\n{}",
                json!({"type":"session","id":head.native_id,"cwd":head.project_root}),
                "x".repeat(48 * 1024)
            ),
        )
        .unwrap();
        heads.push(head);
        paths.push(path);
    }
    f.backup.set_source(Arc::new(Heads(heads.clone())));
    let (door, failing) = outage(&f);
    let result = f.backup.tick(&door, 0);
    assert!(
        pending(&f) <= f.backup.limits.total,
        "aggregate suffix cap exceeded"
    );
    assert!(result.is_err());
    for head in &heads {
        if let Some(state) = f.backup.state(&head.reference()).unwrap() {
            assert!(
                state.stream.length <= f.backup.limits.head,
                "per-head batch cap exceeded"
            );
        }
    }
    assert!(heads
        .iter()
        .any(|h| f.backup.state(&h.reference()).unwrap().is_none()
            && notice(&f, h, "head_backup_backpressure")));
    let held = pending(&f);
    assert!(f.backup.tick(&door, 60).is_err());
    assert_eq!(pending(&f), held);
    failing.store(false, Ordering::Relaxed);
    for tick in 2..10 {
        f.backup.tick(&door, tick * 60).unwrap();
    }
    f.backup.tick(&door, 4000).unwrap();
    assert_eq!(pending(&f), 0);
    for (head, path) in heads.iter().zip(paths) {
        let bytes = f.fake.stream(&head.reference(), STREAM);
        let stream_path = f.dir.path().join(format!("restored-{}", head.native_id));
        fs::write(&stream_path, &bytes).unwrap();
        let segment = Segment {
            path: stream_path,
            length: bytes.len() as u64,
            sha256: thalamus_harness::agent_data::digest(&bytes),
        };
        let mut restored = Vec::new();
        pi::unwrap(&segment, &mut restored).unwrap();
        assert_eq!(restored, fs::read(path).unwrap());
    }
}
