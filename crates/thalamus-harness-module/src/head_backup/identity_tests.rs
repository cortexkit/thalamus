use super::*;

struct Seam;
impl Seam {
    fn new(device: u64, inode: u64) -> Self {
        crate::spool_digest::identity_seam(device, inode);
        Self
    }
}
impl Drop for Seam {
    fn drop(&mut self) {
        crate::spool_digest::clear_identity_seam();
    }
}
fn legacy(f: &Fixture, inode: u64) {
    let mut state = f.state();
    state.native_identity = Some(format!("16777233:{inode}"));
    f.backup.save(&f.head.reference(), &state).unwrap();
}
fn grow(path: &Path) {
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(b"\nmore bytes\n")
        .unwrap();
}

pub(super) fn before_pause_detail_migration(f: &Fixture) {
    f.backup.store.with_conn(|c| c.execute_batch("DROP TRIGGER hb_pause_detail_insert; DROP TRIGGER hb_pause_detail_delete; DROP TABLE hb_pause_detail; DROP TABLE hb_retry; DELETE FROM cortexkit_schema_version WHERE namespace='harness_head_backup_pause_detail';")).unwrap();
}

#[test]
fn device_change_migrates_legacy_identity_and_continues() {
    let _seam = Seam::new(16777233, 8931429);
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    legacy(&f, 8931429);
    crate::spool_digest::identity_seam(16777231, 8931429);
    grow(&path);
    f.tick(BACKSTOP_SECONDS + CHECK_SECONDS);
    assert!(f
        .state()
        .native_identity
        .unwrap()
        .starts_with("v2:unix:8931429:"));
    assert!(f.backup.paused(&f.head.reference()).unwrap().is_none());
    assert_eq!(f.state().native_offset, fs::metadata(path).unwrap().len());
}

#[test]
fn new_identity_ignores_device_but_rejects_replacement_inode() {
    let _seam = Seam::new(16777233, 42);
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let identity = f.state().native_identity;
    crate::spool_digest::identity_seam(16777231, 42);
    grow(&path);
    f.tick(BACKSTOP_SECONDS + CHECK_SECONDS);
    assert_eq!(f.state().native_identity, identity);
    crate::spool_digest::identity_seam(16777231, 43);
    assert!(f
        .backup
        .tick(&f.door(), BACKSTOP_SECONDS * 2 + CHECK_SECONDS * 2)
        .unwrap_err()
        .to_string()
        .contains("pi_session_rewritten"));
    assert_eq!(
        f.backup.paused(&f.head.reference()).unwrap().as_deref(),
        Some("pi_session_rewritten")
    );
}

#[test]
fn legacy_matching_inode_changed_content_is_paused_even_with_same_stamp() {
    let _seam = Seam::new(16777233, 42);
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    f.tick(0);
    legacy(&f, 42);
    let modified = fs::metadata(&path).unwrap().modified().unwrap();
    let mut bytes = fs::read(&path).unwrap();
    let index = bytes.windows(4).position(|b| b == b"2026").unwrap();
    bytes[index + 3] = b'7';
    fs::write(&path, bytes).unwrap();
    File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(modified))
        .unwrap();
    crate::spool_digest::identity_seam(16777231, 42);
    let evidence = source::NativeEvidence {
        store: Some(f.backup.store.clone()),
        opencode: None,
        pi_sessions: f.backup.config.pi_sessions.clone(),
    };
    assert!(source::SessionEvidence::matches(
        &evidence,
        Path::new(&f.head.project_root),
        "pi",
        "head"
    )
    .unwrap_err()
    .to_string()
    .contains("guard mismatch"));
    assert_eq!(
        f.backup.paused(&f.head.reference()).unwrap().as_deref(),
        Some("pi_session_rewritten")
    );
}

#[test]
fn startup_lifts_device_pause_but_keeps_real_rewrite_paused() {
    for replacement in [false, true] {
        let _seam = Seam::new(16777233, 42);
        let mut f = Fixture::new("pi");
        f.pi_file();
        f.tick(0);
        legacy(&f, 42);
        f.backup
            .pause(
                &f.head.reference(),
                "pi_session_rewritten",
                "old device mismatch",
                123,
            )
            .unwrap();
        crate::spool_digest::identity_seam(16777231, if replacement { 43 } else { 42 });
        let backup = f.reopen();
        assert_eq!(
            backup.paused(&f.head.reference()).unwrap().is_some(),
            replacement
        );
        if !replacement {
            assert!(backup
                .state(&f.head.reference())
                .unwrap()
                .unwrap()
                .native_identity
                .unwrap()
                .starts_with("v2:unix:"));
        }
    }
}

#[test]
fn pause_detail_survives_restart_and_rollback_writes() {
    let mut f = Fixture::new("opencode");
    f.backup
        .pause(
            &f.head.reference(),
            "head_backup_lease_refused",
            "session door code=lease_denied; cause=writer_fold_failed: storage_ceiling_exceeded",
            123,
        )
        .unwrap();
    let backup = f.reopen();
    let pauses = backup.pause_status().unwrap();
    assert_eq!(pauses[0]["started_at"], 123);
    assert!(pauses[0]["cause"]
        .as_str()
        .unwrap()
        .contains("storage_ceiling_exceeded"));
    let request = request("agent_data.status", &f.head);
    let door = f.door();
    let status = backup
        .dispatch(&mut f.ledger, &request, &door, |l, d| {
            l.agent_data(&request, &Idle, d)
        })
        .unwrap();
    assert_eq!(status["head_backup"]["paused"], pauses);
    backup
        .store
        .with_conn(|c| {
            assert_eq!(c.prepare("SELECT * FROM hb_pause")?.column_count(), 2);
            // This is the deployed binary's positional write, not a named-column proxy.
            c.execute(
                "INSERT OR REPLACE INTO hb_pause VALUES (?1,?2)",
                params![f.head.reference(), "head_backup_taken_over"],
            )?;
            Ok(())
        })
        .unwrap();
    let backup = f.reopen();
    let pauses = backup.pause_status().unwrap();
    assert_eq!(pauses[0]["code"], "head_backup_taken_over");
    assert!(pauses[0]["started_at"].is_i64());
    assert_eq!(
        pauses[0]["cause"],
        "pause written without detail by an older build"
    );
    // The old migration namespace still has its exact deployed statements and
    // version. A rollback must not see a newer version in its own namespace.
    assert!(!backup
        .store
        .migrate(
            "harness_head_backup_policy",
            &[Migration {
                version: 1,
                statements: "CREATE TABLE hb_pause(ref TEXT PRIMARY KEY,code TEXT NOT NULL);"
            }]
        )
        .unwrap()
        .store_ahead());
}

#[test]
fn preexisting_pause_backfill_preserves_unknown_time_and_cause() {
    let f = Fixture::new("opencode");
    before_pause_detail_migration(&f);
    f.backup
        .store
        .with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO hb_pause VALUES (?1,'head_backup_lease_refused')",
                [f.head.reference()],
            )?;
            Ok(())
        })
        .unwrap();
    let backup = f.reopen();
    let pauses = backup.pause_status().unwrap();
    assert!(pauses[0]["started_at"].is_null());
    assert_eq!(
        pauses[0]["cause"],
        "pause predates detail recording; original time and cause unknown"
    );
    assert!(backup.old_lease_pause(&f.head.reference()).unwrap());
}
