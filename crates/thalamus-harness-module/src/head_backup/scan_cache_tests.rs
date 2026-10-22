//! Head backup across the two files: a crash between the store commit and the
//! scan cache commit, and a discarded cache, end to end through a backup pass.
use super::*;
use crate::opencode_rows::scan_file::crash_at;

impl Fixture {
    /// Reopen the participant and backup over the same files, as a restart
    /// does: the engine attaches the cache again and finishes anything a crash
    /// interrupted.
    fn restart(&mut self) {
        let store = self.backup.store.clone();
        let participant = Participant::open(store.clone(), Some(self.rows.clone()))
            .unwrap()
            .map(Arc::new);
        let mut backup = Backup::open(store, self.backup.config.clone(), participant).unwrap();
        backup.set_space(self.backup.space.clone());
        backup.set_source(Arc::new(Heads(vec![self.head.clone()])));
        self.backup = backup;
    }
    fn scan_count(&self, sql: &str) -> i64 {
        self.backup
            .store
            .with_conn(|c| c.query_row(sql, [self.head.reference()], |r| r.get(0)))
            .unwrap()
    }
    fn change_head_message(&self, text: &str) {
        self.database()
            .execute(
                "UPDATE message SET data=?1,time_updated=time_updated+1 WHERE id='msg-head'",
                [format!(
                    r#"{{"role":"assistant","time":{{"completed":1}},"text":"{text}"}}"#
                )],
            )
            .unwrap();
    }
    fn folded_head_message(&self) -> String {
        let p = self.backup.opencode.as_ref().unwrap();
        let (fold, _) = crate::agent_data::container::fold(
            &p.engine,
            &self.full_stream(&self.state().stream),
            &self.head.reference(),
        )
        .unwrap();
        let mut data = String::new();
        fold.visit(|r| {
            if let Record::Row { key, row, .. } = r {
                if key == "msg-head" {
                    data = row["data"].text().unwrap().to_owned();
                }
            }
            Ok(())
        })
        .unwrap();
        data
    }
    fn cut_matches_cache(&self) -> bool {
        self.scan_count(
            "SELECT EXISTS(SELECT 1 FROM main.oc_rows_cut c JOIN scan.oc_rows_hash_cut t ON t.ref=c.ref AND t.cut_id=c.cut_id WHERE c.ref=?1)",
        ) == 1
    }
}

/// The store committed the cut and the process died before the cache did. The
/// restart applies the delta the cache kept, so the change counts as sent once,
/// and the next pass appends nothing.
#[test]
fn backup_commit_interrupted_after_the_store_is_finished_on_restart() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.change_head_message("first change");
    crash_at("commit_store_committed");
    let error = f.backup.tick(&f.door(), 60).unwrap_err();
    assert!(error.to_string().contains("simulated crash"), "{error}");
    assert!(
        !f.cut_matches_cache(),
        "the cache committed before the crash"
    );
    let sent = f.state().stream.length;
    f.restart();
    assert!(f.cut_matches_cache());
    assert_eq!(
        f.scan_count("SELECT COUNT(*) FROM hb_scan_dirty WHERE ref=?1"),
        0
    );
    f.tick(120);
    assert_eq!(f.state().stream.length, sent, "the change was sent twice");
    assert!(f.state().prepared.is_none());
    assert!(f.folded_head_message().contains("first change"));
}

/// Both files committed and the process died before dropping the store's copy
/// of the preparation; nothing is sent again.
#[test]
fn backup_commit_interrupted_after_the_cache_sends_nothing_again() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.change_head_message("second change");
    crash_at("commit_scan_committed");
    f.backup.tick(&f.door(), 60).unwrap_err();
    assert!(f.cut_matches_cache());
    let sent = f.state().stream.length;
    f.restart();
    f.tick(120);
    assert_eq!(f.state().stream.length, sent);
    assert!(f.folded_head_message().contains("second change"));
}

/// The cache recorded a preparation the store never did. The restart drops it,
/// the change is still dirty, and the next pass sends it.
#[test]
fn backup_preparation_interrupted_before_the_store_is_dropped_and_resent() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.change_head_message("third change");
    crash_at("prepare_scan_recorded");
    f.backup.tick(&f.door(), 60).unwrap_err();
    assert_eq!(
        f.scan_count("SELECT COUNT(*) FROM scan.hb_scan_cut WHERE ref=?1"),
        1
    );
    assert_eq!(
        f.scan_count("SELECT COUNT(*) FROM oc_rows_prepare WHERE ref=?1"),
        0
    );
    f.restart();
    assert_eq!(
        f.scan_count("SELECT COUNT(*) FROM scan.hb_scan_cut WHERE ref=?1"),
        0
    );
    assert_eq!(
        f.scan_count("SELECT COUNT(*) FROM scan.hb_scan_delta WHERE ?1 IS NOT NULL"),
        0
    );
    f.tick(120);
    assert!(f.folded_head_message().contains("third change"));
    assert!(f.cut_matches_cache());
}

/// After a high-water scrub the cache is discarded. The head refuses with
/// `backup_baseline_missing`, is paused, and hands Engram nothing new, as when
/// its local state is lost.
#[test]
fn discarded_cache_pauses_the_head_with_baseline_missing() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let remote = f.fake.stream(&f.head.reference(), STREAM);
    let local = f.state().stream.length;
    f.backup
        .store
        .migrate(
            thalamus_high_water::NAMESPACE,
            thalamus_high_water::MIGRATIONS,
        )
        .unwrap();
    f.backup
        .store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO high_water_scrub (generation, at_ms, reason, detail) VALUES (9, 0, 'test', '{}')",
                [],
            )
        })
        .unwrap();
    f.restart();
    f.change_head_message("after the restore");
    let error = f
        .backup
        .tick(&f.door(), BACKSTOP_SECONDS * 2)
        .expect_err("a head without a baseline was backed up");
    assert!(
        error.to_string().contains("backup_baseline_missing"),
        "{error}"
    );
    assert_eq!(
        f.backup.paused(&f.head.reference()).unwrap().as_deref(),
        Some("backup_baseline_missing")
    );
    assert_eq!(f.state().stream.length, local);
    assert_eq!(f.fake.stream(&f.head.reference(), STREAM), remote);
}

/// Abort drops the store's preparation first and the cache's delta second.
/// After a crash between them the engine drops the delta when it opens, before
/// head backup's own startup cleanup, and the change, still dirty, is sent by
/// the next pass.
#[test]
fn abort_interrupted_after_the_store_leaves_the_change_to_send() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.change_head_message("aborted change");
    let reference = f.head.reference();
    let p = f.backup.opencode.as_ref().unwrap().clone();
    p.engine
        .observe_heads(&[(reference.clone(), "head".into())], 1)
        .unwrap();
    let prepared = p
        .engine
        .prepare_changes(&reference, &p.engine.scratch("rows"), false)
        .unwrap()
        .unwrap();
    crash_at("abort_store_committed");
    let error = p.engine.abort(&prepared.token).unwrap_err();
    assert!(error.to_string().contains("simulated crash"), "{error}");
    let leftovers = |f: &Fixture| {
        f.backup
            .store
            .with_conn(|c| {
                c.query_row(
                    "SELECT (SELECT COUNT(*) FROM scan.hb_scan_cut WHERE token=?1)+(SELECT COUNT(*) FROM scan.hb_scan_delta WHERE token=?1)+(SELECT COUNT(*) FROM main.oc_rows_prepare WHERE token=?1)",
                    [&prepared.token],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap()
    };
    assert!(leftovers(&f) > 0);
    assert_eq!(
        f.scan_count("SELECT COUNT(*) FROM oc_rows_prepare WHERE ref=?1"),
        0
    );
    drop(
        Participant::open(f.backup.store.clone(), Some(f.rows.clone()))
            .unwrap()
            .unwrap(),
    );
    assert_eq!(leftovers(&f), 0, "the engine kept an aborted delta");
    f.restart();
    f.tick(120);
    assert!(f.folded_head_message().contains("aborted change"));
    assert!(f.cut_matches_cache());
}
