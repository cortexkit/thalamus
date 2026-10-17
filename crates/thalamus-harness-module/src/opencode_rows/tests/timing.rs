//! Release-only synthetic activation measurements; all files live in TempDirs.
use super::*;

fn receiver() -> Fixture {
    let fixture = Fixture::new();
    fixture.database().execute_batch("DELETE FROM todo; DELETE FROM part; DELETE FROM message; DELETE FROM session; CREATE TABLE project(id TEXT PRIMARY KEY); INSERT INTO project VALUES ('proj');").unwrap();
    fixture
}

fn populate(source: &Fixture, parts: usize) {
    let mut db = source.database();
    let tx = db.transaction().unwrap();
    tx.execute_batch(
        "DELETE FROM todo; DELETE FROM part; DELETE FROM message; DELETE FROM session;",
    )
    .unwrap();
    session(&tx, "ses_root", None, 1);
    let children = parts / 5_000;
    for child in 0..children {
        session(&tx, &format!("child_{child:04}"), Some("ses_root"), 2);
    }
    let payload = serde_json::json!({"type":"text", "text":"x".repeat(5_000)}).to_string();
    {
        let mut message = tx
            .prepare("INSERT INTO message VALUES (?1,?2,?3,?3,?4)")
            .unwrap();
        let mut part = tx
            .prepare("INSERT INTO part VALUES (?1,?2,?3,?4,?4,?5)")
            .unwrap();
        for i in 0..parts {
            let owner = if i / 10 % (children + 1) == children {
                "ses_root".to_owned()
            } else {
                format!("child_{:04}", i / 10 % (children + 1))
            };
            let message_id = format!("msg_{:08}", i / 10);
            if i % 10 == 0 {
                message
                    .execute(params![
                        message_id,
                        owner,
                        i as i64,
                        r#"{"role":"assistant","time":{"created":1,"completed":2}}"#
                    ])
                    .unwrap();
            }
            part.execute(params![
                format!("part_{i:08}"),
                message_id,
                owner,
                i as i64,
                payload
            ])
            .unwrap();
        }
    }
    tx.execute(
        "INSERT INTO todo VALUES ('ses_root','synthetic todo','pending','high',0,1,1)",
        [],
    )
    .unwrap();
    tx.commit().unwrap();
    db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

async fn measure(target: &Fixture, staged: &Staged, parts: usize, run: usize, kind: &str) {
    let start = Instant::now();
    target.engine.activate(staged).await.unwrap();
    let whole = start.elapsed();
    let lock = super::super::activation::LOCK_WINDOW.get();
    let db = target.database();
    assert_eq!(
        db.query_row("SELECT count(*) FROM part", [], |r| r.get::<_, usize>(0))
            .unwrap(),
        parts
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        0
    );
    println!(
        "ACTIVATION_TIMING parts={parts} run={run} kind={kind} lock_s={:.6} whole_s={:.6}",
        lock.as_secs_f64(),
        whole.as_secs_f64()
    );
    std::io::stdout().flush().unwrap();
}

#[tokio::test]
#[ignore = "local release-mode measurement with up to 2 GB of synthetic part payloads"]
#[allow(
    clippy::assertions_on_constants,
    reason = "the ignored measurement must fail at runtime when explicitly run without --release"
)]
async fn activation_lock_window() {
    assert!(
        !cfg!(debug_assertions),
        "run this measurement with --release"
    );
    let sizes = std::env::var("OC_TIMING_PARTS").unwrap_or_else(|_| "5000,50000,400000".into());
    for parts in sizes.split(',').map(|s| s.parse::<usize>().unwrap()) {
        assert!(parts >= 5_000 && parts % 5_000 == 0);
        let source = Fixture::new();
        populate(&source, parts);
        let staging = receiver();
        let first = source.export();
        let base = staging.engine.stage(&first.segment, None).unwrap();
        source.engine.commit(&first.token).unwrap();
        std::fs::remove_file(&first.segment.path).unwrap();
        let payload = serde_json::json!({"type":"text", "text":"y".repeat(5_000)}).to_string();
        source
            .database()
            .execute(
                "UPDATE part SET data=?1,time_updated=time_updated+1",
                [payload],
            )
            .unwrap();
        let next = source.export();
        let replacement = staging.engine.stage(&next.segment, Some(&base)).unwrap();
        source.engine.commit(&next.token).unwrap();
        std::fs::remove_file(&next.segment.path).unwrap();
        println!("ACTIVATION_FIXTURE parts={parts} messages={} children={} payload_bytes={} source_db_bytes={}", parts / 10, parts / 5_000, parts * 5_000, std::fs::metadata(&source.config.database).unwrap().len());
        for run in 1..=3 {
            let target = receiver();
            measure(&target, &base, parts, run, "empty").await;
            // Every part payload changes, so the second measurement must delete
            // and replace the root session and its descendants, not take the
            // fast path for a retry whose rows are already installed unchanged.
            measure(&target, &replacement, parts, run, "replace").await;
            assert!(target
                .database()
                .query_row("SELECT data FROM part LIMIT 1", [], |r| r
                    .get::<_, String>(0))
                .unwrap()
                .contains(&"y".repeat(5_000)));
        }
    }
}
