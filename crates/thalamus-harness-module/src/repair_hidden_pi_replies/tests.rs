use super::*;
use crate::{sqlite_integer::read_u64, RunnerAssembly, StoreAssembly};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::{
    io::Write,
    sync::{atomic::Ordering, Arc},
};
use thalamus_harness_runner::runner::{
    compaction::rig::{mid, pi_row, Rig, Shape},
    host::Host,
    store::{
        entries::{EntryInput, SourceCheckpoint},
        entry_codec,
        harness_content::ContentLocator,
        Store,
    },
    test_providers::{attach_to_runner, transcript_changes},
    Runner,
};

mod online;

const OLD: usize = 1;
const SEALED: usize = 2;
const CUT: usize = 3;
const TAIL: usize = 4;
const OLD_ORDINAL: u64 = 2;
const VERSION: u64 = 17;

struct Fixture {
    dir: tempfile::TempDir,
    key: String,
    line: String,
    journal: PathBuf,
    original: Vec<Value>,
}

impl Fixture {
    async fn new() -> (Self, Rig) {
        Self::with_second_stale(false).await
    }

    async fn with_second_stale(second_stale: bool) -> (Self, Rig) {
        let original = vec![
            pi_row(0, 1000, json!({"role":"user","content":"first prompt"})),
            error_reply(OLD),
            error_reply(SEALED),
            pi_row(CUT, 4000, json!({"role":"user","content":"cut here"})),
            pi_row(TAIL, 5000, json!({"role":"user","content":"after the cut"})),
        ];
        let mut host_rows = original.clone();
        if !second_stale {
            host_rows[SEALED] = hidden(&original[SEALED]);
        }
        crate::runner_assembly::use_for_stand_in();
        let rig = Rig::new(Shape::Pi, host_rows.clone()).await;
        let mut record = rig.runner.session(&rig.key).unwrap().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("pi.jsonl");
        let mut file = std::fs::File::create(&journal).unwrap();
        writeln!(
            file,
            "{}",
            json!({"type":"session","version":3,"id":record.session,"cwd":"/fixture"})
        )
        .unwrap();
        for row in &original {
            writeln!(file, "{row}").unwrap();
        }
        writeln!(file, "{}", hide("hide-sealed", &mid(TAIL), SEALED)).unwrap();
        drop(file);

        let fixture = Self {
            dir,
            key: rig.key.clone(),
            line: record.lineage.clone(),
            journal,
            original,
        };
        let (db, ledger) = crate::tests::open(&fixture.path());
        let store = Store::open(db.clone()).unwrap();
        let locator = ContentLocator::Pi {
            file: fixture.journal.clone(),
            session: record.session.clone(),
        };
        record.content = Some(locator.clone());
        store
            .write(&fixture.key, |tx| {
                tx.put_session(&record, 1_000_000)?;
                tx.put_content_locator(&locator)?;
                tx.create_lineage(&fixture.line)?;
                let codec = entry_codec::for_harness("pi")?;
                for value in &host_rows {
                    let entry = codec.decode(value);
                    tx.append_entries_as(
                        codec.profile(),
                        &fixture.line,
                        &[EntryInput {
                            mid: entry.mid.unwrap(),
                            raw: &value.to_string(),
                            written_at: entry.created,
                            role: entry.role.unwrap(),
                            parent_mid: None,
                            origin: entry.origin,
                            host_semantic_digest: &entry.semantic_digest,
                            entry_digest: &entry.content_digest,
                            run_id: None,
                            delivered_as: None,
                            anchor_mid: None,
                            tag_rendered: false,
                        }],
                        SourceCheckpoint::default(),
                    )?;
                }
                Ok(())
            })
            .unwrap();
        db.with_conn_fenced(|tx| {
            tx.execute("UPDATE harness_runner_session SET record=json_set(record,'$.history_version',?2) WHERE session_ref=?1", params![fixture.key, VERSION as i64])?;
            let m = mid(OLD);
            let decoded = entry_codec::for_harness("pi")?.decode(&fixture.original[OLD]);
            let parts = decoded.native_parts.unwrap();
            assert_eq!(parts.len(), 2);
            for p in parts {
                tx.execute(
                    "INSERT INTO harness_runner_entry_part VALUES (?1,?2,?3,?4,?5,?4,?6)",
                    params![fixture.key, fixture.line, m, p.wire as i64, p.id, p.digest],
                )?;
                tx.execute(
                    "INSERT INTO runner_part_number VALUES (?1,?2,100,?3,?4)",
                    params![fixture.key, 100 + p.wire as i64, m, p.id],
                )?;
            }
            let views = json!({"base": {"through":mid(CUT), "ordinal":CUT + 1, "checkpoint":20}});
            tx.execute(
                "INSERT INTO runner_compaction_session VALUES (?1,?2,'{\"seq\":0}','{}')",
                params![fixture.key, views.to_string()],
            )?;
            Ok(())
        })
        .unwrap();
        ledger
            .lock()
            .unwrap()
            .high_water()
            .unwrap()
            .close()
            .unwrap();
        drop((store, db, ledger));
        (fixture, rig)
    }

    fn hide_old(&self) {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.journal)
            .unwrap();
        writeln!(file, "{}", hide("hide-old", "hide-sealed", OLD)).unwrap();
    }

    fn path(&self) -> PathBuf {
        self.dir.path().join("store.db")
    }

    fn args(&self, apply: bool) -> Args {
        Args {
            data: self.dir.path().to_owned(),
            session: self.key.clone(),
            apply,
        }
    }

    fn inspect(&self) -> Repair {
        let conn = open_read_only(&self.path()).unwrap();
        Repair::inspect(&conn, &self.key, crate::runner_assembly::adapters()).unwrap()
    }

    fn run(&self, apply: bool) -> String {
        let mut out = Vec::new();
        repair(&self.args(apply), &mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    fn sql(&self, sql: &str) {
        Connection::open(self.path())
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }

    fn live_runner(&self, rig: &Rig) -> (Arc<Runner>, Arc<thalamus_high_water::HighWater>) {
        let (db, ledger) = crate::tests::open(&self.path());
        let high_water = ledger.lock().unwrap().high_water().unwrap();
        let hosts = [("pi".to_owned(), rig.host.clone() as Arc<dyn Host>)].into();
        let runner = Runner::with_hosts_and_clock(
            db.clone(),
            high_water.clone(),
            ledger,
            hosts,
            None,
            Arc::new(|| 10_000_000),
        )
        .unwrap();
        attach_to_runner(&runner, &db, &rig.mc);
        (runner, high_water)
    }

    fn count(&self, table: &str) -> u64 {
        open_read_only(&self.path())
            .unwrap()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| {
                read_u64(r, 0)
            })
            .unwrap()
    }
}

fn error_reply(n: usize) -> Value {
    pi_row(
        n,
        (n as u64 + 1) * 1000,
        json!({"role":"assistant", "stopReason":"error", "content":[
            {"type":"text","text":"partial reply"}, {"type":"text","text":"interrupted"}
        ]}),
    )
}

fn hidden(body: &Value) -> Value {
    let mut body = body.clone();
    body["message"]["content"] = json!([]);
    body
}

fn hide(id: &str, parent: &str, n: usize) -> Value {
    json!({"type":"context_edit","id":id,"parentId":parent,"targetId":mid(n),"replacement":null})
}

#[tokio::test]
async fn repair_hidden_pi_finds_only_the_pre_hide_index_row() {
    let (f, _) = Fixture::new().await;
    assert!(f.inspect().report().ordinals.is_empty());
    f.hide_old();
    let plan = f.inspect();
    assert_eq!(plan.report().ordinals, [OLD_ORDINAL]);
    assert_eq!(plan.report().part_rows, 2);
    assert!(plan.report().blocked.is_empty());
}

#[tokio::test]
async fn repair_hidden_pi_leaves_a_reply_already_indexed_hidden() {
    let (f, _) = Fixture::new().await;
    f.hide_old();
    f.sql("UPDATE harness_runner_entry SET tag_rendered=1 WHERE ordinal=3");
    assert_eq!(f.inspect().report().already_hidden, [SEALED as u64 + 1]);
    let read = |conn: &Connection| {
        conn.query_row(
        "SELECT entry_digest,host_semantic_digest,raw_bytes FROM harness_runner_entry WHERE ordinal=?1",
         [SEALED as i64 + 1], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)),
    ).unwrap()
    };
    let before = read(&open_read_only(&f.path()).unwrap());
    f.run(true);
    assert_eq!(read(&open_read_only(&f.path()).unwrap()), before);
    assert_eq!(
        f.inspect().report().already_hidden,
        [OLD_ORDINAL, SEALED as u64 + 1]
    );
}

#[tokio::test]
async fn repair_hidden_pi_mismatching_pre_hide_digest_blocks_all_writes() {
    let (f, _) = Fixture::new().await;
    f.hide_old();
    f.sql("UPDATE harness_runner_entry SET host_semantic_digest='unrelated' WHERE ordinal=2");
    let mut out = Vec::new();
    assert!(repair(&f.args(true), &mut out).is_err());
    assert!(String::from_utf8(out)
        .unwrap()
        .contains("blocked ordinal 2: stored digests do not match the pre-hide reply"));
    let plan = f.inspect();
    assert_eq!(plan.report().history_before, VERSION);
    assert_eq!(plan.report().already_hidden, [SEALED as u64 + 1]);
}

#[tokio::test]
async fn repair_hidden_pi_dry_run_changes_no_store_bytes() {
    let (f, _) = Fixture::new().await;
    f.hide_old();
    let snapshot = || {
        [
            f.path(),
            f.path().with_file_name("store.db-wal"),
            f.journal.clone(),
        ]
        .map(|path| std::fs::read(path).unwrap_or_default())
    };
    let before = snapshot();
    let Command::Offline(parsed) = parse(vec![
        "--data".into(),
        f.dir.path().into(),
        "--session".into(),
        f.key.clone().into(),
    ])
    .unwrap() else {
        panic!("expected offline mode")
    };
    let mut out = Vec::new();
    repair(&parsed, &mut out).unwrap();
    assert!(
        snapshot() == before,
        "dry run changed the SQLite store or Pi journal"
    );
    assert!(String::from_utf8(out)
        .unwrap()
        .contains("dry run: 1 candidates at ordinals [2]"));
}

#[tokio::test]
async fn repair_hidden_pi_apply_and_reopen_serve_the_hidden_body() {
    let (f, _) = Fixture::new().await;
    f.hide_old();
    let read = |n: usize| {
        let db = open_leased(&f.path(), crate::MODULE_ID.into()).unwrap();
        let store = Store::open(db).unwrap();
        store.read(&f.key, |tx| tx.entry_by_mid(&f.line, &mid(n)))
    };
    let why = read(OLD).unwrap_err();
    assert!(format!("{why:?}").contains("ServedBytesChanged"), "{why:?}");
    let tail = read(TAIL).unwrap().unwrap().raw;
    let lineages = || {
        open_read_only(&f.path())
            .unwrap()
            .query_row(
                "SELECT value FROM high_water_clock WHERE family=?1",
                [thalamus_high_water::LINEAGES.name],
                |r| read_u64(r, 0),
            )
            .unwrap()
    };
    let before_lineages = lineages();
    let output = f.run(true);
    assert!(
        output.contains("2 part rows; history version 17 -> 18"),
        "{output}"
    );
    assert!(output.contains("quick_check: ok"), "{output}");
    assert_eq!(lineages(), before_lineages + 1);
    assert_eq!(
        read(OLD).unwrap().unwrap().raw,
        hidden(&f.original[OLD]).to_string()
    );
    assert_eq!(read(TAIL).unwrap().unwrap().raw, tail);
    let bytes: u64 = open_read_only(&f.path())
        .unwrap()
        .query_row(
            "SELECT raw_bytes FROM harness_runner_entry WHERE ordinal=?1",
            [OLD_ORDINAL as i64],
            |r| read_u64(r, 0),
        )
        .unwrap();
    assert_eq!(bytes, hidden(&f.original[OLD]).to_string().len() as u64);
    let again = f.run(true);
    assert!(again.contains("0 candidates at ordinals []; 2 already hidden; 0 blocked; 0 part rows; history version 18 -> 18"), "{again}");
}

#[tokio::test]
async fn repair_hidden_pi_window_verification_rolls_back_the_transaction() {
    let (f, _) = Fixture::new().await;
    f.hide_old();
    f.sql(
        "CREATE TRIGGER change_window AFTER UPDATE OF entry_digest ON harness_runner_entry
           WHEN OLD.ordinal=2 BEGIN
             UPDATE harness_runner_entry SET raw='{}', raw_bytes=2 WHERE ordinal=5;
           END;",
    );
    let mut out = Vec::new();
    let error = repair(&f.args(true), &mut out).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the current window's served bytes changed"),
        "{error}"
    );
    let after = f.inspect();
    assert_eq!(after.report().history_before, VERSION);
    assert_eq!(after.report().ordinals, [OLD_ORDINAL]);
    assert_eq!(after.report().part_rows, 2);
}

#[tokio::test]
async fn repair_hidden_pi_removes_part_facts_but_preserves_number_reservations() {
    let (f, _) = Fixture::new().await;
    f.hide_old();
    let numbers = || {
        let conn = open_read_only(&f.path()).unwrap();
        [
            "runner_part_number",
            "harness_runner_message_index",
            "harness_runner_message_numbers",
            "harness_runner_number_fill",
            "harness_runner_number_unknown",
            "runner_part_omission",
        ]
        .map(|table| {
            let mut stmt = conn
                .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2"))
                .unwrap();
            let count = stmt.column_count();
            stmt.query_map([], |r| {
                (0..count)
                    .map(|i| r.get::<_, rusqlite::types::Value>(i))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
        })
    };
    let before = numbers();
    assert_eq!(before[0].len(), 2);
    assert_eq!(before[1].len(), 5);
    f.run(true);
    assert_eq!(
        numbers(),
        before,
        "repair changed the lifetime number records"
    );
    let count: u64 = open_read_only(&f.path())
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM harness_runner_entry_part WHERE mid=?1",
            [mid(OLD)],
            |r| read_u64(r, 0),
        )
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn repair_hidden_pi_refuses_both_modes_while_the_module_holds_the_store() {
    let (f, _) = Fixture::new().await;
    f.hide_old();
    let _holder = open_leased(&f.path(), crate::MODULE_ID.into()).unwrap();
    let mut out = Vec::new();
    for apply in [false, true] {
        let refusal = repair(&f.args(apply), &mut out).unwrap_err();
        assert!(refusal.to_string().contains("module_running"), "{refusal}");
    }
    assert!(out.is_empty());
}

#[tokio::test]
async fn repair_hidden_pi_blocks_a_cut_reply_and_a_tracked_provider_cursor() {
    let (f, _) = Fixture::new().await;
    f.hide_old();
    let update = |column: &str, value: Value| {
        Connection::open(f.path())
            .unwrap()
            .execute(
                &format!("UPDATE runner_compaction_session SET {column}=?1"),
                [value.to_string()],
            )
            .unwrap();
    };
    update(
        "views",
        json!({"base": {"through":mid(OLD), "ordinal":OLD_ORDINAL, "checkpoint":20}}),
    );
    let plan = f.inspect();
    assert_eq!(
        plan.report().blocked,
        [(OLD_ORDINAL, "reply is in the current window or is its cut")]
    );
    update(
        "views",
        json!({"base": {"through":mid(CUT), "ordinal":CUT + 1, "checkpoint":20}}),
    );
    update(
        "outbox",
        json!({"seq":2,"sent_newest":{"ordinal":OLD_ORDINAL,"mid":mid(OLD),"digest":"pre-hide"}}),
    );
    let plan = f.inspect();
    assert_eq!(
        plan.report().blocked,
        [(
            OLD_ORDINAL,
            "the provider's notice cursor still tracks the reply"
        )]
    );
    update("outbox", json!({"seq":0}));
    Connection::open(f.path()).unwrap().execute(
        "INSERT INTO runner_compaction_progress VALUES (?1,?2,'{}','[]')",
        params![f.key, json!({"seq":3,"sending_newest":{"ordinal":OLD_ORDINAL,"mid":mid(OLD),"digest":"pre-hide"}}).to_string()],
    ).unwrap();
    assert_eq!(f.inspect().report().blocked, plan.report().blocked);
}

#[tokio::test]
async fn repair_hidden_pi_next_notice_leaves_the_provider_view_and_render_unchanged() {
    next_notice_leaves_the_provider_view_and_render_unchanged(false).await;
}

#[tokio::test]
async fn repair_hidden_pi_online_next_notice_leaves_the_provider_view_and_render_unchanged() {
    next_notice_leaves_the_provider_view_and_render_unchanged(true).await;
}

async fn next_notice_leaves_the_provider_view_and_render_unchanged(online: bool) {
    let (f, mut rig) = Fixture::new().await;
    f.sql("DELETE FROM runner_compaction_session; DELETE FROM runner_part_number");
    let (runner, high_water) = f.live_runner(&rig);
    let original_runner = std::mem::replace(&mut rig.runner, runner);
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    rig.set_up("system", "[]").await;
    rig.hand_over(1).await;
    let before = rig.step("system", "[]").await;
    assert_eq!(before.view_version, Some(2));
    rig.runner.compaction_notify(&f.key).await.unwrap();
    let views = |rig: &Rig| serde_json::to_value(rig.stored().views.as_ref()).unwrap();
    let before_views = views(&rig);
    f.hide_old();
    rig.host.rows.lock().unwrap()[OLD] = hidden(&f.original[OLD]);
    rig.mc.calls.lock().unwrap().clear();
    if online {
        let report = online::apply(&f, &rig.runner, &[OLD_ORDINAL]).await;
        assert_eq!(report["repaired"], json!([OLD_ORDINAL]));
    } else {
        high_water.close().unwrap();
        rig.runner = original_runner;
        drop(high_water);
        f.run(true);
        rig.runner = f.live_runner(&rig).0;
    }
    assert_eq!(
        f.count("harness_runner_history_rewrite"),
        0,
        "repair recorded a history rewrite"
    );
    assert_eq!(views(&rig), before_views);
    let after = rig.step("system", "[]").await;
    assert_eq!(
        rig.mc.calls_to("compaction.setup").len(),
        usize::from(!online)
    );
    let listed = rig.host.listed.load(Ordering::Relaxed);
    rig.runner.compaction_notify(&f.key).await.unwrap();
    assert!(
        rig.host.listed.load(Ordering::Relaxed) > listed,
        "the notice pass did not read the active window"
    );
    let notices = rig.mc.calls_to("compaction.notice");
    if !online {
        assert!(
            !notices.is_empty(),
            "the provider did not receive a notice after Setup"
        );
    }
    let changes = transcript_changes(&rig.mc);
    assert!(
        changes.is_empty(),
        "the next pass reported transcript changes: {changes:?}"
    );
    assert!(
        notices
            .iter()
            .flat_map(|call| call["params"]["entries"].as_array().into_iter().flatten())
            .all(|entry| entry["mid"] != mid(OLD)),
        "the next pass resent a repaired reply"
    );
    assert_eq!(views(&rig)["applied"], before_views["applied"]);
    assert_eq!(after.view_version, before.view_version);
    assert_eq!(
        serde_json::to_value(after.plan).unwrap(),
        serde_json::to_value(before.plan).unwrap()
    );
}
