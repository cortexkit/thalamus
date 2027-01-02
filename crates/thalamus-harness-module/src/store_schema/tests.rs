use std::collections::BTreeMap;
use std::path::Path;

use rusqlite::{params, Connection};

use crate::{preflight, tests, wire};

const BASELINE: &str =
    include_str!("../../../thalamus-harness-module/test-vectors/store-schema-baseline.sql");
const OLD_VERSION: &str =
    "run Thalamus build fed625f31 first; harness_ledger is at version 4, expected 5";

fn from_squash_point(path: &Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(BASELINE).unwrap();
    conn
}

fn versions(conn: &Connection) -> BTreeMap<String, u32> {
    conn.prepare("SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn old_rows(conn: &Connection) -> Vec<(String, u32, i64)> {
    conn.prepare(
        "SELECT namespace, version, applied_at_unix FROM cortexkit_schema_version
         WHERE namespace NOT IN ('thalamus', 'thalamus_ledger', 'thalamus_high_water',
                                  'thalamus_routing_admissions', 'thalamus_agent_data',
                                  'thalamus_stream_discard', 'thalamus_media_boundary',
                                  'thalamus_legacy_discard', 'thalamus_tool_call_prune',
                                  'thalamus_fragment_delete',
                                  'thalamus_retirement_erase', 'thalamus_delivery_session_index',
                                  'thalamus_import', 'thalamus_budget_release', 'thalamus_held_steps',
                                  'thalamus_payer_pending_run', 'thalamus_block_order',
                                  'thalamus_stopped_steps', 'thalamus_submit_call_index',
                                  'thalamus_import_prepare', 'thalamus_tool_result',
                                  'thalamus_call_recovery', 'thalamus_idle_checks',
                                   'thalamus_late_calls', 'thalamus_fetched',
                                  'thalamus_closed_parts', 'thalamus_client_messages',
                                  'thalamus_pre_tool', 'thalamus_post_tool',
                                  'thalamus_step_pictures', 'thalamus_journal_position',
                                  'thalamus_bring_back', 'thalamus_bring_back_chosen_folder',
                                  'thalamus_bring_back_held_files', 'thalamus_open_turn_notes',
                                  'thalamus_ride_refs', 'thalamus_import_deletion',
                                  'thalamus_restored_sessions', 'thalamus_budget_release_run',
                                  'thalamus_routing_paid_credits', 'thalamus_limits_word',
                                  'thalamus_budget_release_owner', 'thalamus_late_dispatch_epoch',
                                  'thalamus_card_withdrawal', 'thalamus_head_backup',
                                  'thalamus_own_signs', 'thalamus_budget_release_unused')
         ORDER BY namespace, version",
    )
    .unwrap()
    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

fn seeds(conn: &Connection) -> (i64, i64, [i64; 5]) {
    (
        conn.query_row("SELECT active FROM harness_agent_swap", [], |row| {
            row.get(0)
        })
        .unwrap(),
        conn.query_row(
            "SELECT applied FROM harness_runner_display_rules",
            [],
            |row| row.get(0),
        )
        .unwrap(),
        conn.query_row(
            "SELECT * FROM harness_runner_media_backfill_totals",
            [],
            |row| {
                Ok([
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ])
            },
        )
        .unwrap(),
    )
}

fn without_writer_metadata(schema: &[(String, String, String)]) -> Vec<&(String, String, String)> {
    schema
        .iter()
        .filter(|(_, name, _)| !matches!(name.as_str(), "cortexkit_owner" | "cortexkit_fence"))
        .collect()
}

fn stored_schema(conn: &Connection) -> Vec<(String, String, String)> {
    conn.prepare("SELECT type, name, sql FROM sqlite_schema WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY type, name")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn new_chains() -> BTreeMap<String, u32> {
    BTreeMap::from([
        ("thalamus".into(), 1),
        ("thalamus_ledger".into(), 1),
        ("thalamus_high_water".into(), 1),
        ("thalamus_routing_admissions".into(), 1),
        ("thalamus_agent_data".into(), 1),
        ("thalamus_stream_discard".into(), 1),
        ("thalamus_media_boundary".into(), 1),
        ("thalamus_legacy_discard".into(), 1),
        ("thalamus_fragment_delete".into(), 1),
        ("thalamus_tool_call_prune".into(), 1),
        ("thalamus_retirement_erase".into(), 1),
        ("thalamus_delivery_session_index".into(), 1),
        ("thalamus_import".into(), 1),
        ("thalamus_budget_release".into(), 1),
        ("thalamus_held_steps".into(), 1),
        ("thalamus_payer_pending_run".into(), 1),
        ("thalamus_block_order".into(), 1),
        ("thalamus_stopped_steps".into(), 1),
        ("thalamus_submit_call_index".into(), 1),
        ("thalamus_import_prepare".into(), 1),
        ("thalamus_import_deletion".into(), 1),
        ("thalamus_restored_sessions".into(), 1),
        ("thalamus_budget_release_run".into(), 1),
        ("thalamus_budget_release_unused".into(), 1),
        ("thalamus_routing_paid_credits".into(), 1),
        ("thalamus_limits_word".into(), 1),
        ("thalamus_budget_release_owner".into(), 1),
        ("thalamus_tool_result".into(), 1),
        ("thalamus_late_dispatch_epoch".into(), 1),
        ("thalamus_card_withdrawal".into(), 1),
        ("thalamus_head_backup".into(), 1),
        ("thalamus_own_signs".into(), 1),
        ("thalamus_call_recovery".into(), 1),
        ("thalamus_late_calls".into(), 1),
        ("thalamus_fetched".into(), 1),
        ("thalamus_idle_checks".into(), 1),
        ("thalamus_closed_parts".into(), 1),
        ("thalamus_client_messages".into(), 1),
        ("thalamus_pre_tool".into(), 1),
        ("thalamus_post_tool".into(), 1),
        ("thalamus_step_pictures".into(), 1),
        ("thalamus_journal_position".into(), 1),
        ("thalamus_bring_back".into(), 1),
        ("thalamus_bring_back_chosen_folder".into(), 1),
        ("thalamus_bring_back_held_files".into(), 1),
        ("thalamus_open_turn_notes".into(), 1),
        ("thalamus_ride_refs".into(), 1),
    ])
}

#[tokio::test]
async fn stopped_steps_chain_opens_on_a_fresh_store() {
    let dir = tempfile::tempdir().unwrap();
    // `probes/rollback_floor_check.py` can read this migrated fixture rather than
    // a list of simulated store versions. Never open an existing store here.
    let store = std::env::var_os("THALAMUS_TEST_ROLLBACK_STORE")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| dir.path().join("store.db"));
    assert!(
        !store.exists(),
        "rollback probe requires a fresh scratch store"
    );
    let schema = tests::started_schema(&store);
    assert!(schema
        .iter()
        .any(|(kind, name, _)| kind == "table" && name == "harness_runner_stopped_step"));
    for index in ["harness_runner_call_message", "harness_runner_submit_run"] {
        assert!(schema
            .iter()
            .any(|(kind, name, _)| kind == "index" && name == index));
    }
    assert_eq!(versions(&Connection::open(store).unwrap()), new_chains());
}

#[tokio::test]
async fn a_waiting_chat_from_the_released_store_keeps_its_row_and_takes_a_folder() {
    use crate::runner::stand_in;

    let source = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    source
        .call(
            &owner,
            "session.send",
            serde_json::json!({"prompt":"hello", "send_id":"first"}),
        )
        .await
        .unwrap();
    source.handover_finished(&reference).await;
    let record = source.runner.session(&reference).unwrap().unwrap();
    let record = serde_json::to_string(&record).unwrap();

    let dir = tests::module_data_dir();
    let path = dir.path().join("store.db");
    let descriptor = serde_json::from_value(tests::ack(&path).storage.unwrap()).unwrap();
    let previous = crate::removals::open(&descriptor).unwrap();
    for (name, chain) in crate::store_schema::CHAINS {
        if !name.starts_with("thalamus_bring_back_") {
            thalamus_high_water::restore_install::apply(&previous, name, chain).unwrap();
        }
    }
    previous.with_conn_fenced(|tx| {
        let columns = tx.prepare("SELECT name FROM pragma_table_info('harness_runner_bring_back') ORDER BY cid")?
            .query_map([], |row| row.get::<_, String>(0))?.collect::<Result<Vec<_>, _>>()?;
        assert_eq!(columns, ["session_ref", "state", "used_at_ms", "attempts", "due_at_ms", "code", "reason"]);
        assert_eq!(versions(tx)["thalamus_bring_back"], 1);
        tx.execute("INSERT INTO harness_runner_session VALUES (?1,?2,1)", params![reference, record])?;
        tx.execute(
            "INSERT INTO harness_runner_bring_back(session_ref,state,used_at_ms,attempts,due_at_ms,code,reason)
             VALUES (?1,'waiting',101,2,303,'needs_folder','/old/work')",
            [&reference],
        )
    }).unwrap();
    drop(previous);

    let (store, ledger) = tests::open(&path);
    let rig = stand_in::fixture_over(
        dir,
        crate::runner::host::OPENCODE2,
        &[crate::runner::host::OPENCODE2],
        store,
        ledger,
    );
    let row = || {
        rig.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT state,used_at_ms,attempts,due_at_ms,code,reason,chosen_folder
         FROM harness_runner_bring_back WHERE session_ref=?1",
                    [&reference],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, u32>(2)?,
                            r.get::<_, i64>(3)?,
                            r.get::<_, Option<String>>(4)?,
                            r.get::<_, Option<String>>(5)?,
                            r.get::<_, Option<String>>(6)?,
                        ))
                    },
                )
            })
            .unwrap()
    };
    assert_eq!(
        row(),
        (
            "waiting".into(),
            101,
            2,
            303,
            Some("needs_folder".into()),
            Some("/old/work".into()),
            None
        )
    );
    let chosen = rig._dir.path().join("chosen");
    std::fs::create_dir(&chosen).unwrap();
    rig.runner
        .choose_return_folder(&reference, &chosen)
        .await
        .unwrap();
    assert_eq!(
        row(),
        (
            "waiting".into(),
            101,
            2,
            0,
            None,
            None,
            Some(chosen.canonicalize().unwrap().to_str().unwrap().into())
        )
    );
}

#[test]
fn recovery_index_covers_existing_calls_and_tracks_rollback_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let descriptor = serde_json::from_value(tests::ack(&path).storage.unwrap()).unwrap();
    let open_previous = || {
        let store = crate::removals::open(&descriptor).unwrap();
        for (name, chain) in crate::store_schema::CHAINS {
            if !matches!(
                name,
                "thalamus_call_recovery"
                    | "thalamus_late_calls"
                    | "thalamus_fetched"
                    | "thalamus_idle_checks"
                    | "thalamus_closed_parts"
                    | "thalamus_client_messages"
                    | "thalamus_pre_tool"
                    | "thalamus_post_tool"
                    | "thalamus_step_pictures"
                    | "thalamus_journal_position"
                    | "thalamus_bring_back"
                    | "thalamus_bring_back_chosen_folder"
                    | "thalamus_bring_back_held_files"
                    | "thalamus_open_turn_notes"
                    | "thalamus_ride_refs"
            ) {
                thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
            }
        }
        store
    };
    let store = open_previous();
    store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "INSERT INTO harness_runner_tool_call
             (session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,
              scope,deadline_at,state,provider_key,dispatches,changed_at)
             VALUES ('s','key','id','i','p','read','pin','digest','{}',1,'held','key',1,1)",
            )
        })
        .unwrap();
    crate::store_schema::migrate(&store).unwrap();
    let pending = |conn: &Connection| {
        conn.query_row(
            "SELECT count(*) FROM harness_runner_tool_call INDEXED BY harness_runner_tool_call_recovery
             WHERE state != 'tombstone' AND session_ref='s'",
            [],
            |r| r.get::<_, i64>(0),
        )
    };
    assert_eq!(store.with_read(pending).unwrap(), 1);
    drop(store);
    let old = open_previous();
    old.with_conn_fenced(|tx| {
        tx.execute_batch(
            "UPDATE harness_runner_tool_call SET state='tombstone' WHERE call_key='key'",
        )
    })
    .unwrap();
    assert_eq!(old.with_read(pending).unwrap(), 0);
}

#[test]
fn submit_call_indexes_adopt_existing_rows_and_allow_rollback_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let descriptor = serde_json::from_value(tests::ack(&path).storage.unwrap()).unwrap();
    let store = crate::removals::open(&descriptor).unwrap();
    let chain = "thalamus_submit_call_index";
    let previous = crate::store_schema::CHAINS
        .iter()
        .filter(|(name, _)| *name != chain);
    for (name, migrations) in previous.clone() {
        thalamus_high_water::restore_install::apply(&store, name, migrations).unwrap();
    }
    let write_submit = |store: &cortexkit_store::SqliteStore, session: &str| {
        store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
                     VALUES (?1,'run',1,'{}',?2)",
                    params![session, r#"{"structured_request":{"mode":"submit_tool"}}"#],
                )?;
                tx.execute(
                    "INSERT INTO harness_runner_call
                     (session_ref,run_id,slot,native_mid,position,tool_call_id,outcome,record)
                     VALUES (?1,'run',0,'reply',0,'submit','succeeded','{}')",
                    [session],
                )?;
                Ok(())
            })
            .unwrap();
    };
    write_submit(&store, "before-upgrade");
    let versions_before = store.with_read(|conn| Ok(versions(conn))).unwrap();
    assert!(!versions_before.contains_key(chain));

    crate::store_schema::migrate(&store).unwrap();
    write_submit(&store, "after-upgrade");
    drop(store);

    // Reopen using only the chains the previous binary knows, then use its unchanged
    // writes to both tables. SQLite maintains the new indexes on those writes too.
    let rollback = crate::removals::open(&descriptor).unwrap();
    for (name, migrations) in previous {
        thalamus_high_water::restore_install::apply(&rollback, name, migrations).unwrap();
    }
    write_submit(&rollback, "after-rollback");
    rollback
        .with_read(|conn| {
            let mut found = versions(conn);
            assert_eq!(found.remove(chain), Some(1));
            assert_eq!(found, versions_before);
            for session in ["before-upgrade", "after-upgrade", "after-rollback"] {
                let run: String = conn.query_row(
                    "SELECT run_id FROM harness_runner_call INDEXED BY harness_runner_call_message
                     WHERE session_ref=?1 AND native_mid='reply'",
                    [session],
                    |row| row.get(0),
                )?;
                assert_eq!(run, "run");
                let found: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM harness_runner_run INDEXED BY harness_runner_submit_run
                     WHERE session_ref=?1 AND json_extract(summary,'$.structured_request.mode')='submit_tool')",
                    [session],
                    |row| row.get(0),
                )?;
                assert!(found, "{session}");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn import_prepare_chain_allows_the_previous_build_to_open_and_install() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let descriptor = serde_json::from_value(tests::ack(&path).storage.unwrap()).unwrap();
    let store = crate::removals::open(&descriptor).unwrap();
    let chain = "thalamus_import_prepare";
    let previous = crate::store_schema::CHAINS
        .iter()
        .filter(|(name, _)| *name != chain);
    assert_eq!(
        previous.clone().count() + 1,
        crate::store_schema::CHAINS.len()
    );
    for (name, migrations) in previous.clone() {
        thalamus_high_water::restore_install::apply(&store, name, migrations).unwrap();
    }
    // The first fenced write creates cortexkit_fence even on the previous build.
    // Take the baseline after that write so it measures only the import migration.
    store.with_conn_fenced(|_| Ok(())).unwrap();
    let versions_before = store.with_read(|conn| Ok(versions(conn))).unwrap();
    let schema_before = store.with_read(|conn| Ok(stored_schema(conn))).unwrap();
    assert!(schema_before
        .iter()
        .any(|(_, name, _)| name == "cortexkit_fence"));
    crate::store_schema::migrate(&store).unwrap();
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO thalamus_import_preparation
                 (prepare_id, request_key, request_digest, import_id, harness, session, tag_floor, state)
                 VALUES ('prep_a', 'prepare', 'digest', 'import', 'pi', 'chat', 1, 'preparing')",
                [],
            )?;
            tx.execute(
                "INSERT INTO thalamus_import_pending_cleanup (digest, harness, session, retry_at_ms)
                 VALUES ('pending', 'pi', 'earlier', 1000)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    drop(store);

    // The previous build opens the upgraded store with only the chains it knows and
    // keeps writing its own import tables without disturbing local staging work.
    let rollback = crate::removals::open(&descriptor).unwrap();
    for (name, migrations) in previous {
        thalamus_high_water::restore_install::apply(&rollback, name, migrations).unwrap();
    }
    rollback
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO thalamus_import_claim
                 (harness, session, request_key, request_digest, session_ref_new, phase)
                 VALUES ('pi', 'other', 'install', 'digest', 'destination', 'claimed')",
                [],
            )?;
            tx.execute(
                "INSERT INTO thalamus_import_receipt VALUES ('import.install', 'k', 'd', '{}')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    rollback
        .with_read(|conn| {
            let mut found = versions(conn);
            assert_eq!(found.remove(chain), Some(1));
            assert_eq!(found, versions_before);
            let kept: String = conn.query_row(
                "SELECT state FROM thalamus_import_preparation WHERE prepare_id='prep_a'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(kept, "preparing");
            let retry: i64 = conn.query_row(
                "SELECT retry_at_ms FROM thalamus_import_pending_cleanup
                 WHERE digest='pending' AND harness='pi' AND session='earlier'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(retry, 1000);
            let schema: Vec<_> = stored_schema(conn)
                .into_iter()
                .filter(|(_, name, _)| {
                    !matches!(
                        name.as_str(),
                        "thalamus_import_preparation"
                            | "thalamus_import_preparation_due"
                            | "thalamus_import_preparation_install_key"
                            | "thalamus_import_preparation_live"
                            | "thalamus_import_pending_cleanup"
                            | "thalamus_import_pending_cleanup_due"
                    )
                })
                .collect();
            assert_eq!(schema, schema_before);
            Ok(())
        })
        .unwrap();
}

#[test]
fn tool_result_chain_upgrades_without_backfill_and_previous_writer_reopens_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let descriptor = serde_json::from_value(tests::ack(&path).storage.unwrap()).unwrap();
    let chain = "thalamus_tool_result";
    let open_previous = || {
        let store = crate::removals::open(&descriptor).unwrap();
        for (name, migrations) in crate::store_schema::CHAINS
            .iter()
            .filter(|(name, _)| *name != chain)
        {
            thalamus_high_water::restore_install::apply(&store, name, migrations).unwrap();
        }
        store
    };
    let previous = open_previous();
    previous
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_call_dispatch VALUES ('s','mid/call','aft','pin')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let before = previous.with_read(|conn| Ok(stored_schema(conn))).unwrap();
    crate::store_schema::migrate(&previous).unwrap();
    drop(previous);

    let rollback = open_previous();
    rollback
        .with_conn_fenced(|tx| {
            let count: i64 = tx.query_row(
                "SELECT count(*) FROM harness_runner_tool_result",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(
                count, 0,
                "upgrade must not infer format from a prior dispatch"
            );
            tx.execute(
                "INSERT INTO harness_runner_call_dispatch VALUES ('s','later/call','aft','pin')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    drop(rollback);

    let upgraded = crate::removals::open(&descriptor).unwrap();
    crate::store_schema::migrate(&upgraded).unwrap();
    upgraded
        .with_read(|conn| {
            let mut after = stored_schema(conn);
            after.retain(|(_, name, _)| !name.starts_with("harness_runner_tool_result"));
            assert_eq!(after, before);
            assert_eq!(versions(conn), new_chains());
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM harness_runner_tool_result",
                    [],
                    |row| row.get::<_, i64>(0)
                )?,
                0
            );
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM harness_runner_call_dispatch WHERE session_ref='s'",
                    [],
                    |row| row.get::<_, i64>(0)
                )?,
                2
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn budget_release_chain_does_not_change_the_previous_builds_chains() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let hello = tests::ack(&path);
    let descriptor = serde_json::from_value(hello.storage.unwrap()).unwrap();
    let store = crate::removals::open(&descriptor).unwrap();
    let previous: Vec<_> = crate::store_schema::CHAINS
        .iter()
        .take_while(|(name, _)| *name != "thalamus_budget_release")
        .collect();
    for (name, chain) in &previous {
        thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
    }
    store.with_conn_fenced(|_| Ok(())).unwrap();
    let versions_before = store.with_read(|conn| Ok(versions(conn))).unwrap();
    let schema_before = store.with_read(|conn| Ok(stored_schema(conn))).unwrap();
    let (name, chain) = crate::store_schema::CHAINS[previous.len()];
    thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
    store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO harness_runner_budget_release(hold_id, expires_at_ms) VALUES ('old-hold', 1000)", [])?;
        Ok(())
    }).unwrap();
    // Older builds verify the migrations they own, not every namespace in the store.
    for (name, chain) in previous {
        thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
    }
    let mut after = store.with_read(|conn| Ok(versions(conn))).unwrap();
    assert_eq!(after.remove("thalamus_budget_release"), Some(1));
    assert_eq!(after, versions_before);
    let mut schema = store.with_read(|conn| Ok(stored_schema(conn))).unwrap();
    schema.retain(|(_, name, _)| !name.starts_with("harness_runner_budget_release"));
    assert_eq!(schema, schema_before);
    assert_eq!(
        store
            .with_read(|conn| conn.query_row(
                "SELECT hold_id FROM harness_runner_budget_release",
                [],
                |row| row.get::<_, String>(0)
            ))
            .unwrap(),
        "old-hold"
    );
}

#[test]
fn held_steps_chain_does_not_change_the_previous_builds_chains() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let hello = tests::ack(&path);
    let descriptor = serde_json::from_value(hello.storage.unwrap()).unwrap();
    let store = crate::removals::open(&descriptor).unwrap();
    let previous = crate::store_schema::CHAINS
        .iter()
        .take_while(|(name, _)| *name != "thalamus_held_steps");
    for (name, chain) in previous.clone() {
        thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
    }
    store.with_conn_fenced(|_| Ok(())).unwrap();
    let before = store.with_read(|conn| Ok(versions(conn))).unwrap();
    let schema = store.with_read(|conn| Ok(stored_schema(conn))).unwrap();
    let (name, chain) = crate::store_schema::CHAINS
        .iter()
        .find(|(name, _)| *name == "thalamus_held_steps")
        .unwrap();
    thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
    store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO harness_runner_held_step VALUES ('s','m','ref','r',1,'p','m','{}','a')", [])?;
        Ok(())
    }).unwrap();
    // The rollback build checks only its own namespaces. Those migrations still open
    // the store without changing either their existing schema or the new step data.
    for (name, chain) in previous {
        thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
    }
    let mut after = store.with_read(|conn| Ok(versions(conn))).unwrap();
    assert_eq!(after.remove("thalamus_held_steps"), Some(1));
    assert_eq!(after, before);
    let mut schema_after = store.with_read(|conn| Ok(stored_schema(conn))).unwrap();
    schema_after.retain(|(_, name, _)| !name.starts_with("harness_runner_held_step"));
    assert_eq!(schema_after, schema);
    assert_eq!(
        store
            .with_read(|conn| conn.query_row(
                "SELECT admission_id FROM harness_runner_held_step",
                [],
                |row| row.get::<_, String>(0)
            ))
            .unwrap(),
        "a"
    );
}

#[test]
fn payer_pending_run_chain_allows_the_previous_main_store_open_and_delete() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let descriptor = serde_json::from_value(tests::ack(&path).storage.unwrap()).unwrap();
    let store = crate::removals::open(&descriptor).unwrap();
    let previous = &crate::store_schema::CHAINS[..14];
    for (name, chain) in previous {
        thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
    }
    store.with_conn_fenced(|_| Ok(())).unwrap();
    let schema = store.with_read(|conn| Ok(stored_schema(conn))).unwrap();
    let (name, chain) = crate::store_schema::CHAINS
        .iter()
        .find(|(name, _)| *name == "thalamus_payer_pending_run")
        .unwrap();
    thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
    store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "INSERT INTO harness_runner_payer_awaiting VALUES ('s','response','step',23);
         INSERT INTO harness_runner_payer_pending_run VALUES ('s','response','run');",
            )
        })
        .unwrap();
    drop(store);

    let reopened = crate::removals::open(&descriptor).unwrap();
    for (name, chain) in previous {
        thalamus_high_water::restore_install::apply(&reopened, name, chain).unwrap();
    }
    let mut after = reopened.with_read(|conn| Ok(stored_schema(conn))).unwrap();
    after.retain(|(_, name, _)| name != "harness_runner_payer_pending_run");
    assert_eq!(after, schema);
    reopened
        .with_conn_fenced(|tx| {
            assert_eq!(
                tx.execute(
                    "DELETE FROM harness_runner_payer_awaiting WHERE session_ref='s'",
                    []
                )?,
                1
            );
            assert_eq!(
                tx.query_row(
                    "SELECT COUNT(*) FROM harness_runner_payer_pending_run",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            // The previous writer uses the unchanged four-column table and need not create a link.
            tx.execute(
                "INSERT INTO harness_runner_payer_awaiting VALUES ('s','response','other-step',24)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_previous_store_upgrades_to_an_indexed_delivery_retirement_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let hello = tests::ack(&path);
    let descriptor = serde_json::from_value(hello.storage.clone().unwrap()).unwrap();
    let store = crate::removals::open(&descriptor).unwrap();
    let mut previous = new_chains();
    previous.remove("thalamus_delivery_session_index");
    previous.remove("thalamus_import");
    previous.remove("thalamus_budget_release");
    previous.remove("thalamus_held_steps");
    previous.remove("thalamus_payer_pending_run");
    previous.remove("thalamus_block_order");
    previous.remove("thalamus_stopped_steps");
    previous.remove("thalamus_submit_call_index");
    previous.remove("thalamus_import_prepare");
    previous.remove("thalamus_import_deletion");
    previous.remove("thalamus_restored_sessions");
    previous.remove("thalamus_budget_release_run");
    previous.remove("thalamus_budget_release_owner");
    previous.remove("thalamus_routing_paid_credits");
    previous.remove("thalamus_tool_result");
    previous.remove("thalamus_late_dispatch_epoch");
    previous.remove("thalamus_card_withdrawal");
    previous.remove("thalamus_head_backup");
    previous.remove("thalamus_budget_release_unused");
    previous.remove("thalamus_own_signs");
    previous.remove("thalamus_call_recovery");
    previous.remove("thalamus_late_calls");
    previous.remove("thalamus_fetched");
    previous.remove("thalamus_idle_checks");
    previous.remove("thalamus_closed_parts");
    previous.remove("thalamus_client_messages");
    previous.remove("thalamus_pre_tool");
    previous.remove("thalamus_post_tool");
    previous.remove("thalamus_step_pictures");
    previous.remove("thalamus_journal_position");
    previous.remove("thalamus_bring_back");
    previous.remove("thalamus_bring_back_chosen_folder");
    previous.remove("thalamus_bring_back_held_files");
    previous.remove("thalamus_open_turn_notes");
    previous.remove("thalamus_ride_refs");
    for (name, chain) in crate::store_schema::CHAINS {
        if previous.contains_key(name) {
            thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
        }
    }
    let recorded = store.with_read(|conn| Ok(versions(conn))).unwrap();
    assert_eq!(recorded, previous);

    let plan = |conn: &Connection| {
        conn.prepare(
            "EXPLAIN QUERY PLAN
             SELECT id,state FROM harness_delivery WHERE id>=?1 AND id<?2
             UNION SELECT id,state FROM harness_delivery WHERE ?3 IS NOT NULL AND session=?3",
        )?
        .query_map(params!["llmr:session:", "llmr:session;", "host"], |row| {
            row.get::<_, String>(3)
        })?
        .collect::<Result<Vec<_>, _>>()
    };
    let before = store.with_read(plan).unwrap();
    assert!(
        before
            .iter()
            .any(|step| step.starts_with("SCAN harness_delivery")),
        "{before:?}"
    );
    drop(store);

    let (store, _) = tests::open_once_let_go(&path, std::time::Duration::from_secs(2));
    let after = store.with_read(plan).unwrap();
    assert!(
        after.iter().any(|step| step.starts_with(
            "SEARCH harness_delivery USING INDEX harness_delivery_session (session=?)"
        )),
        "{after:?}"
    );
    assert_eq!(
        store.with_read(|conn| Ok(versions(conn))).unwrap(),
        new_chains()
    );
}

#[tokio::test]
async fn a_squash_point_store_adopts_the_new_chains_without_touching_old_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let conn = from_squash_point(&path);
    assert_eq!(versions(&conn).len(), 59);
    // A real store can have advanced these singleton rows since it was seeded.
    conn.execute_batch(
        "UPDATE harness_agent_swap SET active=1;
         UPDATE harness_runner_display_rules SET applied=17;
         UPDATE harness_runner_media_backfill_totals SET sessions=7;
         INSERT INTO cortexkit_schema_version VALUES ('leftover', 123, 45);",
    )
    .unwrap();
    let schema = stored_schema(&conn);
    let seeds_before = seeds(&conn);
    let old_before = old_rows(&conn);
    let mut expected = versions(&conn);
    expected.extend(new_chains());
    drop(conn);
    let opened = tests::started_schema(&path);
    let (additions, retained): (Vec<_>, Vec<_>) = without_writer_metadata(&opened)
        .into_iter()
        // The write fences, which every start puts in and no chain does.
        .filter(|(kind, name, _)| kind != "trigger" || !name.starts_with("retention_"))
        .partition(|(_, name, _)| {
            name.contains("harness_runner_routing_admissions")
                || name.starts_with("harness_runner_legacy_discard")
                || name.starts_with("harness_runner_stream_discard")
                || name.starts_with("harness_runner_fragment_delete")
                || name.starts_with("harness_runner_held_step")
                || name.starts_with("harness_runner_card_withdrawal")
                || name.ends_with("_late_dispatch_epoch")
                || name.starts_with("harness_runner_stopped_step")
                || name.starts_with("harness_runner_client_message")
                || name.starts_with("harness_runner_step_picture")
                || name.starts_with("harness_runner_live_name")
                || name == "harness_runner_pre_tool"
                || name.starts_with("harness_runner_post_tool")
                || name.starts_with("harness_runner_closed_")
                || name.starts_with("harness_runner_sealed_")
                || name.starts_with("harness_runner_moved_message")
                || name.starts_with("harness_runner_tool_result")
                || name.starts_with("runner_move_")
                || name.starts_with("thalamus_import_")
                || matches!(
                    name.as_str(),
                    "harness_delivery_in_flight"
                        | "harness_runner_bring_back"
                        | "harness_runner_bring_back_owed"
                        | "harness_runner_fetched"
                        | "harness_runner_stream_version"
                        | "harness_runner_head_backup"
                        | "harness_delivery_session"
                        | "harness_runner_budget_release"
                        | "harness_runner_budget_release_due"
                        | "harness_runner_call_message"
                        | "harness_runner_imported_display"
                        | "harness_runner_imported_media"
                        | "harness_runner_journal_position"
                        | "harness_runner_limits_word"
                        | "harness_runner_media_boundary"
                        | "harness_runner_move_stream"
                        | "harness_runner_move_stream_id"
                        | "harness_runner_open_turn_note"
                        | "harness_runner_own_signs"
                        | "harness_runner_payer_pending_run"
                        | "harness_runner_pending_import"
                        | "harness_runner_restored_session"
                        | "harness_runner_ride_without_ref"
                        | "harness_runner_run_by_id"
                        | "harness_runner_send_client"
                        | "harness_runner_submit_run"
                        | "harness_runner_command_by_call_key"
                        | "harness_runner_tool_call_by_provider_key"
                        | "harness_runner_tool_call_prune"
                        | "harness_runner_tool_call_recovery"
                        | "harness_runner_unsettled_run"
                        | "harness_runner_unsettled_send"
                        | "harness_runner_yielded_call_by_provider_key"
                        | "harness_runner_retirement_erase"
                        | "thalamus_block_order"
                        | "runner_retirement_erase_before_activation"
                )
        });
    assert_eq!(retained, without_writer_metadata(&schema));
    assert_eq!(
        additions
            .iter()
            .map(|(_, name, _)| name.as_str())
            .collect::<Vec<_>>(),
        [
            "harness_delivery_in_flight",
            "harness_delivery_session",
            "harness_runner_budget_release_due",
            "harness_runner_call_message",
            "harness_runner_card_withdrawal_due",
            "harness_runner_closed_part_collect",
            "harness_runner_closed_part_locator",
            "harness_runner_closed_session_part",
            "harness_runner_command_by_call_key",
            "harness_runner_fragment_delete_due",
            "harness_runner_fragment_delete_session",
            "harness_runner_held_step_number",
            "harness_runner_held_step_ref",
            "harness_runner_legacy_discard_attempted",
            "harness_runner_moved_message_client",
            "harness_runner_moved_message_send",
            "harness_runner_open_turn_note",
            "harness_runner_post_tool_by_call",
            "harness_runner_ride_without_ref",
            "harness_runner_routing_admissions_session",
            "harness_runner_run_by_id",
            "harness_runner_sealed_move_id",
            "harness_runner_sealed_package_cut",
            "harness_runner_send_client",
            "harness_runner_step_picture_bytes",
            "harness_runner_stopped_step_ref",
            "harness_runner_stopped_step_request",
            "harness_runner_stopped_step_response",
            "harness_runner_stopped_step_run",
            "harness_runner_stream_discard_confirmed",
            "harness_runner_stream_discard_due",
            "harness_runner_stream_discard_warning",
            "harness_runner_submit_run",
            "harness_runner_tool_call_by_provider_key",
            "harness_runner_tool_call_prune",
            "harness_runner_tool_call_recovery",
            "harness_runner_tool_result_by_part",
            "harness_runner_unsettled_run",
            "harness_runner_unsettled_send",
            "harness_runner_yielded_call_by_provider_key",
            "runner_move_freeze_cut",
            "runner_move_receive_cut",
            "thalamus_import_pending_cleanup_due",
            "thalamus_import_preparation_due",
            "thalamus_import_preparation_install_key",
            "thalamus_import_preparation_live",
            "harness_runner_bring_back",
            "harness_runner_bring_back_owed",
            "harness_runner_budget_release",
            "harness_runner_card_withdrawal",
            "harness_runner_client_message",
            "harness_runner_closed_part",
            "harness_runner_closed_session",
            "harness_runner_fetched",
            "harness_runner_fragment_delete",
            "harness_runner_head_backup",
            "harness_runner_held_step",
            "harness_runner_imported_display",
            "harness_runner_imported_media",
            "harness_runner_journal_position",
            "harness_runner_late_dispatch_epoch",
            "harness_runner_legacy_discard",
            "harness_runner_limits_word",
            "harness_runner_live_name",
            "harness_runner_media_boundary",
            "harness_runner_move_stream",
            "harness_runner_move_stream_id",
            "harness_runner_moved_message",
            "harness_runner_own_signs",
            "harness_runner_payer_pending_run",
            "harness_runner_pending_import",
            "harness_runner_post_tool",
            "harness_runner_pre_tool",
            "harness_runner_restored_session",
            "harness_runner_retirement_erase",
            "harness_runner_routing_admissions",
            "harness_runner_sealed_move",
            "harness_runner_sealed_package",
            "harness_runner_sealed_reply",
            "harness_runner_step_picture",
            "harness_runner_stopped_step",
            "harness_runner_stream_discard",
            "harness_runner_stream_version",
            "harness_runner_tool_result",
            "runner_move_cut",
            "runner_move_freeze",
            "runner_move_receive",
            "runner_move_reply",
            "thalamus_block_order",
            "thalamus_import_claim",
            "thalamus_import_deletion",
            "thalamus_import_installed",
            "thalamus_import_pending_cleanup",
            "thalamus_import_pending_release",
            "thalamus_import_preparation",
            "thalamus_import_range",
            "thalamus_import_receipt",
            "harness_runner_drop_late_dispatch_epoch",
            "harness_runner_post_tool_drop",
            "harness_runner_tool_result_drop_proof",
            "runner_retirement_erase_before_activation",
            "thalamus_import_count_deletion",
        ],
    );
    let conn = Connection::open(&path).unwrap();
    assert_eq!(versions(&conn), expected);
    assert_eq!(old_rows(&conn), old_before);
    assert_eq!(seeds(&conn), seeds_before);
}

#[test]
fn block_order_chain_allows_the_previous_main_store_to_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let descriptor = serde_json::from_value(tests::ack(&path).storage.unwrap()).unwrap();
    let store = crate::removals::open(&descriptor).unwrap();
    // The previous main build has every chain but block order's.
    let previous: Vec<_> = crate::store_schema::CHAINS
        .iter()
        .filter(|(name, _)| *name != "thalamus_block_order")
        .copied()
        .collect();
    assert_eq!(previous.len() + 1, crate::store_schema::CHAINS.len());
    for &(name, chain) in &previous {
        thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
    }
    store.with_conn_fenced(|_| Ok(())).unwrap();
    let schema = store.with_read(|conn| Ok(stored_schema(conn))).unwrap();
    crate::store_schema::migrate(&store).unwrap();
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO thalamus_block_order VALUES ('session','reply','[0,2]','[]')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    drop(store);

    let old = crate::removals::open(&descriptor).unwrap();
    for &(name, chain) in &previous {
        thalamus_high_water::restore_install::apply(&old, name, chain).unwrap();
    }
    let mut after = old.with_read(|conn| Ok(stored_schema(conn))).unwrap();
    after.retain(|(_, name, _)| name != "thalamus_block_order");
    assert_eq!(after, schema);
    let orders: String = old
        .with_read(|conn| {
            conn.query_row("SELECT orders FROM thalamus_block_order", [], |row| {
                row.get(0)
            })
        })
        .unwrap();
    assert_eq!(orders, "[0,2]");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupted_squash_finishes_from_a_fresh_or_squash_point_store() {
    let dir = tempfile::tempdir().unwrap();
    let fresh = tests::started_schema(&dir.path().join("reference.db"));
    for upgraded in [false, true] {
        let case = tempfile::tempdir().unwrap();
        let path = case.path().join("store.db");
        if upgraded {
            from_squash_point(&path);
        }
        let hello = tests::ack(&path);
        let descriptor = serde_json::from_value(hello.storage.clone().unwrap()).unwrap();
        let store = cortexkit_store::open_sqlite(&descriptor).unwrap();
        let (name, chain) = crate::store_schema::CHAINS[0];
        thalamus_high_water::restore_install::apply(&store, name, chain).unwrap();
        let (mut expected, old_before) = store
            .with_read(|conn| Ok((versions(conn), old_rows(conn))))
            .unwrap();
        assert_eq!(expected.len(), if upgraded { 60 } else { 1 });
        drop(store);
        tests::await_lease(&path, std::time::Duration::from_secs(2));
        expected.extend(new_chains());
        assert_eq!(tests::started_schema(&path), fresh);
        let conn = Connection::open(&path).unwrap();
        assert_eq!(versions(&conn), expected);
        assert_eq!(old_rows(&conn), old_before);
        assert_eq!(seeds(&conn), (0, 9, [1, 0, 0, 0, 0]));
    }
}

#[test]
fn a_store_before_the_squash_point_is_refused_before_migrating() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    drop(from_squash_point(&path));
    let hello = tests::ack(&path);
    let descriptor = serde_json::from_value(hello.storage.clone().unwrap()).unwrap();
    let problem = format!("store_before_squash_point: {OLD_VERSION}");
    let writer = cortexkit_store::open_sqlite(&descriptor).unwrap();
    writer.with_conn_fenced(|tx| {
        tx.execute("DELETE FROM cortexkit_schema_version WHERE namespace='harness_ledger' AND version=5", [])
    }).unwrap();
    let expected = writer.with_read(|conn| Ok(versions(conn))).unwrap();
    let refusal = preflight::check_store(&descriptor).unwrap_err();
    assert_eq!(refusal.problems, std::slice::from_ref(&problem));
    assert_eq!(refusal.sentence(), wire::start_hold::OLDER_STORE);
    drop(writer);
    let error = wire::open_ledger(&hello)
        .err()
        .expect("opened a pre-squash store");
    assert_eq!(
        error.to_string(),
        format!("start refused by its compatibility preflight: {problem}")
    );
    assert_eq!(versions(&Connection::open(&path).unwrap()), expected);
}

#[test]
fn a_partial_old_chain_set_is_refused_even_with_a_new_chain() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let conn = from_squash_point(&path);
    conn.execute_batch(
        "DELETE FROM cortexkit_schema_version WHERE namespace='runner_window';
         INSERT INTO cortexkit_schema_version VALUES ('thalamus', 1, 0);",
    )
    .unwrap();
    drop(conn);
    let hello = tests::ack(&path);
    let error = wire::open_ledger(&hello)
        .err()
        .expect("opened a partial old store");
    assert_eq!(error.to_string(), "start refused by its compatibility preflight: store_before_squash_point: run Thalamus build fed625f31 first; runner_window is missing (expected version 3)");
}
