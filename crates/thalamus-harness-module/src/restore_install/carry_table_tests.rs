use super::*;
use rusqlite::{params_from_iter, types::Value as Sql, Connection};
use thalamus_harness_runner::move_sessions::{carry, columns_of, quote, CarryTreatment, TABLES};

#[tokio::test]
async fn carry_one_row_from_every_classified_session_table() {
    let root = computer();
    let copy = root.path().join("snapshot.db");
    let staged = root.path().join("incoming.db");
    let fresh = close(runner(computer()));
    let schema = Connection::open(fresh.path().join("store.db")).unwrap();
    let live_db = Connection::open(&copy).unwrap();
    let staged_db = Connection::open(&staged).unwrap();
    let content = "{\"a\":1}";
    let digest = format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(content));
    for db in [&live_db, &staged_db] {
        db.execute_batch("CREATE TABLE numbering_seed (id INTEGER PRIMARY KEY AUTOINCREMENT)")
            .unwrap();
    }
    // Test the carry against the real column names. A row is seeded even in tables
    // whose real constraints would make it impossible for one chat to own every kind
    // of row at once (for example a pending arrival and an outgoing freeze).
    for &(table, _, rule, _) in TABLES {
        let columns = columns_of(&schema, table).unwrap();
        let names = columns
            .iter()
            .map(|name| quote(name))
            .collect::<Vec<_>>()
            .join(",");
        let name = quote(table);
        for db in [&live_db, &staged_db] {
            db.execute_batch(&format!("CREATE TABLE {name}({names})"))
                .unwrap();
        }
        let values = columns
            .iter()
            .map(|name| fixture(table, name, &digest, content));
        let placeholders = vec!["?"; columns.len()].join(",");
        live_db
            .execute(
                &format!("INSERT INTO {name} VALUES ({placeholders})"),
                params_from_iter(values),
            )
            .unwrap();
        if matches!(rule, CarryTreatment::Trigger) {
            staged_db
                .execute_batch(
                    "CREATE TRIGGER mirror_ref AFTER INSERT ON harness_runner_output_ref_set BEGIN
                    INSERT INTO harness_runner_output_ref_id(session_ref,ref_id,set_id,position)
                    SELECT NEW.session_ref, json_extract(value,'$.ref_id'), NEW.set_id, key
                    FROM json_each(NEW.records);
                 END;",
                )
                .unwrap();
        }
    }
    // Keep an unrelated cut from installing real write fences in this synthetic schema.
    live_db
        .execute("UPDATE runner_move_cut SET step='released'", [])
        .unwrap();
    drop(live_db);
    drop(staged_db);
    std::fs::create_dir(root.path().join("closed-history")).unwrap();
    let files = thalamus_high_water::restore_install::CarryFiles {
        staged: &staged,
        live_copy: &copy,
        live_dir: root.path(),
        same_store: false,
        reporter: &thalamus_high_water::restore_install::progress::silent(),
    };
    let (kept, _) = carry::chats(&files).unwrap();
    assert_eq!(kept, ["chat"]);
    let staged_db = Connection::open(&staged).unwrap();
    staged_db
        .execute("ATTACH ?1 AS local", [copy.to_str().unwrap()])
        .unwrap();
    for &(table, _, rule, _) in TABLES {
        let name = quote(table);
        let count: i64 = staged_db
            .query_row(&format!("SELECT count(*) FROM main.{name}"), [], |r| {
                r.get(0)
            })
            .unwrap();
        if let CarryTreatment::Leave(reason) = rule {
            assert!(!reason.is_empty(), "{table}");
            assert_eq!(count, 0, "{table}: {reason}");
            continue;
        }
        assert_eq!(count, 1, "{table}");
        let sequence = match rule {
            CarryTreatment::Numbered(sequence, _) => Some(sequence),
            CarryTreatment::Callback => Some("sequence"),
            _ => None,
        };
        let compared = columns_of(&schema, table)
            .unwrap()
            .iter()
            .filter(|col| Some(col.as_str()) != sequence)
            .map(|col| quote(col))
            .collect::<Vec<_>>()
            .join(",");
        let changed: i64 = staged_db.query_row(&format!(
            "SELECT count(*) FROM (SELECT {compared} FROM main.{name} EXCEPT SELECT {compared} FROM local.{name})"
        ), [], |r| r.get(0)).unwrap();
        assert_eq!(changed, 0, "{table}");
    }
}

fn fixture(table: &str, column: &str, digest: &str, content: &str) -> Sql {
    let text = |value: &str| Sql::Text(value.into());
    match (table, column) {
        ("harness_runner_session", "record") => text(
            &json!({"session":"chat","harness":"opencode2", "part":{"$part":digest}}).to_string(),
        ),
        ("harness_runner_session_part", "digest") => text(digest),
        ("harness_runner_session_part", "json") => text(content),
        ("harness_outbox", "receipt") => text(r#"{"request":{"session":"chat"}}"#),
        ("harness_fact_outbox", "body") => text(r#"{"session_ref":"chat"}"#),
        ("harness_runner_payer_outbox", "row") => {
            text(r#"{"harness":"opencode2","session":"chat"}"#)
        }
        ("harness_runner_routing_outbox", "params")
        | ("harness_runner_sealed_reply", "request") => text(r#"{"session_ref":"chat"}"#),
        ("harness_runner_closed_session", "earlier") => text("[]"),
        ("harness_runner_output_ref_set", "records") => text(r#"[{"ref_id":"chat"}]"#),
        (_, "seq" | "sequence") => Sql::Integer(33),
        (_, "position") => Sql::Integer(0),
        (_, "harness") => text("opencode2"),
        _ => text("chat"),
    }
}
