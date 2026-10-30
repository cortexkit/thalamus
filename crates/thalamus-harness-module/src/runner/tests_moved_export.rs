//! `export-moved-session pages` on a moved session's applied database: the pages are
//! the adoption lineage as this runner serves it, and the Setup is the one it sends.
use super::*;
use rusqlite::params;
use std::ffi::OsString;

const SESSION: &str = "ses_moved";

/// An applied copy of a moved session: two messages before the cut, then the cut `m3`,
/// the standalone marker the move keyed, its uncounted summary, and the later turns.
fn applied_database(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("opencode.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);
         CREATE TABLE part(id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);",
    )
    .unwrap();
    let message = |id: &str, at: i64, data: Value, parts: &[Value]| {
        conn.execute(
            "INSERT INTO message VALUES (?1,?2,?3,?3,?4)",
            params![id, SESSION, at, data.to_string()],
        )
        .unwrap();
        for (index, part) in parts.iter().enumerate() {
            conn.execute(
                "INSERT INTO part VALUES (?1,?2,?3,?4,?4,?5)",
                params![
                    format!("prt_{id}_{index}"),
                    id,
                    SESSION,
                    at,
                    part.to_string()
                ],
            )
            .unwrap();
        }
    };
    let text = |text: &str| json!({"type":"text","text":text});
    message(
        "m1",
        1,
        json!({"role":"user","time":{"created":1}}),
        &[text("one")],
    );
    message(
        "m2",
        2,
        json!({"role":"assistant","time":{"created":2,"completed":2}}),
        &[text("two")],
    );
    let key = json!({"tag_checkpoint":40,"session":SESSION,"message_count":2,
        "head_cut":{"mid":"m2","digest":"d".repeat(64),"written_at":2}});
    message(
        "m3",
        3,
        json!({"role":"user","time":{"created":3}}),
        &[
            text("summary of one and two"),
            json!({"type":"compaction","auto":false,"cortexkit":key}),
        ],
    );
    message(
        "m4",
        4,
        json!({"role":"assistant","summary":true,"finish":"stop","parentID":"m3","time":{"created":4,"completed":4}}),
        &[text("summary")],
    );
    message(
        "m5",
        5,
        json!({"role":"user","time":{"created":5}}),
        &[text("five")],
    );
    message(
        "m6",
        6,
        json!({"role":"assistant","time":{"created":6,"completed":6}}),
        &[text("six")],
    );
    path
}

#[test]
fn the_export_pages_the_adoption_lineage_and_records_its_setup() {
    let dir = tempfile::tempdir().unwrap();
    let db = applied_database(dir.path());
    let plan = dir.path().join("plan.json");
    std::fs::write(&plan, compaction_tests::plan().to_string()).unwrap();
    let store = dir.path().join("live-store.db");
    rusqlite::Connection::open(&store).unwrap();
    let project = dir.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let out = dir.path().join("out");
    let args: Vec<OsString> = [
        "--db",
        db.to_str().unwrap(),
        "--session",
        SESSION,
        "--cut",
        "m3",
        "--tag-checkpoint",
        "40",
        "--plan",
        plan.to_str().unwrap(),
        "--model",
        "anthropic/claude-opus-5-5",
        "--window",
        "200000",
        "--output",
        "128000",
        "--project-root",
        project.to_str().unwrap(),
        "--store",
        store.to_str().unwrap(),
        "--out",
        out.to_str().unwrap(),
    ]
    .iter()
    .map(OsString::from)
    .collect();
    let exported = crate::moved_session::pages::run(
        crate::moved_session::pages::parse(args.into_iter()).unwrap(),
    )
    .unwrap_or_else(|error| panic!("export refused: {error}"));

    // A head's first lineage: `lin_` and 24 hex characters of the SHA-256 of
    // `{session_ref}:{lineage_no}:{native session}`, where a new session's `lineage_no`
    // is 1 above the store's lineage floor (0 here).
    let lineage = format!(
        "lin_{}",
        super::send::short(&format!("{}:1:{SESSION}", contract_session_ref(SESSION)))
    );
    let request = &exported.setup["request"];
    assert_eq!(request["lineage_id"], json!(lineage), "{request}");
    assert_eq!(request["session"], SESSION);
    assert!(request.get("newest").is_none(), "{request}");
    assert!(request.get("request_id").is_none() && request.get("now").is_none());
    assert_eq!(exported.setup["runner_module"], crate::MODULE_ID);
    // The provider compares this with the live module's `role.describe` at Setup, so it
    // must be what a running module serves: its host enforces every run limit.
    let served = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let live = fixture();
            *live.host.run_limits.lock().unwrap() = crate::runner::host::RunLimitSupport {
                no_tools: true,
                max_output_tokens: true,
                max_steps: true,
            };
            live.call(&owner(), "role.describe", json!({}))
                .await
                .unwrap()
        });
    assert_eq!(exported.setup["runner_describe"], served);
    assert_ne!(
        served,
        super::describe(),
        "the build default differs from the served answer"
    );

    // One page: the cut and the later turns, numbered from the certified count, the
    // summary never served, tags from the checkpoint up.
    assert_eq!(exported.pages.len(), 1);
    let page: Value = serde_json::from_str(&exported.pages[0]).unwrap();
    assert_eq!(page["lineage_id"], json!(lineage));
    assert!(page.get("next_from_ordinal").is_none(), "{page}");
    let messages = page["messages"].as_array().unwrap();
    let served: Vec<(&str, u64)> = messages
        .iter()
        .map(|entry| {
            (
                entry["mid"].as_str().unwrap(),
                entry["ordinal"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(served, [("m3", 2), ("m5", 3), ("m6", 4)], "{page}");
    assert_eq!(messages[0]["tags"][0]["tag"], "§41§", "{page}");
    for entry in messages {
        assert!(
            entry["digest"].is_string() && entry["part_digests"].is_array(),
            "{entry}"
        );
    }
}

/// A live store that already holds the session, or whose lineage floor was raised by a
/// restore, would give the head another first lineage than the export computes: both are
/// refused by name.
/// Writes the served `role.describe` answer to `THALAMUS_DESCRIBE_OUT` (`-` prints one
/// `SERVED_DESCRIBE=` line), for handing a provider the live answer without a daemon
/// call.
#[test]
#[ignore]
fn write_served_describe() {
    let Some(path) = std::env::var_os("THALAMUS_DESCRIBE_OUT") else {
        return;
    };
    let served = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let live = fixture();
            *live.host.run_limits.lock().unwrap() = crate::runner::host::RunLimitSupport {
                no_tools: true,
                max_output_tokens: true,
                max_steps: true,
            };
            live.call(&owner(), "role.describe", json!({}))
                .await
                .unwrap()
        });
    if path == "-" {
        println!("SERVED_DESCRIBE={served}");
    } else {
        std::fs::write(path, serde_json::to_vec(&served).unwrap()).unwrap();
    }
}

#[test]
fn the_export_refuses_a_live_store_it_cannot_reproduce() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("live-store.db");
    let conn = rusqlite::Connection::open(&store).unwrap();
    conn.execute_batch(
        "CREATE TABLE harness_runner_session(session_ref TEXT PRIMARY KEY, record TEXT);",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO harness_runner_session VALUES (?1, '{}')",
        [contract_session_ref(SESSION)],
    )
    .unwrap();
    drop(conn);
    let db = applied_database(dir.path());
    let plan = dir.path().join("plan.json");
    std::fs::write(&plan, compaction_tests::plan().to_string()).unwrap();
    let args: Vec<OsString> = [
        "--db",
        db.to_str().unwrap(),
        "--session",
        SESSION,
        "--cut",
        "m3",
        "--tag-checkpoint",
        "40",
        "--plan",
        plan.to_str().unwrap(),
        "--model",
        "anthropic/claude-opus-5-5",
        "--window",
        "200000",
        "--project-root",
        dir.path().to_str().unwrap(),
        "--store",
        store.to_str().unwrap(),
        "--out",
        dir.path().join("out").to_str().unwrap(),
    ]
    .iter()
    .map(OsString::from)
    .collect();
    let error = crate::moved_session::pages::run(
        crate::moved_session::pages::parse(args.into_iter()).unwrap(),
    )
    .err()
    .expect("the export ran against a store that already holds the session")
    .to_string();
    assert!(error.contains("already holds this session"), "{error}");
}
