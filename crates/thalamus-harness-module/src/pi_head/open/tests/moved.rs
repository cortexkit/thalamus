//! The second half of the Pi move proof. A head ran on a module started the old way, the
//! build at base f4b1bf49e where Pi heads were their own module, `thalamus-pi`: it took
//! turns with a plan tool call and an applied compaction view, and the first half
//! (`tests/pi_move/` in this crate, which `run.sh` there builds into that base build)
//! saved its store, session file and reads to `$PI_MOVE_IN`. Here `move-sessions` copies
//! the session into a `thalamus-harness` store, the merged module starts on it, and the
//! same Pi session reattaches.
use super::*;
use crate::StoreAssembly;

/// Every page of `method` from `params` on, as `binding` reads it: `session.read` pages
/// by `next_from_ordinal`; `session.history` is read as one page, since its cursors are
/// opaque and name the session's reference.
async fn pages(
    runner: &crate::runner::Runner,
    binding: &crate::runner::Binding,
    method: &str,
    params: Value,
) -> Vec<Value> {
    let mut params = params;
    let mut pages = Vec::new();
    for _ in 0..50 {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        let reply = runner
            .dispatch(binding, &body)
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
        let page: Value = serde_json::from_str(&reply).unwrap();
        let next = page["next_from_ordinal"].as_u64();
        pages.push(page);
        match next {
            Some(next) if method == "session.read" => params["from_ordinal"] = json!(next),
            _ => return pages,
        }
    }
    panic!("{method} never finished paging")
}

/// `value` without its `call_carrier` members, and the carriers they named, in order.
fn without_carriers(value: &Value) -> (Value, Vec<String>) {
    fn strip(value: &mut Value, found: &mut Vec<String>) {
        match value {
            Value::Object(object) => {
                if let Some(carrier) = object.remove("call_carrier") {
                    found.push(carrier.as_str().unwrap_or_default().to_owned());
                }
                object.values_mut().for_each(|value| strip(value, found));
            }
            Value::Array(items) => items.iter_mut().for_each(|value| strip(value, found)),
            _ => {}
        }
    }
    let mut stripped = value.clone();
    let mut found = Vec::new();
    strip(&mut stripped, &mut found);
    (stripped, found)
}

/// Every `call_key` in `value`.
fn call_keys(value: &Value) -> Vec<String> {
    let mut keys = Vec::new();
    let mut stack = vec![value];
    while let Some(value) = stack.pop() {
        match value {
            Value::Object(object) => {
                if let Some(key) = object.get("call_key").and_then(Value::as_str) {
                    keys.push(key.to_owned());
                }
                stack.extend(object.values());
            }
            Value::Array(items) => stack.extend(items),
            _ => {}
        }
    }
    keys
}

/// The rows of `table` holding `session_ref`, without that column, in a fixed order.
fn rows_of(path: &Path, table: &str, session_ref: &str) -> Vec<Vec<rusqlite::types::Value>> {
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let columns: Vec<String> = conn
        .prepare("SELECT name FROM pragma_table_info(?1) WHERE name <> 'session_ref' ORDER BY cid")
        .unwrap()
        .query_map([table], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let list = columns.join(",");
    let mut rows: Vec<Vec<rusqlite::types::Value>> = conn
        .prepare(&format!(
            "SELECT {list} FROM {table} WHERE session_ref = ?1"
        ))
        .unwrap()
        .query_map([session_ref], |row| {
            (0..columns.len()).map(|i| row.get(i)).collect()
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

/// A Pi head moved from `thalamus-pi` into `thalamus-harness` keeps its history, its
/// compaction and its calls' keys:
/// - its reads after the move are the reads before it, message for message, with the same
///   ordinals and digests, except that each call made before the move now names
///   `thalamus-pi` as its `call_carrier`;
/// - its compaction state is copied as it was: the applied view, the window checkpoint
///   (`window_base`) and the stored applied-view records, apart from the session reference
///   they are keyed by, and the next model request renders from that view;
/// - it takes a turn, and a call it makes after the move has this module's key
///   (`<Pi session id>/<entry id>/<call id>`) and no carrier, while the call before the move
///   keeps its old key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), python3, and PI_MOVE_IN from the first half"]
async fn real_pi_head_moved_from_thalamus_pi_keeps_its_history_view_and_calls() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let input = PathBuf::from(std::env::var("PI_MOVE_IN").expect("PI_MOVE_IN names a folder"));
    let before: Value =
        serde_json::from_slice(&std::fs::read(input.join("before.json")).unwrap()).unwrap();
    let session = before["session"].as_str().unwrap().to_owned();
    let old_ref = before["session_ref"].as_str().unwrap().to_owned();
    let new_ref = crate::move_sessions::session_ref(crate::MODULE_ID, "pi", &session);
    assert_eq!(
        old_ref,
        crate::move_sessions::session_ref("thalamus-pi", "pi", &session)
    );

    // The merged module's store, made as a first start makes it, then stopped.
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("store.db");
    {
        let (store, ledger) = crate::tests::open(&target);
        // A first start records the display rules it serves under.
        crate::runner::store::Store::open(store.clone())
            .unwrap()
            .raise_history_for_display_rules(1)
            .unwrap();
        crate::neutral::store::CompactionStore::open(store.clone()).unwrap();
        crate::session_events::store::Bodies::open(store.clone()).unwrap();
        let high_water = ledger.lock().unwrap().high_water().unwrap();
        high_water.close().unwrap();
    }
    let report = crate::move_sessions::move_sessions(&crate::move_sessions::Args {
        from: input.join("store.db"),
        to: target.clone(),
        runner_from: "thalamus-pi".into(),
        harness: "pi".into(),
        sessions: vec![session.clone()],
        dry_run: false,
    })
    .unwrap();
    eprintln!("PI_MOVE_REPORT {}", serde_json::to_string(&report).unwrap());
    // The stored compaction state is the old runner's, row for row, apart from the
    // reference it is keyed by.
    for table in [
        "runner_compaction_session",
        "runner_compaction_progress",
        "runner_reply_view",
        "runner_part_number",
        "runner_history_floor",
    ] {
        let old = rows_of(&input.join("store.db"), table, &old_ref);
        assert_eq!(rows_of(&target, table, &new_ref), old, "{table}");
        eprintln!("PI_MOVE_TABLE {table} rows={}", old.len());
    }
    assert!(
        !rows_of(&target, "runner_reply_view", &new_ref).is_empty(),
        "the head has applied-view records to compare"
    );

    // The merged module starts on the store, and the same Pi session reattaches.
    let f = fixture_in(dir, |handle| Arc::new(handle));
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let cwd = PathBuf::from(before["cwd"].as_str().unwrap());
    std::fs::create_dir_all(&cwd).unwrap();
    // Pi resumes a copy, so the first half's file stays as it left it.
    let journal = tempfile::tempdir().unwrap();
    let file = journal.path().join("session.jsonl");
    std::fs::copy(input.join("session.jsonl"), &file).unwrap();
    let mut pi = start_real_pi_in(&f, &["--session".into(), file.into()], Some(&cwd)).await;
    assert_eq!(pi.session, session, "Pi resumed another session");
    let port = pi.port;
    let core = head_binding(&session, "prefrontal-core");
    let runner = f.endpoint.runner.clone();
    let call = |binding: crate::runner::Binding, method: &'static str, params: Value| {
        let runner = runner.clone();
        async move {
            let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
            let reply = runner
                .dispatch(&binding, &body)
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };

    // Reads: the same messages, ordinals and digests. Every call so far was made before
    // the move, so every call key names its old runner as its carrier.
    let read = json!(
        pages(
            &runner,
            &core,
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await
    );
    let history = json!(
        pages(
            &runner,
            &core,
            "session.history",
            json!({"from_ordinal": 1, "limit": 100, "form": "display"}),
        )
        .await
    );
    for (name, after) in [("read", &read), ("history", &history)] {
        // Kept beside the first half's reads, for a person comparing the two.
        std::fs::write(
            input.join(format!("after-{name}.json")),
            serde_json::to_vec_pretty(after).unwrap(),
        )
        .unwrap();
        let (mut stripped, carriers) = without_carriers(after);
        let mut expected = before[name].clone();
        // Positions a reader resumes from are opaque, and each names the session by a
        // digest of its reference: a read's `head` and history's `older` and `newer`.
        // A reader holding one from before the move reads again from a message instead.
        for pages in [&mut stripped, &mut expected] {
            for page in pages.as_array_mut().unwrap() {
                let page = page.as_object_mut().unwrap();
                for position in ["older", "newer"] {
                    page.remove(position);
                }
                if let Some(head) = page.get_mut("head").and_then(Value::as_object_mut) {
                    head.remove("session");
                }
            }
        }
        assert_eq!(stripped, expected, "{name} changed in the move");
        let keys = call_keys(after);
        assert!(!keys.is_empty(), "{name} serves no call key: {after}");
        assert_eq!(
            carriers,
            vec!["thalamus-pi".to_owned(); keys.len()],
            "{name}: every call made before the move names thalamus-pi as its carrier"
        );
        eprintln!("PI_MOVE_PRE_CUT_KEYS {name} {keys:?} carriers {carriers:?}");
    }

    // Compaction: the same applied view and window checkpoint.
    let mut provider = core.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    assert_eq!(
        call(provider.clone(), "session.applied_view", json!({})).await,
        before["applied_view"]
    );
    let window_base = runner
        .compaction()
        .unwrap()
        .sessions
        .window_base(&new_ref)
        .unwrap();
    assert_eq!(json!(window_base), before["window_base"]);
    assert!(window_base.is_some(), "the head has a window checkpoint");
    let head = call(
        provider.clone(),
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await["head"]
        .clone();
    assert_eq!(head["applied_view"], before["entries_head"]["applied_view"]);

    // The next step renders from the same view: its request starts with everything the
    // last request before the move held, the summary in place of the cut turn.
    core_turn(&runner, &core, &mut pi, "sixth", "SIXTH_TURN").await;
    let request = captures(port)
        .iter()
        .rfind(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("SIXTH_TURN")
        })
        .expect("the turn after the move reached the model")["body"]["messages"]
        .clone();
    let last = before["last_request"].as_array().unwrap();
    let messages = request.as_array().unwrap();
    assert!(messages.len() > last.len(), "{request}");
    assert_eq!(
        &messages[..last.len()],
        &last[..],
        "the first request after the move changed what the view rendered before it"
    );
    assert!(request.to_string().contains("SUMMARY_MARKER"));
    assert!(!request.to_string().contains("FIRST_TURN"));

    // A call made after the move has this module's key and no carrier; the one before it
    // keeps its old key and its carrier.
    core_turn(
        &runner,
        &core,
        &mut pi,
        "tool-after",
        "TOOL_TURN after the move",
    )
    .await;
    let read = json!(
        pages(
            &runner,
            &core,
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await
    );
    let mut carried = Vec::new();
    let mut own = Vec::new();
    for page in read.as_array().unwrap() {
        for message in page["messages"].as_array().unwrap() {
            for time in message["tool_times"].as_array().into_iter().flatten() {
                let Some(key) = time["call_key"].as_str() else {
                    continue;
                };
                match time["call_carrier"].as_str() {
                    Some(carrier) => carried.push((key.to_owned(), carrier.to_owned())),
                    None => own.push(key.to_owned()),
                }
            }
        }
    }
    eprintln!("PI_MOVE_CALLS carried {carried:?} own {own:?}");
    assert_eq!(carried.len(), 1, "{read}");
    let (old_key, carrier) = &carried[0];
    assert_eq!(carrier, "thalamus-pi");
    assert_eq!(old_key.split('/').count(), 2, "{old_key}");
    assert!(!old_key.starts_with(&format!("{session}/")), "{old_key}");
    assert_eq!(own.len(), 1, "{read}");
    assert!(own[0].starts_with(&format!("{session}/")), "{}", own[0]);
    assert_eq!(own[0].split('/').count(), 3, "{}", own[0]);
}
