//! A moved session's history taken in from its rows file
//! (`crate::opencode2::driver::moved`) on a real OpenCode 2 server: what is stored is
//! what a server intake of the same session stores, the session is never listed from the
//! server, a file the server disagrees with is refused, and an intake a module stopped in
//! the middle of goes on after a restart.
use super::*;
use crate::opencode2::driver::moved::{BATCH, SAMPLES, STOP_AFTER};
use std::collections::BTreeMap;
use thalamus_harness_opencode::http::recorded;

/// A head plan with Magic Context as its compaction provider, as a moved session runs on.
fn managed() -> Value {
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    managed
}

/// A rig whose sessions' compaction provider is a scripted Magic Context.
async fn rig(label: &str) -> Rig {
    Rig::start_with(
        label,
        Some(Arc::new(super::super::test_providers::Mc::default())),
    )
    .await
}

/// The rows of a seed session of real turns, oldest first, as the server serves them: a
/// plain prompt, a reply that calls a tool, a prompt with an image attached, and a reply
/// that reasons, with the `idle` and switch rows OpenCode writes around them.
pub(super) async fn template(rig: &Rig) -> (String, Vec<Value>) {
    use base64::Engine;
    let seed = rig.binding("ses_rowsseed");
    let turns = [
        json!({"prompt": "First.", "send_id": "seed-1", "model": model(), "plan": plan(&["prefrontal-core"])}),
        json!({"prompt": "TOOL_TURN", "send_id": "seed-2"}),
    ];
    for send in turns {
        let status = rig.turn(&seed, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let id = upload(rig, &seed, &png).await;
    let status = rig
        .turn(
            &seed,
            json!({"prompt": "Look at this.", "send_id": "seed-3",
                "content": [{"type": "upload", "upload_id": id}]}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let status = rig
        .turn(
            &seed,
            json!({"prompt": "THINK_USAGE, then answer.", "send_id": "seed-4"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let native = native_of(rig, &seed);
    let rows = served(rig, &native);
    for kind in ["tool", "reasoning"] {
        assert!(
            rows.iter()
                .filter_map(|row| row["content"].as_array())
                .flatten()
                .any(|part| part["type"] == kind),
            "the seed has no {kind} part: {rows:?}"
        );
    }
    assert!(
        rows.iter().any(|row| row.to_string().contains(PNG)),
        "the seed has no attachment"
    );
    (native, rows)
}

/// A history of `copies` copies of `template`, the rows of session `seed`, as session
/// `id`'s: each copy's messages under ids and creation times of their own, in order, and
/// without the seed's delivery receipts.
pub(super) fn history(template: &[Value], seed: &str, id: &str, copies: usize) -> Vec<Value> {
    let start_ms = 1_780_000_000_000u64;
    // Message ids are unique across a server: each session's carry a tag from its id.
    let tag = &id[id.len() - 4..];
    let mut rows = Vec::new();
    for copy in 0..copies {
        let mut ids = Vec::new();
        for (at, row) in template.iter().enumerate() {
            let n = (copy * template.len() + at) as u64;
            ids.push((
                row["id"].as_str().unwrap().to_owned(),
                format!("msg_{:012x}{tag}{n:010}", (start_ms + n) * 0x1000),
                start_ms + n,
            ));
        }
        for (row, (_, new, created)) in template.iter().zip(&ids) {
            let mut row = row.clone();
            if let Some(metadata) = row.get_mut("metadata").and_then(Value::as_object_mut) {
                metadata.remove(crate::runner::store::entry_codec::opencode2::DELIVERY_KEY);
            }
            replace_strings(&mut row, seed, id);
            for (old, new, _) in &ids {
                replace_strings(&mut row, old, new);
            }
            row["id"] = json!(new);
            row["time"]["created"] = json!(created);
            if row["time"]["completed"].is_number() {
                row["time"]["completed"] = json!(created);
            }
            rows.push(row);
        }
    }
    rows
}

/// Session `id` on the rig's server, holding `rows`, in `folder`.
pub(super) fn import(rig: &Rig, id: &str, folder: &std::path::Path, rows: &[Value]) {
    let mut info = server_api(
        rig,
        "POST",
        "/api/session",
        Some(&json!({"location": {"directory": folder}})),
    )["data"]
        .clone();
    info["id"] = json!(id);
    // On the agent and model the head is started with, so its start writes no switch
    // rows: those get ids and times of each server's own, which two servers can't share.
    info["agent"] = json!("build");
    info["model"] = json!({"providerID": "probe", "id": "probe"});
    let imported = server_api(
        rig,
        "POST",
        "/api/experimental/session/import",
        Some(&json!({"info": info, "messages": rows})),
    );
    assert_eq!(imported["data"]["id"], json!(id), "{imported}");
}

/// Every message of session `id`, oldest first, as the server's API serves it.
fn served(rig: &Rig, id: &str) -> Vec<Value> {
    let mut rows = Vec::new();
    let mut path = format!("/api/session/{id}/message?limit=100&order=asc");
    loop {
        let page = server_api(rig, "GET", &path, None);
        rows.extend(
            page["data"]
                .as_array()
                .unwrap_or_else(|| panic!("{page}"))
                .clone(),
        );
        match page["cursor"]["next"].as_str() {
            Some(next) => path = format!("/api/session/{id}/message?limit=100&cursor={next}"),
            None => return rows,
        }
    }
}

/// Put `rows` in the rig's module data folder as session `id`'s rows file, through the
/// `install-moved-rows` command.
fn install(rig: &Rig, id: &str, rows: &[Value]) {
    let from = rig.root.join(format!("{id}-rows.jsonl"));
    let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
    std::fs::write(&from, text).unwrap();
    let args = [
        "--data".into(),
        rig.root.clone().into_os_string(),
        "--session".into(),
        id.into(),
        "--from".into(),
        from.into_os_string(),
    ];
    assert_eq!(crate::moved_rows::run(args.to_vec()), 0);
}

/// Session `id`'s binding, in `folder`, the folder its server session is in.
fn moved_binding(rig: &Rig, id: &str, folder: &std::path::Path) -> super::super::Binding {
    let mut binding = rig.binding(id);
    binding.set_folder(folder);
    binding
}

/// Start and adopt the server's session `binding` names as a head, as core does with a
/// session moved in.
async fn adopt(rig: &Rig, binding: &super::super::Binding) {
    let started = rig
        .call(
            binding,
            "harness.host_start",
            json!({"send_id": "moved-start", "plan": managed(), "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        binding,
        "session.adopt",
        json!({"send_id": "moved-adopt", "plan": managed()}),
    )
    .await;
}

/// The newest message of session `id` the runner stores an entry of, as the server lists
/// it now.
fn newest_entry(rig: &Rig, id: &str) -> String {
    let page = server_api(
        rig,
        "GET",
        &format!("/api/session/{id}/message?limit=20&order=desc"),
        None,
    );
    page["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| crate::runner::store::entry_codec::opencode2::model_role(row).is_some())
        .and_then(|row| row["id"].as_str())
        .unwrap()
        .to_owned()
}

/// Wait until the runner stores session `id`'s newest message, and its passes are done.
async fn taken_in(rig: &Rig, binding: &super::super::Binding, id: &str) {
    let reference = binding.session_ref().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(300);
    loop {
        let newest = newest_entry(rig, id);
        if rig.runner.newest_stored_mid(&reference).unwrap().as_deref() == Some(newest.as_str()) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the history wasn't taken in"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    // Passes the server's events started meanwhile end.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
}

/// Each runner table keyed by session holding rows of `reference`, as JSON objects by
/// column, sorted, with the columns `skip` names (by table, `*` for every table) left out.
fn index(
    rig: &Rig,
    reference: &str,
    skip: &[(&str, &str)],
) -> BTreeMap<String, Vec<BTreeMap<String, Value>>> {
    rig.store
        .with_conn(|conn| {
            let tables = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut out = BTreeMap::new();
            for table in tables {
                let keyed: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name='session_ref')",
                    [&table],
                    |r| r.get(0),
                )?;
                if !keyed {
                    continue;
                }
                let mut query =
                    conn.prepare(&format!("SELECT * FROM \"{table}\" WHERE session_ref=?1"))?;
                let names: Vec<String> = query.column_names().map(|n| n.to_string()).collect();
                let mut rows = Vec::new();
                let mut found = query.query([reference])?;
                while let Some(row) = found.next()? {
                    let mut columns = BTreeMap::new();
                    for (at, name) in names.iter().enumerate() {
                        if skip
                            .iter()
                            .any(|(t, c)| (*t == table || *t == "*") && c == name)
                        {
                            continue;
                        }
                        use rusqlite::types::ValueRef;
                        let value = match row.get_ref(at)? {
                            ValueRef::Null => Value::Null,
                            ValueRef::Integer(v) => json!(v),
                            ValueRef::Real(v) => json!(v),
                            ValueRef::Text(v) => json!(String::from_utf8_lossy(v)),
                            ValueRef::Blob(v) => json!(format!("blob:{}", v.len())),
                        };
                        columns.insert(name.clone(), value);
                    }
                    rows.push(columns);
                }
                if !rows.is_empty() {
                    if table == "harness_runner_event" {
                        events(&mut rows);
                    }
                    rows.sort_by_key(|row| serde_json::to_string(row).unwrap());
                    out.insert(table, rows);
                }
            }
            Ok(out)
        })
        .unwrap()
}

/// A session's events, with the order of its messages' events kept: each event's
/// `_order`, the time it was queued at, and its place in the store's log (`wal_seq`,
/// `sub_index`, which count every session's events) are left out, and an event about a
/// message gets its position among the session's message events in their place. Where
/// an event about the session itself (its adoption, a restart's resume) falls among the
/// message events depends on when the operation came, not on the history.
fn events(rows: &mut [BTreeMap<String, Value>]) {
    rows.sort_by_key(|row| (row["wal_seq"].as_i64(), row["sub_index"].as_i64()));
    let mut position = 0u64;
    for row in rows.iter_mut() {
        row.remove("wal_seq");
        row.remove("sub_index");
        let mut event: Value = serde_json::from_str(row["event"].as_str().unwrap()).unwrap();
        event.as_object_mut().unwrap().remove("_order");
        if event["event"]["mid"].is_string() {
            row.insert("position".into(), json!(position));
            position += 1;
        }
        row.insert("event".into(), event);
    }
}

/// The columns two runners may store differently for the same session's history, each
/// with the reason.
const NOT_COMPARED: &[(&str, &str)] = &[
    // The key the rows are read by.
    ("*", "session_ref"),
    // The session's own record: the server folder its content is read from, and when
    // its record was written. No message's index is in it.
    ("harness_runner_session", "record"),
    ("harness_runner_session", "updated_at"),
    // The adopt's reply: it names the newest ordinal stored when the adopt answered,
    // which an adopt answering while the intake still runs gives earlier.
    ("harness_runner_adopt", "record"),
    // Where the host's content is read from: the server's state folder, one per rig.
    ("harness_runner_content_source", "locator"),
    // When admission read each tool catalog: the moment each runner admitted the plan.
    ("harness_runner_tool_catalog_probe", "attempted_at_ms"),
];

/// The server and file intakes store the same history and session events, but only
/// the server intake publishes the history's message lifecycle as live activity.
fn same_index(
    a: &BTreeMap<String, Vec<BTreeMap<String, Value>>>,
    b: &BTreeMap<String, Vec<BTreeMap<String, Value>>>,
) {
    assert!(
        [a, b]
            .iter()
            .all(|index| !index.contains_key("thalamus_block_order")),
        "neither intake announces blocks for stored history"
    );
    let mut differ = Vec::new();
    for table in a
        .keys()
        .chain(b.keys())
        .collect::<std::collections::BTreeSet<_>>()
    {
        let (mut x, y) = (
            a.get(table).cloned().unwrap_or_default(),
            b.get(table).cloned().unwrap_or_default(),
        );
        if table == "harness_runner_event" {
            let file_messages = y
                .iter()
                .filter(|row| row["event"]["event"]["mid"].is_string())
                .count();
            assert_eq!(
                file_messages, 0,
                "moved-file history publishes no lifecycle"
            );
            let before = x.len();
            x.retain(|row| !row["event"]["event"]["mid"].is_string());
            assert!(x.len() < before, "ordinary server history still publishes");
            eprintln!(
                "MOVED_ROWS_LIFECYCLE server={} file={file_messages}",
                before - x.len()
            );
        }
        if x == y {
            continue;
        }
        let mut columns = std::collections::BTreeSet::new();
        for (row_a, row_b) in x.iter().zip(&y) {
            for (name, value) in row_a {
                if row_b.get(name) != Some(value) {
                    columns.insert(name.clone());
                }
            }
        }
        let first = x
            .iter()
            .zip(&y)
            .find(|(row_a, row_b)| row_a != row_b)
            .map(|(row_a, row_b)| format!("{row_a:?}\n  vs {row_b:?}"))
            .unwrap_or_default();
        differ.push(format!(
            "{table}: {} rows vs {}, differing columns {columns:?}\n  first: {}",
            x.len(),
            y.len(),
            &first[..first.len().min(2_000)]
        ));
    }
    assert!(
        differ.is_empty(),
        "the indexes differ:\n{}",
        differ.join("\n")
    );
}

/// The tables a server intake writes for each message of a moved history, which the
/// comparison must cover. The event comparison distinguishes the server's live
/// publication from the file's silent history intake.
const INDEX_TABLES: &[&str] = &[
    "harness_runner_entry",
    "harness_runner_message_index",
    "harness_runner_message_numbers",
    "harness_runner_entry_part",
    "harness_runner_entry_media",
    "harness_runner_lineage",
    "harness_runner_window",
    "harness_runner_event",
];

/// Two runners, each on a server holding the same moved session: one takes the history
/// in from the server as a moved head is today, the other from a rows file saved from its
/// server's API. Both store the same history index, but only the server intake publishes
/// message lifecycle events. The file intake lists no page of the session beyond the
/// newest, and reads by id only the lines it checks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_moved_rows_file_is_taken_in_as_a_server_intake_would() {
    const ID: &str = "ses_movedrowssame";
    let (server, file) = tokio::join!(rig("moved-rows-server"), rig("moved-rows-file"));
    let (seed, template) = template(&server).await;
    let rows = history(&template, &seed, ID, 400 / template.len() + 1);
    let folder = crate::tests::scratch::scratch("moved-rows-same-project");
    import(&server, ID, &folder, &rows);
    import(&file, ID, &folder, &rows);
    let saved = served(&file, ID);
    assert_eq!(saved.len(), rows.len());
    assert!(saved.len() > BATCH, "the file takes more than one batch");
    install(&file, ID, &saved);

    // The file rig first, alone: both servers hold a session of the same id, and the
    // recorder tells them apart only by when they ran.
    let (a, b) = (
        moved_binding(&server, ID, &folder),
        moved_binding(&file, ID, &folder),
    );
    let recorder = recorded::session(ID);
    adopt(&file, &b).await;
    taken_in(&file, &b, ID).await;
    let (lists, by_id) = listed_no_further_than_the_newest_page(&recorder, &saved);
    assert!(by_id <= SAMPLES + 1, "{:?}", recorder.reads_by_id());
    eprintln!(
        "MOVED_ROWS_REQUESTS file: lists={lists} by_id={by_id} all={} reply_bytes={}",
        recorder.requests().len(),
        recorder.reply_bytes()
    );
    drop(recorder);
    assert!(
        file.root
            .join(format!("moved-rows/{ID}.jsonl.taken"))
            .is_file(),
        "the file was taken in"
    );
    assert!(!file.root.join(format!("moved-rows/{ID}.jsonl")).exists());
    let recorder = recorded::session(ID);
    adopt(&server, &a).await;
    taken_in(&server, &a, ID).await;
    eprintln!(
        "MOVED_ROWS_REQUESTS server: lists={} by_id={} all={} reply_bytes={}",
        recorder.lists().len(),
        recorder.reads_by_id().len(),
        recorder.requests().len(),
        recorder.reply_bytes()
    );

    let reference = a.session_ref().unwrap();
    let ours = index(&server, &reference, NOT_COMPARED);
    let theirs = index(&file, &reference, NOT_COMPARED);
    for table in INDEX_TABLES {
        assert!(
            ours.contains_key(*table),
            "no {table} rows: {:?}",
            ours.keys()
        );
    }
    same_index(&ours, &theirs);
    eprintln!(
        "MOVED_ROWS_SAME tables={:?} entries={}",
        ours.keys().collect::<Vec<_>>(),
        ours["harness_runner_entry"].len()
    );
    drop(recorder);
    server.running.shutdown().await;
    file.running.shutdown().await;
}

/// The requests a runner made for session `id` while a test recorded them: every list
/// asks for the newest page and none goes on from a cursor, and no message is read by id
/// but the file's lines the check reads.
fn listed_no_further_than_the_newest_page(
    recorder: &recorded::Recorder,
    lines: &[Value],
) -> (usize, usize) {
    let lists = recorder.lists();
    assert!(!lists.is_empty(), "the check reads the newest page");
    for list in &lists {
        assert_eq!(
            (list.order.as_deref(), list.cursor.as_deref()),
            (Some("desc"), None),
            "a list went past the newest page: {lists:?}"
        );
        assert!(
            list.limit.is_some_and(|limit| limit <= 8),
            "a list asked for more than the first page: {lists:?}"
        );
    }
    let by_id = recorder.reads_by_id();
    let ids: std::collections::HashSet<&str> =
        lines.iter().filter_map(|row| row["id"].as_str()).collect();
    assert!(
        by_id.iter().all(|mid| ids.contains(mid.as_str())),
        "a read by id of a message outside the file: {by_id:?}"
    );
    (lists.len(), by_id.len())
}

/// Wait until the driver refuses session `id`'s rows file, and answer health's reason.
async fn refused(rig: &Rig, id: &str) -> String {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        if let Some((reason, _)) = rig.running.host().moved_rows_health() {
            if reason.contains(id) {
                return reason;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the file of {id} was never refused"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// A rows file the server disagrees with is refused: a file with a line changed (one of
/// the lines the check reads; the check is a sample), and a file whose last line the
/// server doesn't hold. Nothing of either is stored, health names each session and the
/// first line that differs, the file stays in place, and the session is never listed
/// from the server instead; a pass soon after doesn't check the file again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_moved_rows_file_the_server_disagrees_with_is_refused() {
    let rig = rig("moved-rows-refused").await;
    let (seed, template) = template(&rig).await;
    let folder = crate::tests::scratch::scratch("moved-rows-refused-project");
    let changed_id = "ses_movedrowschanged";
    let extra_id = "ses_movedrowsextra";
    for id in [changed_id, extra_id] {
        import(
            &rig,
            id,
            &folder,
            &history(&template, &seed, id, 200 / template.len() + 1),
        );
    }

    // One line changed: the middle line the check reads.
    let mut changed = served(&rig, changed_id);
    let at = crate::moved_rows::sample(changed.len(), SAMPLES)[SAMPLES / 2];
    changed[at]["time"]["created"] = json!(changed[at]["time"]["created"].as_u64().unwrap() + 1);
    let changed_mid = changed[at]["id"].as_str().unwrap().to_owned();
    install(&rig, changed_id, &changed);
    // A last line the server doesn't hold.
    let mut extra = served(&rig, extra_id);
    let mut last = extra.last().unwrap().clone();
    last["id"] = json!("msg_ffffffffffffRWSNOTONSERVER");
    extra.push(last);
    install(&rig, extra_id, &extra);

    for (id, lines, differs) in [
        (changed_id, &changed, changed_mid.as_str()),
        (extra_id, &extra, "msg_ffffffffffffRWSNOTONSERVER"),
    ] {
        let recorder = recorded::session(id);
        let binding = moved_binding(&rig, id, &folder);
        adopt(&rig, &binding).await;
        let reason = refused(&rig, id).await;
        assert!(reason.contains(&format!("{id} (at {differs})")), "{reason}");
        let reference = binding.session_ref().unwrap();
        assert_eq!(
            rig.runner.newest_stored_mid(&reference).unwrap(),
            None,
            "nothing stored"
        );
        assert!(
            rig.root.join(format!("moved-rows/{id}.jsonl")).is_file(),
            "the file stays"
        );
        let checked = listed_no_further_than_the_newest_page(&recorder, lines);
        assert!(checked.1 <= SAMPLES, "{:?}", recorder.reads_by_id());
        // Passes the server's events start meanwhile neither check the file again within
        // the minute nor list the session.
        let before = recorder.requests().len();
        rig.running.driver().wake(id);
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        let after = recorder.requests();
        assert!(
            after[before..]
                .iter()
                .all(|request| !request.path.contains("/message")),
            "a pass read the session again: {:?}",
            &after[before..]
        );
        assert_eq!(rig.runner.newest_stored_mid(&reference).unwrap(), None);
        eprintln!(
            "MOVED_ROWS_REFUSED {id}: {reason}; lists={} by_id={}",
            checked.0, checked.1
        );
    }
    rig.running.shutdown().await;
}

fn stored_resumes(rig: &Rig, reference: &str) -> i64 {
    rig.store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT count(*) FROM harness_runner_event
                 WHERE session_ref=?1 AND json_extract(event,'$.event')='resume'",
                [reference],
                |row| row.get(0),
            )
        })
        .unwrap()
}

/// Let the first watcher sweep finish before background recovery starts, without a
/// timer or other watcher sweep deciding the order.
async fn restart_after_early_sweep(rig: &mut Rig, reference: &str) {
    rig.running.shutdown().await;
    rig._watcher.abort();
    let _ = (&mut rig._watcher).await;
    let (runner, running, watcher) = Rig::open_with_watcher(
        &rig.store,
        &rig.ledger,
        &rig.config,
        &rig.root,
        &rig.provider,
        rig.mc.as_ref(),
        rig.generation,
        None,
        rig.vault.as_ref(),
        &rig.secrets,
        false,
        false,
    )
    .await;
    assert!(watcher.is_none());
    running.host().start_server().await.unwrap();

    assert_eq!(runner.recovery_status()["scanning"], true);
    assert_eq!(stored_resumes(rig, reference), 0);
    runner.sweep().await;
    // The file's intake goes on by itself and can change the chat while recovery reads its host.
    // Recovery then leaves the chat to a later sweep.
    let mut tries = 1;
    while runner.recovery_ready(reference).is_err() {
        let status = runner.recovery_status();
        eprintln!("RECOVERY_LEFT_TO_A_LATER_SWEEP {tries}: {status}");
        assert!(tries < 300, "{status}");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        runner.sweep().await;
        tries += 1;
    }
    let resumed = stored_resumes(rig, reference);
    assert!(resumed >= 1, "resume after the sweep");
    assert!(tries > 1 || resumed == 1, "{resumed} resumes in one sweep");
    runner.background_recovery().await;
    runner.recovery_ready(reference).unwrap();
    assert_eq!(
        stored_resumes(rig, reference),
        resumed,
        "background recovery repeated the watcher's durable resume"
    );

    rig._watcher = runner.spawn_watcher();
    rig.runner = runner;
    rig.running = running;
}

/// A module stopped in the middle of a file intake goes on after its restart: the next
/// pass finds the file's first batches stored, checks the file again and takes the rest
/// in after the newest stored line. The history index it ends with is the one a server
/// intake of the same session, also restarted, holds, without publishing the history's
/// message lifecycle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_moved_rows_intake_stopped_midway_goes_on_after_a_restart() {
    const ID: &str = "ses_movedrowsresume";
    let (mut server, mut file) = tokio::join!(
        rig("moved-rows-resume-server"),
        rig("moved-rows-resume-file")
    );
    let (seed, template) = template(&server).await;
    let rows = history(&template, &seed, ID, 3 * BATCH / template.len() + 1);
    let folder = crate::tests::scratch::scratch("moved-rows-resume-project");
    import(&server, ID, &folder, &rows);
    import(&file, ID, &folder, &rows);
    let saved = served(&file, ID);
    assert!(saved.len() > 2 * BATCH);
    install(&file, ID, &saved);
    let (a, b) = (
        moved_binding(&server, ID, &folder),
        moved_binding(&file, ID, &folder),
    );
    let reference = b.session_ref().unwrap();
    STOP_AFTER.lock().unwrap().insert(reference.clone(), 1);
    adopt(&file, &b).await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
    while STOP_AFTER.lock().unwrap().contains_key(&reference) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the intake never stopped"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let stopped_at = file.runner.newest_stored_mid(&reference).unwrap();
    assert!(stopped_at.is_some(), "the first batch is stored");
    assert!(file.root.join(format!("moved-rows/{ID}.jsonl")).is_file());
    // The restarted module goes on with the history by itself, so its requests count from there.
    let recorder = recorded::session(ID);
    restart_after_early_sweep(&mut file, &reference).await;
    file.call(&b, "session.head", json!({})).await;
    taken_in(&file, &b, ID).await;
    let (lists, by_id) = listed_no_further_than_the_newest_page(&recorder, &saved);
    assert!(by_id <= SAMPLES + 1, "{:?}", recorder.reads_by_id());
    drop(recorder);
    assert!(file
        .root
        .join(format!("moved-rows/{ID}.jsonl.taken"))
        .is_file());

    adopt(&server, &a).await;
    taken_in(&server, &a, ID).await;
    server.restart().await;
    taken_in(&server, &a, ID).await;
    same_index(
        &index(&server, &reference, NOT_COMPARED),
        &index(&file, &reference, NOT_COMPARED),
    );
    eprintln!("MOVED_ROWS_RESUMED stopped_at={stopped_at:?} lists={lists} by_id={by_id}");
    server.running.shutdown().await;
    file.running.shutdown().await;
}
