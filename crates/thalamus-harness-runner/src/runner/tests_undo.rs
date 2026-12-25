//! An undo applied in place: the session's newest entries cut from the end of its
//! history line (`store::truncate`), after the cut is checked against the host
//! (`Runner::undo_in_place`). Copying the survivors to a new history line
//! (`Runner::keep_surviving_history`) is both the fallback and the reference for what
//! every reader sees afterwards.
use super::*;
use crate::runner::{Undo, UndoWitness};
use crate::sqlite_integer::read_u64;

/// A user message the in-memory host stores as given, as OpenCode 2 keeps one.
fn row(id: &str) -> Value {
    json!({"id": id, "type": "user", "time": {"created": 1_000_000}, "text": id})
}

fn key() -> String {
    owner().session_ref().unwrap()
}

/// A session that took a turn, then holds `seeds` messages a person wrote, then took two
/// more turns. Each turn's reply ran a tool.
struct History {
    f: Fixture,
    /// The runs of the three turns, oldest first.
    runs: Vec<String>,
}

const SENDS: [&str; 3] = ["first", "second", "third"];

async fn history(seeds: usize) -> History {
    let f = fixture();
    let mut runs = Vec::new();
    for (at, id) in SENDS.into_iter().enumerate() {
        let reply = f
            .call(&owner(), "session.send", send(id, id))
            .await
            .unwrap();
        runs.push(reply["run_id"].as_str().unwrap().to_owned());
        f.handover_finished(&key()).await;
        f.observe(&key()).await;
        f.host.answer_calling(
            &f.host.only(),
            &format!("{id} answer"),
            &format!("call_{id}"),
        );
        f.observe(&key()).await;
        if at == 0 {
            seed(&f, seeds);
        }
    }
    History { f, runs }
}

/// Store `n` messages a person wrote on the host, as the runner's intake would, without
/// a batch per message.
fn seed(f: &Fixture, n: usize) {
    let session = f.runner.session(&key()).unwrap().unwrap();
    let rows: Vec<Value> = (0..n).map(|at| row(&format!("seed-{at:06}"))).collect();
    let raws: Vec<String> = rows.iter().map(Value::to_string).collect();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&session.host.as_ref().unwrap().id.0)
        .unwrap()
        .rows
        .extend(rows);
    f.runner
        .store
        .write(&key(), |tx| {
            let inputs: Vec<_> = raws
                .iter()
                .map(|raw| store::window::WindowInput {
                    entry: store::transcript::NewEntry {
                        raw,
                        written_at: 1,
                        run_id: None,
                        delivered_as: None,
                        tag_rendered: false,
                    },
                    tags: &[],
                })
                .collect();
            tx.ingest_window(&session, &inputs, None)?;
            Ok(())
        })
        .unwrap();
}

/// The ids of the host's messages, oldest first.
fn listed(f: &Fixture) -> Vec<String> {
    f.host.session(|session| {
        session
            .rows
            .iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect()
    })
}

/// Remove the host's messages that `keep` (the ids it still lists, oldest first) leaves
/// out, in its order, as a person's undo on the host does.
fn undo_on_host(f: &Fixture, keep: &[String]) {
    let id = f.host.only();
    {
        let mut sessions = f.host.sessions.lock().unwrap();
        let rows = &mut sessions.get_mut(&id).unwrap().rows;
        let by_id: BTreeMap<String, Value> = rows
            .iter()
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row.clone()))
            .collect();
        *rows = keep.iter().map(|mid| by_id[mid].clone()).collect();
    }
}

/// The host's answers to an undo's checks, from the ids it lists (oldest first), as the
/// OpenCode 2 driver answers them from the server.
struct Witness {
    listed: Vec<String>,
    survivor: Option<String>,
    /// How many messages the host lists in a page.
    page: usize,
    /// Messages the host holds again since the walk, without listing them.
    back: Vec<String>,
}

#[async_trait::async_trait]
impl UndoWitness for Witness {
    async fn holds(&self, mid: &str) -> Result<bool, String> {
        Ok(self.listed.iter().chain(&self.back).any(|id| id == mid))
    }
    async fn listed_older(&self) -> Result<(Vec<String>, bool), String> {
        let at = self
            .survivor
            .as_ref()
            .and_then(|survivor| self.listed.iter().position(|id| id == survivor))
            .unwrap_or(0);
        let older: Vec<String> = self.listed[..at]
            .iter()
            .rev()
            .take(self.page)
            .cloned()
            .collect();
        let complete = older.len() == at;
        Ok((older, complete))
    }
}

/// The survivor the OpenCode 2 driver's walk finds: the first message the runner stored,
/// walking the host's messages newest first.
fn walk(f: &Fixture, listed: &[String]) -> Option<String> {
    listed
        .iter()
        .rev()
        .find(|id| f.runner.message_stored(&key(), id).unwrap())
        .cloned()
}

/// Undo on the host down to `keep`, then in the runner, the host listing `page` messages
/// a page.
async fn undo(f: &Fixture, keep: Vec<String>, page: usize) -> Undo {
    undo_on_host(f, &keep);
    let survivor = walk(f, &keep);
    let witness = Witness {
        listed: keep,
        survivor: survivor.clone(),
        page,
        back: Vec::new(),
    };
    f.runner
        .undo_in_place(&key(), survivor.as_deref(), &witness)
        .await
        .unwrap()
}

async fn ask(f: &Fixture, method: &str, params: Value) -> Value {
    match f.call(&owner(), method, params).await {
        Ok(answer) => answer,
        Err(refusal) => json!({"refused": refusal.code}),
    }
}

/// Every `session.history` page of `form`, newest first.
async fn history_pages(f: &Fixture, form: Option<&str>) -> Vec<Value> {
    let mut params = json!({"limit": 7});
    if let Some(form) = form {
        params["form"] = json!(form);
    }
    let mut pages = Vec::new();
    loop {
        let page = ask(f, "session.history", params.clone()).await;
        let older = page["older"].as_str().map(str::to_owned);
        pages.push(page);
        match older {
            Some(cursor) => params["cursor"] = json!(cursor),
            None => return pages,
        }
    }
}

/// What a reader of `h`'s session sees, by operation. Ids the runner draws at random (its
/// runs' ids, the session record's incarnation) are replaced by stand-ins, so two sessions
/// taken through the same history compare equal.
async fn seen(h: &History) -> BTreeMap<String, Value> {
    let (f, runs) = (&h.f, &h.runs);
    let mut seen = BTreeMap::new();
    seen.insert(
        "session.read".into(),
        ask(f, "session.read", json!({"limit": 200})).await,
    );
    seen.insert(
        "session.history".into(),
        json!(history_pages(f, None).await),
    );
    seen.insert(
        "session.history display".into(),
        json!(history_pages(f, Some("display")).await),
    );
    let head = f.runner.head(&owner(), &json!({})).await.unwrap();
    let incarnation = head["incarnation"].as_str().unwrap().to_owned();
    seen.insert("session.head".into(), head);
    for id in SENDS {
        seen.insert(
            format!("send.status {id}"),
            ask(f, "send.status", json!({"send_id": id})).await,
        );
    }
    for (at, run) in runs.iter().enumerate() {
        seen.insert(
            format!("run.status {at}"),
            ask(f, "run.status", json!({"run_id": run})).await,
        );
        seen.insert(
            format!("run.tool_calls {at}"),
            ask(f, "run.tool_calls", json!({"run_id": run})).await,
        );
    }
    let drawn: Vec<(String, String)> = runs
        .iter()
        .enumerate()
        .map(|(at, run)| (run.clone(), format!("run-{at}")))
        .chain([(incarnation, "incarnation".to_owned())])
        .collect();
    seen.into_iter()
        .map(|(op, answer)| {
            let mut text = answer.to_string();
            for (id, stand_in) in &drawn {
                text = text.replace(id.as_str(), stand_in);
            }
            (op, serde_json::from_str(&text).unwrap())
        })
        .collect()
}

/// The operations whose answers differ between `a` and `b`, with both answers.
fn differences(a: &BTreeMap<String, Value>, b: &BTreeMap<String, Value>) -> Vec<String> {
    a.iter()
        .filter(|(op, answer)| b.get(*op) != Some(answer))
        .map(|(op, answer)| format!("{op}:\n  in place: {answer}\n  copied:   {}", b[op]))
        .collect()
}

/// The entries an operation's answer in `seen` served, oldest first, each as its bytes.
fn entries(seen: &BTreeMap<String, Value>, op: &str) -> Vec<String> {
    let pages: Vec<&Value> = match seen[op].as_array() {
        // History pages, newest first.
        Some(pages) => pages.iter().rev().collect(),
        None => vec![&seen[op]],
    };
    pages
        .into_iter()
        .flat_map(|page| page["messages"].as_array().unwrap().iter())
        .map(Value::to_string)
        .collect()
}

/// `entry` without its run stamp's `final` mark, which says whether it is the last entry
/// its run holds.
fn unstamped(entry: &str) -> Value {
    let mut value: Value = serde_json::from_str(entry).unwrap();
    if let Some(run) = value.get_mut("run").and_then(Value::as_object_mut) {
        run.remove("final");
    }
    value
}

/// The newest `n` entries' ordinals and ids, oldest first.
fn tail(f: &Fixture, n: usize) -> Vec<(u64, String)> {
    let session = f.runner.session(&key()).unwrap().unwrap();
    let entries = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.full_entry_index(&session.lineage))
        .unwrap()
        .entries;
    entries[entries.len() - n..]
        .iter()
        .map(|entry| (entry.ordinal, entry.mid.clone()))
        .collect()
}

/// Cutting the newest entries in place leaves every reader seeing what copying the
/// survivors to a new history line does: `session.read`, `session.history` in both forms,
/// the head, every send's and run's status and every run's calls, and the number the next
/// message takes. The undo here cuts through the middle turn's run, so that run's facts
/// are recounted from what it keeps. The only difference allowed is the history line's
/// id, which no answer names.
#[tokio::test]
async fn an_undo_cut_in_place_reads_as_the_copy_to_a_new_line_does() {
    let h = history(10).await;
    // The same session again, its survivors kept by the copy.
    let copied = history(10).await;
    let all = listed(&h.f);
    assert_eq!(all, listed(&copied.f));
    // The second turn's reply and the whole third turn go.
    let keep: Vec<String> = all[..all.len() - 3].to_vec();
    let before = seen(&h).await;
    assert!(differences(&before, &seen(&copied).await).is_empty());
    let line_before = h.f.runner.session(&key()).unwrap().unwrap().lineage;
    assert_eq!(undo(&h.f, keep.clone(), 100).await, Undo::Cut);
    undo_on_host(&copied.f, &keep);
    copied
        .f
        .runner
        .keep_surviving_prefix(&key(), keep.len())
        .await
        .unwrap();
    let (in_place, copy) = (seen(&h).await, seen(&copied).await);
    let differ = differences(&in_place, &copy);
    assert!(differ.is_empty(), "{}", differ.join("\n"));
    // The surviving entries read as they did before the undo, byte for byte, but for one
    // stamp: the second turn's prompt is now the last entry its run keeps, so it is
    // stamped as the run's final entry, as the copy stamps it too.
    for op in ["session.read", "session.history", "session.history display"] {
        let (was, now) = (entries(&before, op), entries(&in_place, op));
        assert_eq!(now.len(), keep.len(), "{op}");
        let changed: Vec<usize> = (0..keep.len()).filter(|&at| was[at] != now[at]).collect();
        let shown: Vec<String> = changed
            .iter()
            .map(|&at| format!("{at}:\n  was {}\n  now {}", was[at], now[at]))
            .collect();
        let restamped = changed
            .iter()
            .all(|&at| at == keep.len() - 1 && unstamped(&was[at]) == unstamped(&now[at]));
        assert!(restamped, "{op}: {}", shown.join("\n"));
    }
    assert_eq!(
        in_place["session.head"]["history_version"],
        before["session.head"]["history_version"].as_u64().unwrap() + 1
    );
    // Session usage is spend: an undo never lowers it (llm-runner §4.3).
    assert!(before["session.head"]["usage"]["steps"].as_u64().unwrap() > 0);
    assert_eq!(
        in_place["session.head"]["usage"],
        before["session.head"]["usage"]
    );
    let line = |f: &Fixture| f.runner.session(&key()).unwrap().unwrap().lineage;
    assert_eq!(
        line(&h.f),
        line_before,
        "the cut stays on the session's line"
    );
    assert_ne!(line(&copied.f), line_before, "the copy moves to a new line");
    // The next message takes the first removed number in both.
    for f in [&h.f, &copied.f] {
        f.host.push(row("after-undo"));
        f.observe(&key()).await;
    }
    assert_eq!(tail(&h.f, 1), tail(&copied.f, 1));
    assert_eq!(
        tail(&h.f, 1),
        vec![(keep.len() as u64 + 1, "after-undo".to_owned())]
    );
    let differ = differences(&seen(&h).await, &seen(&copied).await);
    assert!(
        differ.is_empty(),
        "after the next message:\n{}",
        differ.join("\n")
    );
}

/// After a cut the removed entries' numbers and ids are unknown, and every cursor and
/// subscription position from before it is refused, as llm-runner requires once a revert
/// raised `history_version` (§4.5; §4.6 for `unknown_ordinal`; §7 for `cursor_expired`).
/// A new message then takes the first removed number, which §4.2 allows once the version
/// has risen.
#[tokio::test]
async fn a_cut_forgets_the_removed_numbers_and_expires_what_pointed_past_them() {
    let h = history(4).await;
    let f = &h.f;
    let all = listed(f);
    let keep: Vec<String> = all[..all.len() - 2].to_vec();
    let removed = tail(f, 2);
    let version = f.runner.head(&owner(), &json!({})).await.unwrap()["history_version"]
        .as_u64()
        .unwrap();
    let page = ask(f, "session.history", json!({"limit": 1})).await;
    let cursor = page["older"].as_str().unwrap().to_owned();
    let mut open = f
        .runner
        .subscribe(&owner(), &json!({"from": "start"}))
        .await
        .unwrap();
    let frames = f.runner.poll(&mut open).unwrap();
    let position = frames
        .iter()
        .rev()
        .find_map(|frame| frame.get("cursor").cloned())
        .expect("a durable event before the undo");
    assert_eq!(undo(f, keep.clone(), 100).await, Undo::Cut);

    let head = f.runner.head(&owner(), &json!({})).await.unwrap();
    assert_eq!(head["history_version"], version + 1);
    for (ordinal, mid) in &removed {
        assert!(!f.runner.message_stored(&key(), mid).unwrap(), "{mid}");
        let refused = ask(f, "session.history", json!({"from_ordinal": ordinal})).await;
        assert_eq!(refused["refused"], "unknown_ordinal", "{ordinal}");
        let refused = ask(f, "session.history", json!({"from_mid": mid})).await;
        assert_eq!(refused["refused"], "unknown_mid", "{mid}");
    }
    let refused = ask(f, "session.history", json!({"cursor": cursor})).await;
    assert_eq!(refused["refused"], "cursor_expired");
    let gap = f.runner.poll(&mut open).unwrap();
    assert_eq!(gap[0]["event"]["type"], "display_gap", "{gap:?}");
    let refused = f
        .runner
        .subscribe(&owner(), &json!({"from": position}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "cursor_expired");
    let mut fresh = f
        .runner
        .subscribe(&owner(), &json!({"from": "start"}))
        .await
        .unwrap();
    let frames = f.runner.poll(&mut fresh).unwrap();
    assert_eq!(frames[0]["runner_event"], "lineage_changed", "{frames:?}");
    assert!(frames.iter().all(|frame| removed
        .iter()
        .all(|(_, mid)| frame["event"]["mid"] != json!(mid))));

    f.host.push(row("after-undo"));
    f.observe(&key()).await;
    assert_eq!(tail(f, 1), vec![(removed[0].0, "after-undo".to_owned())]);
    assert_eq!(
        f.runner.head(&owner(), &json!({})).await.unwrap()["history_version"],
        version + 1,
        "an append after the cut is no rewrite"
    );
}

/// Copying the survivors to a new history line forgets the removed entries' numbers, as
/// the cut in place does: the lifetime index keeps no row for a removed message, so the
/// runner no longer reports it stored, and a host sending it again would have it stored
/// as a new entry. The survivors keep their numbers.
#[tokio::test]
async fn a_copy_to_a_new_line_forgets_the_removed_numbers_as_a_cut_does() {
    let h = history(4).await;
    let f = &h.f;
    let all = listed(f);
    let keep: Vec<String> = all[..all.len() - 2].to_vec();
    let removed = tail(f, 2);
    let kept = tail(f, 3).remove(0);
    let line_before = f.runner.session(&key()).unwrap().unwrap().lineage;
    undo_on_host(f, &keep);
    f.runner
        .keep_surviving_prefix(&key(), keep.len())
        .await
        .unwrap();
    assert_ne!(
        f.runner.session(&key()).unwrap().unwrap().lineage,
        line_before,
        "the copy moves to a new line"
    );
    for (_, mid) in &removed {
        assert!(!f.runner.message_stored(&key(), mid).unwrap(), "{mid}");
        assert_eq!(
            count(f, "harness_runner_message_index", "mid", mid),
            0,
            "{mid}"
        );
    }
    let (ordinal, mid) = kept;
    let indexed = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.message_assignment(&mid))
        .unwrap()
        .map(|assigned| assigned.ordinal);
    assert_eq!(indexed, Some(ordinal), "a survivor keeps its number");
    assert_eq!(tail(f, 1), vec![(ordinal, mid)]);
}

/// The OpenCode 2 server can list a delivered prompt after its reply, while the runner
/// stored the prompt first. When a person then undoes from that prompt, the first stored
/// message a walk of the server meets is the reply, but the prompt numbered before it is
/// gone too: cutting after the reply would keep it. The check finds the prompt missing
/// from the server's page and leaves the history to the copy.
#[tokio::test]
async fn an_undo_from_a_prompt_listed_after_its_reply_is_left_to_the_copy() {
    let h = history(6).await;
    let f = &h.f;
    let mut server = listed(f);
    let n = server.len();
    // The runner's tail: the second prompt and reply, the third prompt and reply.
    server.swap(n - 4, n - 3);
    // Undo from the second prompt, in the server's order.
    let keep: Vec<String> = server[..n - 3].to_vec();
    let version = f.runner.session(&key()).unwrap().unwrap().history_version;
    let end = tail(f, 1);
    assert_eq!(
        undo(f, keep, 100).await,
        Undo::Copy("stored_message_missing_before_cut")
    );
    assert_eq!(
        f.runner.session(&key()).unwrap().unwrap().history_version,
        version
    );
    assert_eq!(tail(f, 1), end, "nothing was cut");
}

/// The same disorder, with the undo removing only the third turn: the walk meets the
/// second prompt first, but the second reply, numbered after it and still on the server,
/// is on the server's page, so the cut keeps it and is a clean cut of the line's end.
#[tokio::test]
async fn an_undo_after_a_prompt_listed_after_its_reply_is_cut_in_place() {
    let h = history(6).await;
    let f = &h.f;
    let mut server = listed(f);
    let n = server.len();
    let reply = server[n - 3].clone();
    server.swap(n - 4, n - 3);
    let keep: Vec<String> = server[..n - 2].to_vec();
    assert_eq!(walk(f, &keep).as_deref(), Some(server[n - 3].as_str()));
    assert_eq!(undo(f, keep.clone(), 100).await, Undo::Cut);
    assert_eq!(tail(f, 1)[0].1, reply);
    assert_eq!(tail(f, 1)[0].0, keep.len() as u64);
}

/// A message the host holds again since the walk, numbered after the cut, stops it.
#[tokio::test]
async fn an_undo_whose_removed_message_is_back_on_the_host_is_left_to_the_copy() {
    let h = history(2).await;
    let f = &h.f;
    let all = listed(f);
    let keep: Vec<String> = all[..all.len() - 2].to_vec();
    undo_on_host(f, &keep);
    let survivor = walk(f, &keep);
    let witness = Witness {
        listed: keep,
        survivor: survivor.clone(),
        page: 100,
        back: vec![all[all.len() - 1].clone()],
    };
    assert_eq!(
        f.runner
            .undo_in_place(&key(), survivor.as_deref(), &witness)
            .await
            .unwrap(),
        Undo::Copy("kept_message_after_cut")
    );
}

/// When the server's page just older than the survivor lists a stored message numbered
/// far below its neighbours, the disorder reaches past the page: the check can't say
/// whether a message numbered between them is gone, and leaves the history to the copy.
#[tokio::test]
async fn a_disorder_reaching_past_the_listed_page_is_left_to_the_copy() {
    let h = history(20).await;
    let f = &h.f;
    let mut server = listed(f);
    let n = server.len();
    // The first prompt is listed just before the third turn.
    let first = server.remove(0);
    server.insert(n - 3, first);
    let keep: Vec<String> = server[..n - 2].to_vec();
    assert_eq!(
        undo(f, keep, 5).await,
        Undo::Copy("stored_message_missing_before_cut")
    );
}

/// Counts of the session's rows in `table` that name `mid` in `column`.
fn count(f: &Fixture, table: &str, column: &str, mid: &str) -> i64 {
    f.store
        .with_read(|conn| {
            conn.query_row(
                &format!("SELECT COUNT(*) FROM {table} WHERE session_ref=?1 AND {column}=?2"),
                rusqlite::params![key(), mid],
                |r| r.get(0),
            )
        })
        .unwrap()
}

/// What the store keeps only about an entry goes with it, in the cut's transaction, and
/// the line's catalog then describes the entries that remain. What a kept entry owns
/// stays, and so does which run each message belongs to. The store then opens as an
/// ordinary shorter history: a restarted runner passes the store's open-time checks
/// and serves the kept messages. The cut adds no store or ledger migration, so an older
/// build reading the same store runs those same checks on the same schema.
#[tokio::test]
async fn a_cut_removes_what_only_the_removed_entries_own_and_moves_the_catalog_back() {
    let mut h = history(3).await;
    let session = h.f.runner.session(&key()).unwrap().unwrap();
    let lineage = session.lineage.clone();
    let all = listed(&h.f);
    // The second turn's reply and the whole third turn go; the second prompt stays.
    let keep: Vec<String> = all[..all.len() - 3].to_vec();
    let (gone, kept) = (all[all.len() - 1].clone(), keep[keep.len() - 1].clone());
    let third_prompt = all[all.len() - 2].clone();
    let owners = count(&h.f, "harness_runner_mid_owner", "mid", &third_prompt);
    // The side state an entry can own, for a removed entry and a kept one.
    let tables: [(&str, &str, &str); 10] = [
        ("INSERT INTO harness_runner_crash_edit(session_ref,native_mid,part_key,transition_id,content_digest,native_position) VALUES (?1,?2,'part','t',NULL,0)", "harness_runner_crash_edit", "native_mid"),
        ("INSERT INTO harness_runner_live_call(session_ref,run_id,native_mid,position,tool_call_id,record) SELECT ?1,run_id,?2,0,'call','{}' FROM harness_runner_run WHERE session_ref=?1 ORDER BY seq LIMIT 1", "harness_runner_live_call", "native_mid"),
        ("INSERT OR IGNORE INTO harness_runner_native_pending(session_ref,mid) VALUES (?1,?2)", "harness_runner_native_pending", "mid"),
        ("INSERT OR REPLACE INTO harness_runner_model_digest(session_ref,mid,digest) VALUES (?1,?2,'d')", "harness_runner_model_digest", "mid"),
        ("INSERT INTO harness_runner_output_ref_set(session_ref,set_id,mid,call_key,descriptor,records) VALUES (?1,'set-'||?2,?2,'call','{}','[]')", "harness_runner_output_ref_set", "mid"),
        ("INSERT OR REPLACE INTO harness_runner_output_ref_request(session_ref,mid,request) VALUES (?1,?2,'{}')", "harness_runner_output_ref_request", "mid"),
        ("INSERT INTO harness_runner_call_dispatch(session_ref,call_key,module_id,schema_pin) VALUES (?1,?2||'/call','aft','pin')", "harness_runner_call_dispatch", "substr(call_key,1,length(call_key)-5)"),
        ("INSERT INTO harness_runner_landing_intent(session_ref,send_id,record) VALUES (?1,'land-'||?2,json_object('landing',json_object('mid',?2)))", "harness_runner_landing_intent", "json_extract(record,'$.landing.mid')"),
        ("INSERT INTO harness_runner_media(session_ref,lineage,sha256,mid,path,mime,size) VALUES (?1,?3,printf('%064d',7),?2,'$.parts[0]','image/png',1)", "harness_runner_media", "mid"),
        ("INSERT OR IGNORE INTO harness_runner_window_tag(session_ref,lineage,mid,part_id,n) VALUES (?1,?3,?2,'part',7)", "harness_runner_window_tag", "mid"),
    ];
    h.f.store
        .with_conn(|conn| {
            for mid in [&gone, &kept] {
                for (sql, _, _) in &tables {
                    let params: Vec<String> = vec![key(), mid.clone(), lineage.clone()];
                    let needed = if sql.contains("?3") { 3 } else { 2 };
                    conn.execute(sql, rusqlite::params_from_iter(&params[..needed]))?;
                }
            }
            // An indexed image is named by its entry's descriptor record, except in an
            // entry stored before those records existed.
            let image = json!([{"pointer": "/parts/0", "required": true, "reference": {
                "type": "media_ref", "kind": "image", "mime": "image/png", "byte_size": 1,
                "sha256": format!("{:064}", 7)}}]);
            for mid in [&gone, &kept] {
                assert_eq!(
                    conn.execute(
                        "UPDATE harness_runner_entry_media SET payloads=?4 WHERE session_ref=?1 AND lineage=?2
                         AND ordinal=(SELECT ordinal FROM harness_runner_entry
                                      WHERE session_ref=?1 AND lineage=?2 AND mid=?3)",
                        rusqlite::params![key(), lineage, mid, image.to_string()],
                    )?,
                    1
                );
            }
            conn.execute(
                "DELETE FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2
                 AND ordinal=(SELECT ordinal FROM harness_runner_entry
                              WHERE session_ref=?1 AND lineage=?2 AND mid=?3)",
                rusqlite::params![key(), lineage, third_prompt],
            )?;
            conn.execute(
                "INSERT INTO harness_runner_media VALUES (?1,?2,'unrecorded',?3,'$','image/png',1)",
                rusqlite::params![key(), lineage, third_prompt],
            )?;
            Ok(())
        })
        .unwrap();
    let mut record = session.clone();
    record.tool_result_step = Some(gone.clone());
    h.f.runner
        .store
        .write(&key(), |tx| tx.put_session(&record, 1_000_000))
        .unwrap();
    assert!(count(&h.f, "harness_runner_entry_part", "mid", &gone) > 0);

    assert_eq!(undo(&h.f, keep.clone(), 100).await, Undo::Cut);
    for (_, table, column) in &tables {
        assert_eq!(
            count(&h.f, table, column, &gone),
            0,
            "{table} of a removed entry"
        );
        assert!(
            count(&h.f, table, column, &kept) >= 1,
            "{table} of a kept entry"
        );
    }
    assert_eq!(count(&h.f, "harness_runner_media", "mid", &third_prompt), 0);
    // An OpenCode 2 prompt keeps its text in the message itself, so it has no part rows:
    // the kept entry whose parts must stay is the first turn's reply.
    let kept_reply = all[1].clone();
    for (table, column, kept) in [
        ("harness_runner_entry", "mid", &kept),
        ("harness_runner_entry", "mid", &kept_reply),
        ("harness_runner_entry_part", "mid", &kept_reply),
        ("harness_runner_message_index", "mid", &kept),
        ("harness_runner_message_index", "mid", &kept_reply),
    ] {
        assert_eq!(
            count(&h.f, table, column, &gone),
            0,
            "{table} of a removed entry"
        );
        assert!(
            count(&h.f, table, column, kept) > 0,
            "{table} of a kept entry"
        );
    }
    assert_eq!(
        count(&h.f, "harness_runner_mid_owner", "mid", &third_prompt),
        owners
    );
    let session = h.f.runner.session(&key()).unwrap().unwrap();
    assert_eq!(session.lineage, lineage);
    assert_eq!(session.tool_result_step, None);
    let end = keep.len() as u64 + 1;
    let physical: (u64, u64) = h
        .f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT COUNT(*), MAX(ordinal) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2",
                rusqlite::params![key(), lineage],
                |r| Ok((read_u64(r, 0)?, read_u64(r, 1)?)),
            )
        })
        .unwrap();
    let (catalog, rows, second, third) =
        h.f.runner
            .store
            .snapshot(&key(), |tx| {
                Ok((
                    tx.entry_catalog(&lineage)?,
                    tx.window_len(&lineage)?,
                    tx.run_facts(&lineage, &h.runs[1])?,
                    tx.run_facts(&lineage, &h.runs[2])?,
                ))
            })
            .unwrap();
    assert_eq!((catalog.end, physical), (end, (end - 1, end - 1)));
    assert_eq!(rows, end - 1);
    assert_eq!(catalog.host_count, end - 1);
    assert_eq!(catalog.last_mid.as_deref(), Some(kept.as_str()));
    assert_eq!(
        catalog.last_assistant_ordinal,
        Some(2),
        "the first turn's reply"
    );
    assert_eq!(
        catalog.latest_attributed_run.as_deref(),
        Some(h.runs[1].as_str())
    );
    assert_eq!(catalog.projection_through, Some(end));
    let second = second.expect("the second run keeps its prompt");
    assert_eq!(
        (second.start, second.last_entry, second.final_assistant),
        (Some(end - 1), Some(end - 1), None)
    );
    assert_eq!(third, None, "the third run kept nothing");

    h.f.restart();
    let read = ask(&h.f, "session.read", json!({"limit": 200})).await;
    assert_eq!(
        read["messages"].as_array().unwrap().len(),
        keep.len(),
        "{read}"
    );
}

/// Messages the test host lists in a page, as the OpenCode 2 server's pages hold about
/// that many: the cut's check reads one page just older than the survivor.
const PAGE: u64 = 100;

/// The cut's work for an undo of the newest `removed` entries of a history that took a
/// turn, then holds `seeds` messages a person wrote, then took two more turns: rows read
/// and written, SQLite's steps, and how long the whole undo took.
async fn cut_cost(seeds: usize, removed: usize) -> (store::truncate::CutCost, std::time::Duration) {
    let h = history(seeds).await;
    let all = listed(&h.f);
    let keep: Vec<String> = all[..all.len() - removed].to_vec();
    store::truncate::take_cut_cost();
    store::entries::take_visits();
    let started = std::time::Instant::now();
    assert_eq!(undo(&h.f, keep, PAGE as usize).await, Undo::Cut);
    let elapsed = started.elapsed();
    let (cost, visits) = (
        store::truncate::take_cut_cost(),
        store::entries::take_visits(),
    );
    eprintln!(
        "UNDO_COST in place: entries={} removed={removed} {cost:?} bodies_read={} entries_written={} undo={elapsed:?}",
        all.len(),
        visits.body_rows,
        visits.written_rows
    );
    // No message body is read or written.
    assert_eq!(
        (visits.body_rows, visits.written_rows),
        (0, 0),
        "{visits:?}"
    );
    (cost, elapsed)
}

/// Undoing the newest entries of a 1,000-entry and a 20,000-entry history costs the same:
/// the rows read and written, and SQLite's steps, follow what is removed and the page of
/// the host's messages the cut is checked against, never the history. Removing ten times
/// as many entries costs about ten times as many writes. The store's single writer is held
/// only for the cut itself. Copying the survivors of the 20,000-entry history to a new
/// line, as the runner did before, is measured beside it.
#[tokio::test]
async fn an_undo_costs_what_it_removes_not_the_history() {
    let (small, _) = cut_cost(1_000, 4).await;
    let (large, _) = cut_cost(20_000, 4).await;
    let (more, _) = cut_cost(20_000, 40).await;
    assert_eq!(
        (small.rows_read, small.rows_written),
        (large.rows_read, large.rows_written),
        "{small:?} {large:?}"
    );
    assert!(
        large.vm_steps <= small.vm_steps + small.vm_steps / 10,
        "{small:?} {large:?}"
    );
    for (cost, removed) in [(large, 4), (more, 40)] {
        // The check reads the page's stored messages and the host entries they span, and
        // each removed entry is read a few times; each removed entry writes a handful of
        // rows (its entry, parts, number, descriptors), plus the catalog's.
        assert!(cost.rows_read <= 2 * PAGE + 8 * removed + 16, "{cost:?}");
        assert!(cost.rows_written <= 8 * removed + 16, "{cost:?}");
    }
    assert!(
        more.rows_written >= 5 * large.rows_written,
        "{large:?} {more:?}"
    );

    // The writer's hold: the cut's write transaction alone, and the copy's.
    let h = history(20_000).await;
    let session = h.f.runner.session(&key()).unwrap().unwrap();
    let end =
        h.f.runner
            .store
            .snapshot(&key(), |tx| Ok(tx.entry_catalog(&session.lineage)?.end))
            .unwrap();
    let cut = store::truncate::LineCut {
        lineage: session.lineage.clone(),
        end,
        keep_end: end - 4,
    };
    let started = std::time::Instant::now();
    let outcome =
        h.f.runner
            .store
            .write(&key(), |tx| tx.truncate_line(&cut, 1_000_000))
            .unwrap();
    let held = started.elapsed();
    assert!(matches!(outcome, store::truncate::CutOutcome::Cut(_)));
    let copied = history(20_000).await;
    let all = listed(&copied.f);
    undo_on_host(&copied.f, &all[..all.len() - 4]);
    store::entries::take_visits();
    let started = std::time::Instant::now();
    copied
        .f
        .runner
        .keep_surviving_prefix(&key(), all.len() - 4)
        .await
        .unwrap();
    let copy = started.elapsed();
    let visits = store::entries::take_visits();
    eprintln!(
        "UNDO_COST writer hold: entries={} removed=4 in_place={held:?} copy={copy:?} (the copy read {} bodies and wrote {} entries)",
        all.len(),
        visits.body_rows,
        visits.written_rows
    );
}
