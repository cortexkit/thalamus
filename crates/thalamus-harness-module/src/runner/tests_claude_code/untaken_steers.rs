//! Steers Claude Code still held queued when their run's turn was stopped, played through
//! the module's host. Claude Code 2.1.318 doesn't drop them: it takes everything it held
//! queued into its next turn together, writing one user row (their texts joined) under the
//! uuid of the newest, right after one `queue-operation` `dequeue` row per message, and
//! reports each message `started` (`command_lifecycle`, by uuid) between the stopped
//! turn's `result` and the new turn's `system/init`. Those uuid-keyed events place every
//! message on that row; a process that exits first leaves a steer it never took in
//! `outcome_unknown`.
use super::live::played;
use super::*;
use serde_json::json;
use thalamus_harness::ledger::ReceiptState;

impl Rig {
    /// Send `body` (`prompt` set), and answer the stdin uuid its delivery went under, once
    /// the runner handed it to the host (an ordered steer goes at a later pass).
    pub(super) async fn handed(&self, body: Value) -> String {
        let text = body["prompt"].as_str().unwrap().to_owned();
        let reply = self.call("session.send", body).await;
        assert!(reply.get("code").is_none(), "{reply}");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let receipts = self
                ._f
                .ledger
                .lock()
                .unwrap()
                .session_receipts(&self.handle)
                .unwrap();
            let handed = receipts
                .iter()
                .find(|receipt| {
                    receipt.request.text == text && receipt.state != ReceiptState::Accepted
                })
                .map(|receipt| {
                    crate::claude_code::host::delivery_uuid(&receipt.request.delivery_id)
                })
                .filter(|uuid| self.host.played_got(&self.key, uuid));
            if let Some(uuid) = handed {
                return uuid;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{text:?} was never handed over"
            );
            self.call("session.head", json!({})).await;
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// The receipt state of the delivery that went under stdin uuid `uuid`.
    fn receipt_state(&self, uuid: &str) -> ReceiptState {
        self._f
            .ledger
            .lock()
            .unwrap()
            .session_receipts(&self.handle)
            .unwrap()
            .into_iter()
            .find(|receipt| {
                crate::claude_code::host::delivery_uuid(&receipt.request.delivery_id) == uuid
            })
            .unwrap_or_else(|| panic!("no receipt for {uuid}"))
            .state
    }

    /// `send_status` of `send_id`, once it names a run and holds a final delivery result.
    pub(super) async fn settled_send(&self, send_id: &str) -> Value {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            self.catch_up().await;
            let status = self
                .call("session.send_status", json!({"send_id": send_id}))
                .await;
            let delivered = status["delivered"]["as"].as_str().unwrap_or_default();
            if !status["run_id"].is_null() && !delivered.is_empty() && delivered != "pending" {
                return status;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{send_id} never settled: {status}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// `run.status` of `run`, once it ended.
    pub(super) async fn ended_run(&self, run: &Value) -> Value {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            self.catch_up().await;
            let status = self.call("run.status", json!({"run_id": run})).await;
            if !matches!(status["state"].as_str(), Some("active" | "pending")) {
                return status;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{run} never ended: {status}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// The session's runs, as stored.
    fn runs(&self) -> Vec<RunRecord> {
        self.runner
            .store
            .read(&self.reference(), |tx| tx.runs::<RunRecord>())
            .unwrap()
    }
}

/// The played process stopped its running turn (Claude Code's interrupt). The marker row
/// Claude Code leaves for the stop is left out: what follows doesn't depend on it.
pub(super) fn stopped(rig: &Rig) {
    rig.stdout(
        json!({"type": "result", "subtype": "error_during_execution",
        "is_error": true, "terminal_reason": "aborted_streaming"}),
    );
}

/// The played process took `members` (stdin uuids, oldest first, with their `texts`) into
/// one turn, as Claude Code 2.1.318 does with what it held queued: each `started`, one
/// `init`, `dequeues` dequeue rows, one user row under the newest uuid holding every text,
/// one request `id` after `before`, its answer `mid`, and the turn's end.
fn taken_together(
    rig: &Rig,
    members: &[&str],
    texts: &[&str],
    dequeues: usize,
    before: &[&Value],
    id: &str,
    mid: &str,
) -> Value {
    for uuid in members {
        rig.stdout(json!({"type": "command_lifecycle", "state": "started", "command_uuid": uuid}));
    }
    rig.stdout(json!({"type": "system", "subtype": "init"}));
    let merged = json!({"role": "user", "content": texts.join("\n")});
    let mut lines =
        vec![json!({"type": "queue-operation", "operation": "dequeue"}).to_string(); dequeues];
    lines.push(
        json!({"type": "user", "uuid": members.last().unwrap(), "message": merged}).to_string(),
    );
    let mut sent: Vec<&Value> = before.to_vec();
    sent.push(&merged);
    lines.push(request(id, None, 0, &sent));
    let mut answer: Value = serde_json::from_str(&facts_row(
        mid,
        json!([{"type": "text", "text": "answered"}]),
        5,
        "end_turn",
        10,
        2,
    ))
    .unwrap();
    answer["requestRef"] = json!(id);
    lines.push(answer.to_string());
    rig.append(&lines);
    rig.stdout(
        json!({"type": "result", "subtype": "success", "is_error": false,
        "terminal_reason": "completed"}),
    );
    for uuid in members {
        rig.stdout(
            json!({"type": "command_lifecycle", "state": "completed", "command_uuid": uuid}),
        );
    }
    merged
}

/// The owner's run of `text`, started and with its first request journalled.
async fn running(rig: &Rig, text: &str, send_id: &str) -> (Value, Value) {
    let prompt = says("user", text);
    let uuid = rig.send(text, send_id).await;
    rig.took(&uuid, &prompt, &format!("{send_id}-request"));
    let status = rig.settled_send(send_id).await;
    assert_eq!(status["delivered"]["as"], "turn", "{status}");
    (prompt, status["run_id"].clone())
}

/// An interrupting send while a steer of the running run waits: Claude Code takes both
/// into the turn after the stop, as one row under the interrupting send's uuid. The
/// stopped run ends with neither; the interrupting send starts its run on that row, and
/// the steer joins that run there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupting_send_takes_the_waiting_steer_into_its_run() {
    let rig = played("cc-untaken-interrupting").await;
    let (prompt, stopped_run) = running(&rig, "the stopped words", "first").await;
    let steer = rig
        .handed(json!({"prompt": "the waiting steer", "send_id": "steer", "delivery": "steer"}))
        .await;
    let interrupting = rig
        .handed(
            json!({"prompt": "the interrupting words", "send_id": "interrupting",
            "delivery": "interrupt"}),
        )
        .await;
    stopped(&rig);
    taken_together(
        &rig,
        &[&steer, &interrupting],
        &["the waiting steer", "the interrupting words"],
        2,
        &[&prompt],
        "merged-request",
        "msg_merged",
    );
    let stopped_status = rig.ended_run(&stopped_run).await;
    // An interrupting send cancels the run it stops, as on every host.
    assert_eq!(stopped_status["state"], "cancelled", "{stopped_status}");
    assert_eq!(
        stopped_status["undelivered_steers"],
        json!([]),
        "{stopped_status}"
    );
    let started = rig.settled_send("interrupting").await;
    assert_eq!(started["delivered"]["as"], "turn", "{started}");
    let run = started["run_id"].clone();
    assert_ne!(run, stopped_run);
    let joined = rig.settled_send("steer").await;
    assert_eq!(joined["delivered"]["as"], "step", "{joined}");
    assert_eq!(joined["run_id"], run, "{joined}");
    let ended = rig.ended_run(&run).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let runs = rig.runs();
    let stopped_record = runs
        .iter()
        .find(|r| json!(r.run_id) == stopped_run)
        .unwrap();
    assert!(stopped_record.steers.is_empty(), "{runs:?}");
    let record = runs.iter().find(|r| json!(r.run_id) == run).unwrap();
    assert_eq!(record.steers.len(), 1, "{runs:?}");
    assert!(record.steers[0].contains("steer"), "{runs:?}");
    // Both landed on the one row that holds them.
    assert_eq!(
        joined["delivered"]["ref"],
        json!(record.start_message),
        "{runs:?}"
    );
}

/// Two steers waiting when their run is cancelled: Claude Code takes both into the turn
/// after the stop, as one row under the newer one's uuid. The cancelled run ends without
/// them; the first starts a run on that row and the second joins it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_steers_waiting_at_a_stop_are_one_new_run() {
    let rig = played("cc-untaken-two-at-stop").await;
    let (prompt, stopped_run) = running(&rig, "the cancelled words", "first").await;
    let one = rig
        .handed(
            json!({"prompt": "steer one", "send_id": "one", "delivery": ["steer", "idle_start"]}),
        )
        .await;
    let two = rig
        .handed(json!({"prompt": "steer two", "send_id": "two", "delivery": "steer"}))
        .await;
    assert_eq!(
        rig.call("run.cancel", json!({"run_id": stopped_run})).await,
        "ack"
    );
    stopped(&rig);
    taken_together(
        &rig,
        &[&one, &two],
        &["steer one", "steer two"],
        2,
        &[&prompt],
        "merged-request",
        "msg_merged",
    );
    let stopped_status = rig.ended_run(&stopped_run).await;
    assert_eq!(stopped_status["state"], "cancelled", "{stopped_status}");
    assert_eq!(
        stopped_status["undelivered_steers"],
        json!([]),
        "{stopped_status}"
    );
    let first = rig.settled_send("one").await;
    assert_eq!(first["delivered"]["as"], "turn", "{first}");
    let run = first["run_id"].clone();
    assert_ne!(run, stopped_run);
    let second = rig.settled_send("two").await;
    assert_eq!(second["delivered"]["as"], "step", "{second}");
    assert_eq!(second["run_id"], run, "{second}");
    let ended = rig.ended_run(&run).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let runs = rig.runs();
    let stopped_record = runs
        .iter()
        .find(|r| json!(r.run_id) == stopped_run)
        .unwrap();
    assert!(stopped_record.steers.is_empty(), "{runs:?}");
    let record = runs.iter().find(|r| json!(r.run_id) == run).unwrap();
    assert!(record.send_id.contains("one"), "{runs:?}");
    assert_eq!(record.steers.len(), 1, "{runs:?}");
    assert!(record.steers[0].contains("two"), "{runs:?}");
    // Both landed on the one row that holds them.
    assert_eq!(
        second["delivered"]["ref"],
        json!(record.start_message),
        "{runs:?}"
    );
}

/// Two steers waiting when their run's turn ends on its own: Claude Code takes both into
/// one more turn, one row under the newer one's uuid. Both land there, in the same run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_steers_waiting_at_a_turns_end_land_on_their_one_row() {
    let rig = played("cc-untaken-two-at-end").await;
    let (prompt, run) = running(&rig, "the steered words", "first").await;
    let one = rig
        .handed(
            json!({"prompt": "steer one", "send_id": "one", "delivery": ["steer", "idle_start"]}),
        )
        .await;
    let two = rig
        .handed(json!({"prompt": "steer two", "send_id": "two", "delivery": "steer"}))
        .await;
    let first_answer = says("assistant", "first answer");
    let mut answer: Value = serde_json::from_str(&facts_row(
        "msg_first",
        first_answer["content"].clone(),
        3,
        "end_turn",
        10,
        2,
    ))
    .unwrap();
    answer["requestRef"] = json!("first-request");
    rig.append(&[answer.to_string()]);
    rig.stdout(
        json!({"type": "result", "subtype": "success", "is_error": false,
        "terminal_reason": "completed"}),
    );
    taken_together(
        &rig,
        &[&one, &two],
        &["steer one", "steer two"],
        2,
        &[&prompt, &first_answer],
        "merged-request",
        "msg_merged",
    );
    let mut refs = Vec::new();
    for send_id in ["one", "two"] {
        let status = rig.settled_send(send_id).await;
        assert_eq!(status["delivered"]["as"], "step", "{status}");
        assert_eq!(status["run_id"], run, "{status}");
        refs.push(status["delivered"]["ref"].clone());
    }
    // Both landed on the one row that holds them.
    assert_eq!(refs[0], refs[1]);
    // A read names both sends, each with its own words, and the row's own members the first.
    let page = rig
        .call("session.read", json!({"include_display_facts": true}))
        .await;
    let messages = page["messages"].as_array().unwrap();
    let row = messages
        .iter()
        .find(|message| message["mid"] == refs[0])
        .unwrap_or_else(|| panic!("no row {}: {page}", refs[0]));
    assert_eq!(row["message"]["content"], "steer one\nsteer two", "{row}");
    assert_eq!(row["send_id"], "one", "{row}");
    let joined: Vec<Value> = row["joined_sends"]
        .as_array()
        .unwrap_or_else(|| panic!("{row}"))
        .iter()
        .map(|item| json!([item["send_id"], item["part"], item["start"], item["end"]]))
        .collect();
    assert_eq!(joined, [json!(["one", 0, 0, 9]), json!(["two", 0, 10, 19])]);
    for item in row["joined_sends"].as_array().unwrap() {
        assert_eq!(item["sender"], row["sender"], "{row}");
    }
    let plain = rig.call("session.read", json!({})).await;
    assert!(!plain.to_string().contains("joined_sends"), "{plain}");
    // So does a history row, from which a reader takes each send's words.
    let history = rig
        .call("session.history", json!({"limit": 200, "form": "display"}))
        .await;
    let shown = history["messages"].as_array().unwrap();
    let shown = shown.iter().find(|entry| entry["mid"] == refs[0]).unwrap();
    assert_eq!(shown["row"]["joined_sends"], row["joined_sends"], "{shown}");
    let shown: cortexkit_role_llm_runner::display::DisplayRow =
        serde_json::from_value(shown["row"].clone()).unwrap();
    let words = shown.joined_send_words(None);
    if let Some(folder) = std::env::var_os("THALAMUS_RECORD_READ_NAMES") {
        let folder = std::path::Path::new(&folder);
        std::fs::create_dir_all(folder).unwrap();
        for (name, page) in [
            ("session-read", &page),
            ("session-history-display", &history),
        ] {
            let text = serde_json::to_string_pretty(page).unwrap() + "\n";
            std::fs::write(folder.join(format!("claude-code-joined-{name}.json")), text).unwrap();
        }
    }
    assert_eq!(words, Some(vec!["steer one", "steer two"]), "{shown:?}");
    let ended = rig.ended_run(&run).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    assert_eq!(ended["undelivered_steers"], json!([]), "{ended}");
}

/// When the dequeue rows before the one row don't match the prompts Claude Code reported
/// taking into that turn, nobody is landed on doubt: every one of them is unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_group_its_dequeues_dont_match_is_unknown() {
    let rig = played("cc-untaken-mismatch").await;
    let (prompt, _run) = running(&rig, "the steered words", "first").await;
    let one = rig
        .handed(json!({"prompt": "steer one", "send_id": "one", "delivery": "steer"}))
        .await;
    let two = rig
        .handed(json!({"prompt": "steer two", "send_id": "two", "delivery": "steer"}))
        .await;
    let first_answer = says("assistant", "first answer");
    let mut answer: Value = serde_json::from_str(&facts_row(
        "msg_first",
        first_answer["content"].clone(),
        3,
        "end_turn",
        10,
        2,
    ))
    .unwrap();
    answer["requestRef"] = json!("first-request");
    rig.append(&[answer.to_string()]);
    rig.stdout(
        json!({"type": "result", "subtype": "success", "is_error": false,
        "terminal_reason": "completed"}),
    );
    taken_together(
        &rig,
        &[&one, &two],
        &["steer one", "steer two"],
        1,
        &[&prompt, &first_answer],
        "merged-request",
        "msg_merged",
    );
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while rig.receipt_state(&one) != ReceiptState::OutcomeUnknown {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{:?}",
            rig.receipt_state(&one)
        );
        rig.catch_up().await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(rig.receipt_state(&two), ReceiptState::OutcomeUnknown);
}

/// The process exits while a steer waits untaken. The steer ends with the process and is
/// never sent again; its receipt is `outcome_unknown` at once, not left handed over: Claude
/// Code had read it into its input queue, and its session file records the enqueue, so it
/// can't be told that it never reached Claude Code. The run ends `interrupted`, and once
/// the runner's reconcile wait for an unknown delivery passes, the steer's result is final
/// (`unknown`), never `pending`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_steer_its_process_never_took_in_is_unknown_when_the_process_exits() {
    let rig = played("cc-untaken-exit").await;
    let (_prompt, run) = running(&rig, "the words before the exit", "first").await;
    let steer = rig
        .handed(json!({"prompt": "the untaken steer", "send_id": "steer",
            "delivery": ["steer", "idle_start"]}))
        .await;
    assert_eq!(rig.receipt_state(&steer), ReceiptState::HandedToHost);
    rig.host.played_exit(&rig.key);
    assert_eq!(rig.receipt_state(&steer), ReceiptState::OutcomeUnknown);
    let ended = rig.ended_run(&run).await;
    assert_eq!(ended["state"], "interrupted", "{ended}");
    rig._f.clock.fetch_add(
        crate::runner::DELIVERY_RECONCILE_WAIT_MS + 1,
        std::sync::atomic::Ordering::SeqCst,
    );
    let status = rig.settled_send("steer").await;
    assert_eq!(status["delivered"]["as"], "unknown", "{status}");
    assert_eq!(status["run_id"], run, "{status}");
    assert_ne!(status["state"], "pending", "{status}");
}
