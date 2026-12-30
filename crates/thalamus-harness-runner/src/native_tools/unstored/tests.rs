use super::*;
use std::sync::Mutex as StdMutex;

const PROVIDER: &str = "aft";

/// Stands for the runner's own query: a call says by its key what it is, and a call counts as
/// answered once `settled` noted it.
const CALLS: &str = "SELECT CASE \
     WHEN EXISTS(SELECT 1 FROM harness_late_cursor WHERE provider='settled:'||?2) THEN 'answered' \
     WHEN ?2 LIKE 'hooked/%' THEN 'awaited' WHEN ?2 LIKE 'answered/%' THEN 'answered' \
     ELSE 'unsure' END WHERE ?2 NOT LIKE 'plain/%' AND ?1='aft'";

/// A provider's feed, as it answers a reader: the entries it still has, and what was asked.
#[derive(Default)]
struct Feed {
    entries: StdMutex<Vec<Value>>,
    asked: StdMutex<Vec<Value>>,
    /// The provider's current start.
    incarnation: StdMutex<u64>,
}

impl Feed {
    fn give(&self, call_key: &str, result: Value) {
        let mut entry = json!({"kind": "result", "custodian": format!("reserved:{}", crate::MODULE_ID),
            "owner": "reserved:core", "ref": "scope", "scope_epoch": 1, "settled_at": 1,
            "call_key": call_key, "event_id": format!("event-{call_key}")});
        if result.is_null() {
            entry["kind"] = json!("expired");
        } else {
            entry["result"] = result;
        }
        self.entries.lock().unwrap().push(entry);
    }

    async fn answer(&self, body: Value) -> Result<Value, LateReadError> {
        self.asked.lock().unwrap().push(body.clone());
        let incarnation = self.incarnation.lock().unwrap().to_string();
        let since = match body["name"].as_str().unwrap() {
            "late_results.ack" => &body["arguments"]["through"],
            _ => &body["arguments"]["since"],
        };
        if !since.is_null() && since["provider_incarnation"] != *incarnation {
            return Err(LateReadError::cancelled(
                cortexkit_role_tool_provider::late_results::CURSOR_INCARNATION_CHANGED,
            ));
        }
        if body["name"] == "late_results.ack" {
            return Ok(json!({}));
        }
        let entries = self.entries.lock().unwrap();
        let since = since["seq"].as_u64().unwrap_or_default() as usize;
        let page = &entries[since..];
        Ok(json!({"entries": page, "more": false,
            "cursor": {"provider_incarnation": incarnation, "seq": entries.len()}}))
    }

    /// How often the feed was read, and the last end it may let go of.
    fn asked(&self) -> (usize, Option<u64>) {
        let asked = self.asked.lock().unwrap();
        let named = |name: &'static str| asked.iter().filter(move |body| body["name"] == name);
        let through = named("late_results.ack").next_back();
        (
            named("late_results").count(),
            through.and_then(|ack| ack["arguments"]["through"]["seq"].as_u64()),
        )
    }
}

struct Rig {
    _dir: tempfile::TempDir,
    ledger: SharedLedger,
    feed: Feed,
    /// What the module remembers of the feed; a restart starts with none.
    health: StreamHealth,
}

impl Rig {
    fn new() -> Self {
        let dir = crate::tests::module_data_dir();
        let (_store, ledger) = crate::tests::open(&dir.path().join("store.db"));
        ledger.lock().unwrap().hold_late_results_of(CALLS);
        Self {
            _dir: dir,
            ledger,
            feed: Feed::default(),
            health: StreamHealth::default(),
        }
    }

    async fn read(&self) -> Vec<String> {
        let request = |body| self.feed.answer(body);
        let page = pull_late(
            &self.ledger,
            PROVIDER,
            &self.health,
            request,
            |_| false,
            |_| false,
        )
        .await;
        page.unwrap_or_else(|error| panic!("{error:?}")).keys
    }

    /// The call `key` has its result: what the runner does after it wrote it.
    fn settled(&self, key: &str) {
        let mut ledger = self.ledger.lock().unwrap();
        let note = format!("settled:{key}");
        ledger.store_late_page(&note, &[], "null", 1).unwrap();
    }

    fn stored(&self, key: &str) -> usize {
        let ledger = self.ledger.lock().unwrap();
        ledger.late_entries(PROVIDER, key).unwrap().len()
    }

    fn in_memory(&self, key: &str) -> usize {
        entries_of(&self.health, key).len()
    }

    fn cursor(&self) -> Option<u64> {
        let cursor = self.ledger.lock().unwrap().late_cursor(PROVIDER).unwrap()?;
        serde_json::from_str::<Value>(&cursor).unwrap()["seq"].as_u64()
    }
}

fn text(text: &str) -> Value {
    json!({"content": [{"type": "text", "text": text}]})
}

#[test]
fn personal_only_late_results_do_not_enter_the_managed_store() {
    let root = crate::tests::module_data_dir();
    std::fs::create_dir(root.path().join("personal")).unwrap();
    let (managed, ledger) = crate::tests::open(&root.path().join("store.db"));
    let (personal, _) = crate::tests::open(&root.path().join("personal/personal.db"));
    for (store, key) in [(&managed, "managed-key"), (&personal, "personal-key")] {
        store
            .with_conn_fenced(|tx| {
                tx.execute(
            "INSERT INTO harness_runner_user_command VALUES ('same-session','invoke',?1,?2,NULL)",
            rusqlite::params![key, json!({"provider":PROVIDER,"forwarded":true}).to_string()],
        )
            })
            .unwrap();
    }
    share_late_results(&ledger, root.path());
    let feed = late_feed(&ledger, PROVIDER);
    let page = [
        ("managed-key", "managed result"),
        ("personal-key", "personal result"),
    ]
    .into_iter()
    .map(|(key, message)| {
        Incoming::new(
            key.to_owned(),
            key.to_owned(),
            json!({"result":text(message)}).to_string(),
            false,
        )
    })
    .collect();
    assert!(take_in(
        &ledger,
        PROVIDER,
        &feed.stream,
        page,
        r#"{"seq":2}"#,
        |_| false
    )
    .unwrap());
    let ledger = ledger.lock().unwrap();
    assert_eq!(
        ledger.late_entries(PROVIDER, "managed-key").unwrap().len(),
        1
    );
    assert!(ledger
        .late_entries(PROVIDER, "personal-key")
        .unwrap()
        .is_empty());
    assert!(entries_of(&feed.stream, "personal-key").is_empty());
}

/// A provider forgets what one of the module's runners acknowledges, so neither acknowledges a
/// result that the other still waits for.
#[tokio::test(start_paused = true)]
async fn a_runner_keeps_a_result_at_the_provider_that_the_other_one_waits_for() {
    let (managed, personal) = (Rig::new(), Rig::new());
    let module = managed._dir.path();
    share_late_results(&managed.ledger, module);
    share_late_results(&personal.ledger, module);
    let waits = |rig: &Rig, key: &str| {
        let store = rig.ledger.lock().unwrap().agent_data_store().clone();
        let row = "INSERT INTO harness_runner_yielded_call
            (session_ref,call_key,provider,provider_key,carrier,tool,scope,yielded_at)
            VALUES ('chat','model-call',?1,?2,?3,'work','{}',1)";
        let values = rusqlite::params![PROVIDER, key, crate::MODULE_ID];
        store
            .with_conn_fenced(|tx| tx.execute(row, values))
            .unwrap();
    };
    let read = async |rig: &Rig| {
        tokio::time::advance(LATE_ACK_RETRY_MAX).await;
        let request = |body| managed.feed.answer(body);
        let page = pull_late(
            &rig.ledger,
            PROVIDER,
            &rig.health,
            request,
            |_| false,
            |_| false,
        );
        page.await.unwrap_or_else(|error| panic!("{error:?}"));
    };
    let forgotten = || managed.feed.asked().1;

    waits(&personal, "plain/personal");
    managed.feed.give("plain/personal", text("the person's"));
    read(&managed).await;
    read(&managed).await;
    assert_eq!((managed.cursor(), forgotten()), (Some(1), None));
    read(&personal).await;
    assert_eq!(forgotten(), Some(1), "the other one waits for nothing");

    // The other way round, and across a start of the provider: what a runner read before it
    // says nothing about what comes after.
    waits(&managed, "plain/managed");
    *managed.feed.incarnation.lock().unwrap() += 1;
    managed.feed.give("plain/managed", text("a Fonso's"));
    managed.feed.asked.lock().unwrap().clear();
    read(&personal).await;
    read(&personal).await;
    read(&personal).await;
    assert_eq!((personal.cursor(), forgotten()), (Some(2), None));
    read(&managed).await;
    read(&managed).await;
    assert_eq!(forgotten(), Some(2));
}

/// A result with hooks to pass is not stored and not acknowledged until its call is settled.
/// What comes after it is taken in meanwhile.
#[tokio::test(start_paused = true)]
async fn a_result_with_hooks_waits_in_memory_and_holds_up_nobody_else() {
    let rig = Rig::new();
    rig.feed.give("plain/0", text("before"));
    rig.read().await;
    assert_eq!((rig.cursor(), rig.feed.asked().1), (Some(1), Some(1)));

    rig.feed.give("hooked/1", text("secret"));
    rig.feed.give("plain/1", text("beside it"));
    assert_eq!(rig.read().await, ["hooked/1", "plain/1"]);
    assert_eq!((rig.stored("hooked/1"), rig.in_memory("hooked/1")), (0, 1));
    assert_eq!(rig.stored("plain/1"), 1);
    rig.feed.give("plain/2", text("after it"));
    assert_eq!(
        rig.read().await,
        ["plain/2"],
        "the feed is read on from memory"
    );
    assert_eq!(rig.stored("plain/2"), 1);
    assert_eq!(
        rig.cursor(),
        Some(1),
        "a restart must read the result again"
    );
    assert_eq!(
        rig.feed.asked().1,
        Some(1),
        "the provider must keep the result"
    );

    rig.settled("hooked/1");
    rig.read().await;
    assert_eq!((rig.stored("hooked/1"), rig.in_memory("hooked/1")), (0, 0));
    assert_eq!((rig.cursor(), rig.feed.asked().1), (Some(4), Some(4)));
}

/// What was in memory is gone with the module, and the provider gives it again.
#[tokio::test(start_paused = true)]
async fn the_next_module_gets_an_unsettled_result_again() {
    let mut rig = Rig::new();
    rig.feed.give("hooked/1", text("secret"));
    rig.feed.give("plain/1", text("beside it"));
    rig.read().await;
    rig.health = StreamHealth::default();
    assert_eq!(rig.read().await, ["hooked/1", "plain/1"]);
    assert_eq!(rig.in_memory("hooked/1"), 1);
    assert_eq!(rig.stored("plain/1"), 1);

    // The same when the provider started over instead: nothing is kept twice.
    *rig.feed.incarnation.lock().unwrap() += 1;
    rig.read().await;
    rig.read().await;
    assert_eq!(rig.in_memory("hooked/1"), 1);
    rig.settled("hooked/1");
    rig.read().await;
    assert_eq!((rig.in_memory("hooked/1"), rig.cursor()), (0, Some(2)));
}

#[tokio::test(start_paused = true)]
async fn late_result_legacy_pin_follows_durable_notice_even_without_its_task() {
    let rig = Rig::new();
    let name = "plain/owed";
    let store = rig.ledger.lock().unwrap().agent_data_store().clone();
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_yielded_call
         (session_ref,call_key,provider,provider_key,carrier,tool,scope,yielded_at)
         VALUES ('chat','model-call',?1,?2,?3,'work','{}',1)",
                rusqlite::params![PROVIDER, name, crate::MODULE_ID],
            )
        })
        .unwrap();
    rig.feed.give(name, Value::Null);
    let _ = pull_late(
        &rig.ledger,
        PROVIDER,
        &rig.health,
        |body| rig.feed.answer(body),
        |key| key == name,
        |entry| entry["call_key"] == name,
    )
    .await
    .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(
        (rig.cursor(), rig.stored(name), rig.in_memory(name)),
        (None, 0, 1)
    );
    rig.feed.give("plain/later", text("later answer"));
    assert_eq!(rig.read().await, ["plain/later"]);
    assert_eq!(
        (rig.cursor(), rig.feed.asked().1, rig.in_memory(name)),
        (None, None, 1)
    );
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_yielded_call WHERE session_ref='chat'",
                [],
            )
        })
        .unwrap();
    rig.read().await;
    assert_eq!(
        (
            rig.cursor(),
            rig.feed.asked().1,
            rig.stored(name),
            rig.in_memory(name)
        ),
        (Some(2), Some(2), 1, 0)
    );
}

/// When as much waits in memory as may, the feed is not read any further until something is
/// settled. Nothing is dropped for its size.
#[tokio::test(start_paused = true)]
async fn reading_stops_at_the_bound_and_drops_nothing() {
    let rig = Rig::new();
    let half = "x".repeat(KEPT_BYTES / 2);
    rig.feed.give("hooked/1", text(&half));
    rig.read().await;
    rig.feed.give("hooked/2", text(&half));
    rig.read().await;
    let reads = rig.feed.asked().0;
    rig.feed.give("plain/1", text("behind them"));
    rig.read().await;
    rig.read().await;
    assert_eq!(
        rig.feed.asked().0,
        reads,
        "the feed was read past the bound"
    );
    assert_eq!(
        (rig.in_memory("hooked/1"), rig.in_memory("hooked/2")),
        (1, 1)
    );

    rig.settled("hooked/1");
    assert_eq!(rig.read().await, ["plain/1"]);
    assert_eq!(rig.in_memory("hooked/2"), 1);
    assert_eq!(
        rig.cursor(),
        Some(1),
        "only what comes before the second is done"
    );
}

/// The copy of an answered call's result is dropped at once. One that no record says anything
/// about stays for as long as a late result can become a notice.
#[tokio::test(start_paused = true)]
async fn a_result_nobody_waits_for_is_let_go() {
    let rig = Rig::new();
    rig.feed.give("answered/1", text("secret"));
    rig.read().await;
    assert_eq!(
        (rig.stored("answered/1"), rig.in_memory("answered/1")),
        (0, 0)
    );
    assert_eq!((rig.cursor(), rig.feed.asked().1), (Some(1), Some(1)));

    rig.feed.give("unsure/1", text("secret"));
    rig.read().await;
    tokio::time::sleep(UNSURE_KEPT - Duration::from_secs(1)).await;
    rig.read().await;
    assert_eq!((rig.in_memory("unsure/1"), rig.cursor()), (1, Some(1)));
    tokio::time::sleep(Duration::from_secs(2)).await;
    rig.read().await;
    assert_eq!((rig.in_memory("unsure/1"), rig.stored("unsure/1")), (0, 0));
    assert_eq!(rig.cursor(), Some(2));
}

/// The provider let go of a result that wasn't acknowledged in time. Its entry says so and
/// holds no text, so it is stored like any other, and the call ends as one whose result is
/// lost.
#[tokio::test(start_paused = true)]
async fn an_expired_result_is_stored_and_ends_the_call_unknown() {
    let rig = Rig::new();
    rig.feed.give("hooked/1", Value::Null);
    rig.read().await;
    assert_eq!(rig.stored("hooked/1"), 1);
    let stored = rig.ledger.lock().unwrap();
    let stored = stored.late_entries(PROVIDER, "hooked/1").unwrap();
    let entry = serde_json::from_str(&stored[0]).unwrap();
    let outcome = held_result(&entry).unwrap().raw_for_test();
    assert!(
        matches!(&outcome, Outcome::OutcomeUnknown { code, .. } if code == "result_lost"),
        "{outcome:?}"
    );
}
