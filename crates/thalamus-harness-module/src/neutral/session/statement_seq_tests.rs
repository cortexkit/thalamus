//! Statement stamps (`statement_seq`, compaction contract W3.5): every Setup, notice and
//! ride to a provider that declares `compaction-statement-seq/v1` carries a per-session
//! stamp, taken when the statement's state is read, that never goes down across a
//! restart. A provider that doesn't declare it gets the bytes it got before stamps.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::setup::ModelRef;
use serde_json::{json, Value};

use super::{Compaction, Facts};
use crate::neutral::provider::{CallError, Route};
use crate::neutral::rides::Before;
use crate::neutral::store::CompactionStore;
use crate::neutral::{number, opencode2, Known};

/// A provider that answers every call, records each request's bytes in the order they
/// arrive, and declares statement stamps when `declares`. With `hold_notices`, a notice
/// is held in transit until [`Self::release`], as a slow transport would hold it.
#[derive(Default)]
struct Recorder {
    declares: bool,
    hold_notices: bool,
    calls: Mutex<Vec<(String, Vec<u8>)>>,
    notice_in_transit: tokio::sync::Notify,
    released: tokio::sync::Notify,
}

impl Recorder {
    fn declaring(declares: bool) -> Self {
        Self {
            declares,
            ..Self::default()
        }
    }

    fn release(&self) {
        self.released.notify_one();
    }

    /// Each call's method and parameters, in arrival order.
    fn calls(&self) -> Vec<(String, Value)> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|(method, body)| {
                let call: Value = serde_json::from_slice(body).unwrap();
                (method.clone(), call["params"].clone())
            })
            .collect()
    }

    /// Each call's bytes as the provider received them, in arrival order.
    fn bodies(&self) -> Vec<(String, String)> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|(method, body)| (method.clone(), String::from_utf8(body.clone()).unwrap()))
            .collect()
    }
}

#[async_trait]
impl Route for Recorder {
    async fn provides(&self, capability: &str) -> Result<bool, String> {
        Ok(self.declares
            && capability == cortexkit_role_compaction::COMPACTION_STATEMENT_SEQ_PROVIDES)
    }

    async fn call(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        let method = call["method"].as_str().unwrap().to_owned();
        if self.hold_notices && method == "compaction.notice" {
            self.notice_in_transit.notify_one();
            self.released.notified().await;
        }
        self.calls.lock().unwrap().push((method.clone(), body));
        let answer = match method.as_str() {
            "compaction.setup" => json!({"answer": "ready"}),
            "compaction.notice" => json!({"answer": "received"}),
            "compaction.ride" => json!({"answer": "nothing"}),
            other => panic!("unexpected call {other}"),
        };
        Ok(serde_json::to_vec(&answer).unwrap())
    }
}

fn entries() -> Vec<Entry> {
    let messages = vec![
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "hello"}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 2},
               "content": [{"type": "text", "text": "hi"}]}),
    ];
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

fn opus() -> ModelRef {
    ModelRef::new("anthropic", "claude-opus-5-5")
}

fn facts() -> Facts {
    Facts {
        provider: "magic-context".into(),
        preset: "head".into(),
        model: opus(),
        context_window: 200_000,
        output_reserve: 32_000,
        surface: None,
        notes_tokens: Some(0),
        fills: Default::default(),
        detects_cache_expiry: false,
        child_harness: None,
        signed_floor: None,
        reported_floor: None,
    }
}

/// A request that fits; with `ride`, one whose account changed, which rides.
fn before(model: &ModelRef, ride: bool) -> Before<'_> {
    Before {
        now_ms: 600_000,
        cache_expired: false,
        model,
        previous_model: Some(model),
        surface: "s",
        previous_surface: Some("s"),
        account_changed: ride,
        request_tokens: 1_000,
        usable_tokens: 168_000,
        replanned: false,
    }
}

fn store() -> (tempfile::TempDir, Arc<cortexkit_store::SqliteStore>) {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    (dir, store)
}

/// A module start over `store`: nothing kept in memory from an earlier one.
fn started(store: &Arc<cortexkit_store::SqliteStore>) -> Compaction {
    Compaction::new(CompactionStore::open(store.clone()).unwrap())
}

fn stamp(params: &Value, method: &str) -> u64 {
    let stamp = match method {
        "compaction.setup" => &params["statement_seq"],
        _ => &params["conditions"]["statement_seq"],
    };
    stamp
        .as_u64()
        .unwrap_or_else(|| panic!("{method} carries no stamp: {params}"))
}

/// A notice is built (its stamp taken) and then held in transit while the session's next
/// step rides; the provider receives the ride first. The notice reports older state, so
/// it carries the lower stamp, and the provider can tell not to take its runner state
/// over the ride's.
#[tokio::test]
async fn a_notice_built_before_a_ride_and_sent_after_it_carries_the_lower_stamp() {
    let (_dir, store) = store();
    let compaction = started(&store);
    let provider = Recorder {
        declares: true,
        hold_notices: true,
        ..Recorder::default()
    };
    let model = opus();
    let entries = entries();
    compaction
        .before_step(
            "s1",
            &facts(),
            &provider,
            &before(&model, false),
            &entries,
            None,
        )
        .await
        .unwrap();
    let noticing = facts();
    let noticed = compaction.wrote("s1", &noticing, &provider, &entries, None, 600_100);
    let ridden = async {
        provider.notice_in_transit.notified().await;
        compaction
            .before_step(
                "s1",
                &facts(),
                &provider,
                &before(&model, true),
                &entries,
                None,
            )
            .await
            .unwrap();
        provider.release();
    };
    let (noticed, ()) = tokio::join!(noticed, ridden);
    noticed.unwrap();

    let calls = provider.calls();
    let methods: Vec<&str> = calls.iter().map(|(method, _)| method.as_str()).collect();
    assert_eq!(
        methods,
        ["compaction.setup", "compaction.ride", "compaction.notice"],
        "the ride must reach the provider before the notice built ahead of it"
    );
    let setup = stamp(&calls[0].1, "compaction.setup");
    let ride = stamp(&calls[1].1, "compaction.ride");
    let notice = stamp(&calls[2].1, "compaction.notice");
    assert!(
        setup < notice && notice < ride,
        "stamps follow the order the statements were built, not sent: setup {setup}, notice {notice}, ride {ride}"
    );
}

/// Stamps rise strictly within a process, the store's reservation always covers every
/// stamp already handed out, and a restart, whether at the start or in the middle of a
/// reserved block, continues above every stamp used before it.
#[tokio::test]
async fn stamps_never_go_down_across_a_restart_even_in_the_middle_of_a_block() {
    let (_dir, store) = store();
    let mut used = Vec::new();
    for _restart in 0..3 {
        let compaction = started(&store);
        // Past one block's end, so one process both uses a reserved block and reserves
        // the next.
        for _ in 0..(super::STATEMENT_SEQ_BLOCK + 5) {
            let stamp = compaction.next_statement_seq("s1").unwrap();
            let reserved = compaction.store.statement_seq_reserved("s1").unwrap();
            assert!(
                stamp <= reserved,
                "stamp {stamp} was handed out before the store reserved it (reserved {reserved})"
            );
            if let Some(&last) = used.last() {
                assert!(stamp > last, "stamp {stamp} after {last}");
            }
            used.push(stamp);
        }
    }
    // A restart that sends a statement: its Setup carries a stamp above all of them.
    let compaction = started(&store);
    let provider = Recorder::declaring(true);
    let model = opus();
    compaction
        .before_step(
            "s1",
            &facts(),
            &provider,
            &before(&model, false),
            &entries(),
            None,
        )
        .await
        .unwrap();
    let calls = provider.calls();
    let setup = stamp(&calls[0].1, "compaction.setup");
    assert!(setup > *used.last().unwrap(), "{setup} after {used:?}");
}

/// The Setup, notice and ride a provider that doesn't declare stamps receives are the
/// bytes it received before stamps existed: the same run against a declaring provider
/// differs only by the stamp member.
#[tokio::test]
async fn a_provider_that_does_not_declare_stamps_gets_the_same_bytes_as_before() {
    async fn run(declares: bool) -> Vec<(String, String)> {
        let (_dir, store) = store();
        let compaction = started(&store);
        let provider = Recorder::declaring(declares);
        let model = opus();
        let entries = entries();
        compaction
            .before_step(
                "s1",
                &facts(),
                &provider,
                &before(&model, false),
                &entries,
                None,
            )
            .await
            .unwrap();
        compaction
            .wrote("s1", &facts(), &provider, &entries, None, 600_100)
            .await
            .unwrap();
        compaction
            .before_step(
                "s1",
                &facts(),
                &provider,
                &before(&model, true),
                &entries,
                None,
            )
            .await
            .unwrap();
        provider.bodies()
    }
    let plain = run(false).await;
    let stamped = run(true).await;
    let methods: Vec<&str> = plain.iter().map(|(method, _)| method.as_str()).collect();
    assert_eq!(
        methods,
        ["compaction.setup", "compaction.notice", "compaction.ride"]
    );
    assert_eq!(plain.len(), stamped.len());
    for ((method, plain), (_, stamped)) in plain.iter().zip(&stamped) {
        assert!(
            !plain.contains("statement_seq"),
            "{method} to a provider that doesn't declare stamps carries one: {plain}"
        );
        assert_eq!(
            stamped.matches("\"statement_seq\":").count(),
            1,
            "{method} to a declaring provider carries one stamp: {stamped}"
        );
        assert_eq!(&without_stamp(stamped), plain, "{method}");
    }
}

/// `body` without its one `"statement_seq":<digits>,` member.
fn without_stamp(body: &str) -> String {
    let key = "\"statement_seq\":";
    let at = body.find(key).unwrap();
    let digits = body[at + key.len()..]
        .find(|c: char| !c.is_ascii_digit())
        .unwrap();
    let end = at + key.len() + digits;
    assert_eq!(&body[end..end + 1], ",", "{body}");
    format!("{}{}", &body[..at], &body[end + 1..])
}

/// An older build rewrites a session's compaction rows with only the members it knows.
/// The reserved high-water is in a table of its own that no such rewrite touches, so a
/// later start still continues above every stamp sent before.
#[tokio::test]
async fn a_store_rewritten_by_an_older_build_keeps_the_stamps_high_water() {
    let (_dir, store) = store();
    let compaction = started(&store);
    let provider = Recorder::declaring(true);
    let model = opus();
    let entries = entries();
    compaction
        .before_step(
            "s1",
            &facts(),
            &provider,
            &before(&model, false),
            &entries,
            None,
        )
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries, None, 600_100)
        .await
        .unwrap();
    let sent = provider
        .calls()
        .iter()
        .map(|(method, params)| stamp(params, method))
        .max()
        .unwrap();
    drop(compaction);

    // What an older build writes: its whole state through the store's own write path,
    // and its row shapes rewritten in place.
    let older = CompactionStore::open(store.clone()).unwrap();
    let mut state = older.load("s1").unwrap();
    state.setup.ready = true;
    older.put("s1", &state).unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "UPDATE runner_compaction_progress SET setup='{\"ready\":true}', requests='[]';
                 UPDATE runner_compaction_session SET setup='{\"ready\":false}';",
            )
        })
        .unwrap();
    drop(older);

    let compaction = started(&store);
    let provider = Recorder::declaring(true);
    compaction
        .wrote("s1", &facts(), &provider, &entries, Some(0), 600_200)
        .await
        .unwrap();
    let calls = provider.calls();
    assert_eq!(calls[0].0, "compaction.notice", "{calls:?}");
    let after = stamp(&calls[0].1, "compaction.notice");
    assert!(
        after > sent,
        "stamp {after} after a rewrite, below {sent} sent before it"
    );
}

/// A session's erased compaction state takes its reserved stamps with it.
#[tokio::test]
async fn erasing_a_sessions_compaction_state_erases_its_reserved_stamps() {
    let (_dir, store) = store();
    let compaction = started(&store);
    compaction.next_statement_seq("s1").unwrap();
    assert!(compaction.store.statement_seq_reserved("s1").unwrap() > 0);
    compaction.erase("s1", 0).unwrap();
    assert_eq!(compaction.store.statement_seq_reserved("s1").unwrap(), 0);
    assert_eq!(compaction.next_statement_seq("s1").unwrap(), 1);
}

/// A daemon catalog that can't be read is asked once, not once per step: the failure is
/// remembered for a few seconds, and the statements in that time go without a stamp, as
/// they do for a provider that declares none.
#[tokio::test]
async fn an_unreadable_catalog_is_not_read_again_at_once() {
    #[derive(Default)]
    struct Unreadable(std::sync::atomic::AtomicUsize);
    #[async_trait]
    impl Route for Unreadable {
        async fn provides(&self, _: &str) -> Result<bool, String> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err("the daemon's catalog is unreadable".into())
        }
        async fn call(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
            unreachable!("the test makes no provider call")
        }
    }
    let (_dir, store) = store();
    let compaction = started(&store);
    let route = Unreadable::default();
    for _ in 0..3 {
        assert!(
            !compaction
                .statement_seq_declared("magic-context", &route)
                .await
        );
    }
    assert_eq!(route.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    // Each capability is remembered by itself: another one is still read.
    assert_eq!(
        compaction.notes_declared("magic-context", &route).await,
        None
    );
    assert_eq!(
        compaction.notes_declared("magic-context", &route).await,
        None
    );
    assert_eq!(route.0.load(std::sync::atomic::Ordering::SeqCst), 2);
}
