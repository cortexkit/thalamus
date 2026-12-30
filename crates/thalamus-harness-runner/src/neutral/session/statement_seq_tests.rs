//! Statement order (`statement_epoch` and `statement_seq`, compaction contract W3.5):
//! every Setup to a provider that declares `compaction-statement-seq/v1` mints a new
//! epoch, and every notice and ride after it carries that epoch beside a per-session
//! stamp, taken when the statement's state is read, that never goes down across a
//! restart. A restart sets each session up again, so no statement goes under an epoch an
//! earlier process minted. A provider that doesn't declare it gets the bytes it got
//! before either member existed.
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
/// arrive, and declares statement order when `declares`. With `hold_notices`, a notice
/// is held in transit until [`Self::release`], as a slow transport would hold it. With
/// `lost`, it answers every notice `setup_required`, as a provider does that doesn't
/// hold the session.
#[derive(Default)]
struct Recorder {
    declares: bool,
    hold_notices: bool,
    lost: bool,
    hold_ride_refusal: bool,
    calls: Mutex<Vec<(String, Vec<u8>)>>,
    notice_in_transit: tokio::sync::Notify,
    released: tokio::sync::Notify,
    ride_in_transit: tokio::sync::Notify,
    ride_released: tokio::sync::Notify,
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
        if self.hold_ride_refusal && method == "compaction.ride" {
            self.ride_in_transit.notify_one();
            self.ride_released.notified().await;
        }
        self.calls.lock().unwrap().push((method.clone(), body));
        let answer = match method.as_str() {
            "compaction.setup" => json!({"answer": "ready"}),
            "compaction.notice" if self.lost => json!({"answer": "setup_required"}),
            "compaction.notice" => json!({"answer": "received"}),
            "compaction.ride" if self.hold_ride_refusal => {
                return Err(CallError::Refused(
                    cortexkit_role_compaction::wire::Refusal::new(
                        "unknown_session",
                        "no Setup for this ride",
                        None,
                    ),
                ));
            }
            "compaction.ride" => json!({"answer": "nothing"}),
            other => panic!("unexpected call {other}"),
        };
        Ok(serde_json::to_vec(&answer).unwrap())
    }
}

async fn late_ride_refusal_keeps_new_setup_ready(declares: bool, foreground: bool) {
    let (_dir, store) = store();
    let compaction = started(&store);
    let provider = Recorder {
        declares,
        hold_ride_refusal: true,
        ..Default::default()
    };
    let entries = entries();
    let facts = facts();
    let model = opus();
    step(&compaction, &provider, &entries, false).await;
    let ride = async {
        if foreground {
            let planned = compaction
                .before_step(
                    "s1",
                    &facts,
                    &provider,
                    &before(&model, true),
                    &entries,
                    None,
                )
                .await
                .unwrap();
            assert!(
                planned.managed,
                "the ride refusal stopped a newly set-up step"
            );
        } else {
            let answer = compaction
                .ride_after_refusal("s1", &facts, &provider, &entries, None)
                .await
                .unwrap();
            assert!(answer.setup_required);
        }
    };
    let setup = async {
        provider.ride_in_transit.notified().await;
        compaction.setup_again("s1").await.unwrap();
        step(&compaction, &provider, &entries, false).await;
        provider.ride_released.notify_one();
    };
    tokio::join!(ride, setup);
    assert!(
        compaction.load("s1").unwrap().setup.ready,
        "the old ride cleared the newer Setup"
    );
}

#[tokio::test]
async fn a_stamped_background_ride_refusal_does_not_clear_a_newer_setup() {
    late_ride_refusal_keeps_new_setup_ready(true, false).await;
}

#[tokio::test]
async fn an_unstamped_foreground_ride_refusal_does_not_clear_a_newer_setup() {
    late_ride_refusal_keeps_new_setup_ready(false, true).await;
}

#[tokio::test]
async fn setup_only_advertises_detectable_ride_causes() {
    let (_dir, store) = store();
    let compaction = started(&store);
    let provider = Recorder::declaring(false);
    step(&compaction, &provider, &entries(), false).await;
    let body = &provider.bodies()[0].1;
    println!("SETUP_BODY {body}");
    let recorded = include_str!(
        "../../../../thalamus-harness-module/test-vectors/setup-detects-v1/after.json"
    );
    // Keep the published sample unchanged; advertising the new causes is the only
    // byte difference this runner should add to that Setup.
    let expected = recorded.trim_end().replacen(
        r#""model_change","surface_change""#,
        r#""model_change","effort_change","tier_change","surface_change""#,
        1,
    );
    assert_eq!(body, &expected);
    let wire: Value = serde_json::from_str(body).unwrap();
    assert_eq!(
        wire["params"]["detects"],
        json!([
            "model_change",
            "effort_change",
            "tier_change",
            "surface_change",
            "over_limit"
        ])
    );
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
        harness: crate::runner::host::OPENCODE2.into(),
        child_sessions_available: true,
        provider: "magic-context".into(),
        preset: "head".into(),
        model: opus(),
        preserved_reasoning: None,
        media: None,
        context_window: 200_000,
        output_reserve: 32_000,
        surface: None,
        notes_tokens: Some(0),
        fills: Default::default(),
        detects_cache_expiry: false,
        detects_account_change: false,
        child_harness: None,
        host_can_compact: false,
        requests_follow_setup: false,
        signed_floor: None,
        reported_floor: None,
        unknown_through: None,
        signs_after: None,
    }
}

/// A request that fits; with `ride`, one whose account changed, which rides.
fn before(model: &ModelRef, ride: bool) -> Before<'_> {
    Before {
        now_ms: 600_000,
        cache_expired: false,
        model,
        previous_model: Some(model),
        thinking_modes: None,
        effort_change_cache: None,
        surface: "s",
        previous_surface: Some("s"),
        account_changed: ride,
        request_tokens: 1_000,
        usable_tokens: 168_000,
        refused: None,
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

fn epoch(params: &Value, method: &str) -> String {
    let epoch = match method {
        "compaction.setup" => &params["statement_epoch"],
        _ => &params["conditions"]["statement_epoch"],
    };
    epoch
        .as_str()
        .unwrap_or_else(|| panic!("{method} carries no epoch: {params}"))
        .to_owned()
}

/// A step of `s1` over `entries`; with `ride`, one that rides.
async fn step(compaction: &Compaction, provider: &Recorder, entries: &[Entry], ride: bool) {
    let model = opus();
    compaction
        .before_step(
            "s1",
            &facts(),
            provider,
            &before(&model, ride),
            entries,
            None,
        )
        .await
        .unwrap();
}

/// Every notice and ride carries the epoch of the Setup before it, and each Setup mints
/// an epoch of its own: 128 random bits in hex, which the contract's limits allow.
#[tokio::test]
async fn statements_carry_their_setups_epoch_and_each_setup_mints_a_new_one() {
    let (_dir, store) = store();
    let compaction = started(&store);
    let provider = Recorder::declaring(true);
    let entries = entries();
    step(&compaction, &provider, &entries, false).await;
    compaction
        .wrote("s1", &facts(), &provider, &entries, None, 600_100)
        .await
        .unwrap();
    step(&compaction, &provider, &entries, true).await;
    // The session is set up again, as after a plan change that gave it its provider.
    compaction.setup_again("s1").await.unwrap();
    step(&compaction, &provider, &entries, true).await;

    let calls = provider.calls();
    let methods: Vec<&str> = calls.iter().map(|(method, _)| method.as_str()).collect();
    assert_eq!(
        methods,
        [
            "compaction.setup",
            "compaction.notice",
            "compaction.ride",
            "compaction.setup",
            "compaction.ride"
        ]
    );
    let epochs: Vec<String> = calls
        .iter()
        .map(|(method, params)| epoch(params, method))
        .collect();
    assert!(
        epochs[0].len() == 32 && epochs[0].bytes().all(|byte| byte.is_ascii_hexdigit()),
        "{epochs:?}"
    );
    assert_eq!(epochs[1], epochs[0], "the notice after the first Setup");
    assert_eq!(epochs[2], epochs[0], "the ride after the first Setup");
    assert_ne!(epochs[3], epochs[0], "the second Setup mints its own");
    assert_eq!(epochs[4], epochs[3], "the ride after the second Setup");
    // The first notice after Setup is a delta: Setup named both entries, and neither
    // changed since.
    let carried = calls[1].1["entries"].as_array().map_or(0, Vec::len);
    assert_eq!(carried, 0, "{}", calls[1].1);

    // A provider's author can check a new reader against these bodies before declaring
    // the capability: run this test with the variable set and `--nocapture`.
    if std::env::var_os("THALAMUS_PRINT_STATEMENT_SAMPLES").is_some() {
        for (method, body) in provider.bodies() {
            println!("STATEMENT_SAMPLE {method} {body}");
        }
    }
}

/// A process that starts over a store whose session an earlier process set up doesn't
/// count that Setup: it knows neither the epoch the provider holds nor whether the
/// provider is the same one. It sends no notice, and its first step sets the session up
/// again before it rides (contract S1, F3).
#[tokio::test]
async fn a_restart_sets_the_session_up_again_before_any_other_statement() {
    let (_dir, store) = store();
    let entries = entries();
    let first = Recorder::declaring(true);
    let compaction = started(&store);
    step(&compaction, &first, &entries, false).await;
    compaction
        .wrote("s1", &facts(), &first, &entries, None, 600_100)
        .await
        .unwrap();
    let before_restart = epoch(&first.calls()[0].1, "compaction.setup");
    drop(compaction);

    let compaction = started(&store);
    let provider = Recorder::declaring(true);
    compaction
        .wrote("s1", &facts(), &provider, &entries, None, 600_200)
        .await
        .unwrap();
    assert!(
        provider.calls().is_empty(),
        "a notice went out before this process set the session up: {:?}",
        provider.calls()
    );
    step(&compaction, &provider, &entries, true).await;
    compaction
        .wrote("s1", &facts(), &provider, &entries, None, 600_300)
        .await
        .unwrap();
    let calls = provider.calls();
    let methods: Vec<&str> = calls.iter().map(|(method, _)| method.as_str()).collect();
    assert_eq!(
        methods,
        ["compaction.setup", "compaction.ride", "compaction.notice"]
    );
    let after_restart = epoch(&calls[0].1, "compaction.setup");
    assert_ne!(after_restart, before_restart);
    for (method, params) in &calls[1..] {
        assert_eq!(epoch(params, method), after_restart, "{method}");
    }
}

/// A provider that answers `setup_required` to a notice is set up again within the pass,
/// once. If it answers the same to the next notice, the pass ends there, and the
/// session's next step calls Setup: a provider that keeps losing the session is not
/// called in a loop (contract W5.1).
#[tokio::test]
async fn a_notice_pass_asks_for_setup_at_most_once() {
    let (_dir, store) = store();
    let compaction = started(&store);
    let provider = Recorder {
        declares: true,
        lost: true,
        ..Recorder::default()
    };
    let entries = entries();
    step(&compaction, &provider, &entries, false).await;
    compaction
        .wrote("s1", &facts(), &provider, &entries, None, 600_100)
        .await
        .unwrap();
    let calls = provider.calls();
    let methods: Vec<&str> = calls.iter().map(|(method, _)| method.as_str()).collect();
    assert_eq!(
        methods,
        [
            "compaction.setup",
            "compaction.notice",
            "compaction.setup",
            "compaction.notice"
        ]
    );
    // The session's next step sets it up again.
    step(&compaction, &provider, &entries, false).await;
    assert_eq!(provider.calls().len(), 5);
    assert_eq!(provider.calls()[4].0, "compaction.setup");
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

/// The Setup, notice and ride a provider that doesn't declare statement order receives
/// are the bytes it received before the epoch and the stamp existed: the same run
/// against a declaring provider differs only by those two members.
#[tokio::test]
async fn a_provider_that_does_not_declare_statement_order_gets_the_same_bytes_as_before() {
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
            !plain.contains("statement_seq") && !plain.contains("statement_epoch"),
            "{method} to a provider that doesn't declare statement order carries it: {plain}"
        );
        for key in ["\"statement_seq\":", "\"statement_epoch\":"] {
            assert_eq!(
                stamped.matches(key).count(),
                1,
                "{method} to a declaring provider carries one {key} {stamped}"
            );
        }
        assert_eq!(&without_order(stamped), plain, "{method}");
    }
}

/// `body` without its one `"statement_epoch":"<hex>",` and its one
/// `"statement_seq":<digits>,` member.
fn without_order(body: &str) -> String {
    let without = |body: &str, key: &str, in_value: fn(char) -> bool| {
        let at = body.find(key).unwrap();
        let value = body[at + key.len()..].find(|c: char| !in_value(c)).unwrap();
        let end = at + key.len() + value;
        assert_eq!(&body[end..end + 1], ",", "{body}");
        format!("{}{}", &body[..at], &body[end + 1..])
    };
    let body = without(body, "\"statement_epoch\":", |c| {
        c == '"' || c.is_ascii_hexdigit()
    });
    without(&body, "\"statement_seq\":", |c| c.is_ascii_digit())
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
    step(&compaction, &provider, &entries, false).await;
    let calls = provider.calls();
    assert_eq!(calls[0].0, "compaction.setup", "{calls:?}");
    let after = stamp(&calls[0].1, "compaction.setup");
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
/// remembered for a few seconds, and a Setup in that time goes without epoch and stamp,
/// as it does for a provider that declares none.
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
