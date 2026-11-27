use super::*;
use crate::native_tools::held_tests::ScopedProvider;
use crate::native_tools::late_events::sdk::{self, Connector, Reader, SdkBus};
use crate::native_tools::late_events::{self, Delivery, Receipt};
use std::collections::VecDeque;

#[derive(Default)]
struct MemoryBus {
    state: Arc<std::sync::Mutex<BusState>>,
}
#[derive(Default)]
struct BusState {
    pending: VecDeque<String>,
    deliveries: usize,
    acks: usize,
    terms: usize,
    crash_before_ack: bool,
}
struct MemoryReceipt {
    state: Arc<std::sync::Mutex<BusState>>,
    ledger: SharedLedger,
}
#[async_trait]
impl Receipt for MemoryReceipt {
    async fn ack(&self) -> Result<(), &'static str> {
        assert!(
            self.ledger
                .lock()
                .unwrap()
                .late_cursor("prefrontal-core")
                .unwrap()
                .is_some(),
            "the bus ack preceded the feed's cursor commit"
        );
        let mut state = self.state.lock().unwrap();
        if state.crash_before_ack {
            state.crash_before_ack = false;
            return Err("consumer_crashed");
        }
        state.pending.pop_front().expect("ack without an event");
        state.acks += 1;
        Ok(())
    }
    async fn retry(&self) -> Result<(), &'static str> {
        Ok(())
    }
    async fn term(&self) -> Result<(), &'static str> {
        let mut state = self.state.lock().unwrap();
        state.pending.pop_front().expect("term without an event");
        state.terms += 1;
        Ok(())
    }
}
impl MemoryBus {
    fn publish(&self) {
        self.state
            .lock()
            .unwrap()
            .pending
            .push_back("prefrontal-core".into());
    }
    async fn deliver(&self, ledger: &SharedLedger) -> Result<(), &'static str> {
        let adapter = SdkBus::with_connector(Arc::new(MemoryConnector {
            state: self.state.clone(),
            ledger: ledger.clone(),
        }));
        let delivery = late_events::Bus::next_late_result(&adapter).await?.unwrap();
        late_events::receive(ledger, delivery).await
    }
}
struct MemoryConnector {
    state: Arc<std::sync::Mutex<BusState>>,
    ledger: SharedLedger,
}
#[async_trait]
impl Connector for MemoryConnector {
    async fn bind(&self) -> Result<Box<dyn Reader>, &'static str> {
        Ok(Box::new(MemoryReader {
            state: self.state.clone(),
            ledger: self.ledger.clone(),
        }))
    }
}
struct MemoryReader {
    state: Arc<std::sync::Mutex<BusState>>,
    ledger: SharedLedger,
}
#[async_trait]
impl Reader for MemoryReader {
    async fn next(&mut self) -> Result<Option<Delivery>, &'static str> {
        let provider = {
            let mut state = self.state.lock().unwrap();
            state.deliveries += 1;
            state.pending.front().expect("no pending event").clone()
        };
        let names = cortexkit_bus_naming::AccountNames::derive("our_account").unwrap();
        let event = if provider == "wrong_subject" {
            "unrelated"
        } else {
            "late_result_ready"
        };
        let subject = names
            .parse_event_subject(&format!(
                "ck.our_account.event.{provider}.{event}.v1.thalamus-harness"
            ))
            .unwrap();
        sdk::delivery(
            "our_account",
            &subject,
            if provider == "invalid" {
                b"not a late-result hint".to_vec()
            } else {
                serde_json::to_vec(
                    &cortexkit_role_tool_provider::late_result_ready::LateResultReady::new(
                        "msg_1/call_1",
                        "ok",
                    ),
                )
                .unwrap()
            },
            Box::new(MemoryReceipt {
                state: self.state.clone(),
                ledger: self.ledger.clone(),
            }),
        )
        .map(Some)
    }
}

async fn held_rig() -> Rig {
    let rig = rig(Yielding::new(Answer::Accepted)).await;
    let call = rig.start("msg_1/call_1").await;
    rig.hand_back().await;
    assert!(matches!(call.await.unwrap(), Outcome::Completed { .. }));
    keep_late_source(&rig.ledger, "prefrontal-core", "head", || {
        Arc::new(RouteSource::opening(
            rig.provider.clone(),
            "prefrontal-core",
            &rig.session.native_id.0,
            None,
            tests::scope(),
        ))
    });
    rig
}

async fn delivered(rig: &Rig) {
    for _ in 0..1000 {
        if rig.log.noticed.load(Ordering::SeqCst) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the bus wake did not deliver the held call's notice");
}

#[tokio::test(start_paused = true)]
async fn late_bus_undecodable_delivery_is_terminated_and_next_valid_delivery_is_applied() {
    let log = test_log::Log::default();
    let _guard = log.enter();
    let rig = held_rig().await;
    let bus = MemoryBus::default();
    bus.state
        .lock()
        .unwrap()
        .pending
        .push_back("invalid".into());
    bus.state
        .lock()
        .unwrap()
        .pending
        .push_back("wrong_subject".into());
    bus.publish();
    let reads = rig.yielding.named("late_results").len();
    bus.deliver(&rig.ledger).await.unwrap();
    bus.deliver(&rig.ledger).await.unwrap();
    assert_eq!(rig.yielding.named("late_results").len(), reads);
    assert_eq!(bus.state.lock().unwrap().terms, 2);
    assert_eq!(bus.state.lock().unwrap().acks, 0);
    rig.yielding
        .finish("msg_1/call_1", "after the invalid hint");
    bus.deliver(&rig.ledger).await.unwrap();
    delivered(&rig).await;
    let state = bus.state.lock().unwrap();
    assert!(state.pending.is_empty());
    assert_eq!(state.acks, 1);
    assert_eq!(rig.notices.0.lock().unwrap().len(), 1);
    assert!(rig.notices.0.lock().unwrap()[0]
        .1
        .text
        .contains("after the invalid hint"));
    assert_eq!(
        log.events("undecodable late-results bus record terminated")
            .len(),
        2
    );
    assert!(log.events("late-results bus reader unavailable").is_empty());
}

#[tokio::test(start_paused = true)]
async fn late_bus_event_delivers_once_without_waiting_for_poll() {
    let rig = held_rig().await;
    let bus = MemoryBus::default();
    bus.publish();
    bus.deliver(&rig.ledger).await.unwrap();
    let reads = rig.yielding.named("late_results").len();
    rig.yielding
        .finish("msg_1/call_1", "finished from the feed");
    let before = tokio::time::Instant::now();
    bus.publish();
    bus.deliver(&rig.ledger).await.unwrap();
    delivered(&rig).await;
    assert!(before.elapsed() < LATE_FAST, "delivery waited for the poll");
    assert_eq!(rig.yielding.named("late_results").len(), reads + 1);
    let notices = rig.notices.0.lock().unwrap().clone();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].1.send_id, "call_yield:msg_1/call_1");
    assert!(notices[0].1.text.contains("finished from the feed"));
    bus.publish();
    bus.deliver(&rig.ledger).await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(rig.notices.0.lock().unwrap().len(), 1);
    assert_eq!(bus.state.lock().unwrap().acks, 3);
    let snapshot = late_stream_snapshot(&rig.ledger);
    assert_eq!(snapshot["providers"]["prefrontal-core"]["events"], 3);
    assert!(
        snapshot["providers"]["prefrontal-core"]["reads"]
            .as_u64()
            .unwrap()
            >= 3
    );
}

#[tokio::test(start_paused = true)]
async fn late_bus_event_before_feed_entry_is_recovered_by_backstop() {
    let rig = held_rig().await;
    let bus = MemoryBus::default();
    bus.publish();
    bus.deliver(&rig.ledger).await.unwrap();
    let reads = rig.yielding.named("late_results").len();
    rig.yielding
        .finish("msg_1/call_1", "arrived after the event");
    tokio::time::sleep(LATE_BACKSTOP - Duration::from_secs(1)).await;
    assert_eq!(
        rig.yielding.named("late_results").len(),
        reads,
        "the streamed provider was polled before the backstop interval"
    );
    assert!(rig.notices.0.lock().unwrap().is_empty());
    tokio::time::sleep(Duration::from_secs(2)).await;
    delivered(&rig).await;
    assert_eq!(rig.notices.0.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn late_bus_crash_before_ack_redelivers_without_duplicate_notice() {
    let rig = held_rig().await;
    let bus = MemoryBus::default();
    bus.publish();
    bus.deliver(&rig.ledger).await.unwrap();
    rig.yielding
        .finish("msg_1/call_1", "survives a lost bus ack");
    bus.publish();
    bus.state.lock().unwrap().crash_before_ack = true;
    assert_eq!(bus.deliver(&rig.ledger).await, Err("consumer_crashed"));
    delivered(&rig).await;
    assert_eq!(bus.state.lock().unwrap().pending.len(), 1);
    bus.deliver(&rig.ledger).await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(rig.notices.0.lock().unwrap().len(), 1);
    let state = bus.state.lock().unwrap();
    assert!(state.pending.is_empty());
    assert_eq!(state.deliveries, 3);
    assert_eq!(state.acks, 2);
}

#[tokio::test]
async fn late_bus_health_counts_events_even_without_a_route_and_logs_first_reader_once() {
    let log = test_log::Log::default();
    let _guard = log.enter();
    let (_root, ledger) = tests::freeze_ledger();
    assert!(!read_late_event(&ledger, "aft").await);
    assert!(!read_late_event(&ledger, "aft").await);
    let health = crate::health::Health::default();
    health.late_results(&ledger);
    let component = health.report().2["components"]["late_results"].clone();
    assert_eq!(
        component,
        json!({"providers":{"aft":{"events":2,"reads":0}}, "reader":{"failures":0,"reason":null}})
    );
    assert_eq!(
        log.events("a provider's late-results stream reader first ran")
            .len(),
        1
    );
    if let Some(path) = std::env::var_os("THALAMUS_RECORD_DIR") {
        std::fs::create_dir_all(&path).unwrap();
        let bytes = format!("{}\n", serde_json::to_string_pretty(&component).unwrap());
        std::fs::write(std::path::Path::new(&path).join("health.json"), bytes).unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn late_bus_wakes_do_not_probe_an_unknown_provider_during_backoff() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    for epoch in 1..=2 {
        provider.refuse(epoch, "unknown_module");
        keep_late_source(&ledger, "prefrontal-core", &format!("head-{epoch}"), || {
            provider.source_for("prefrontal-core", epoch, &format!("head-{epoch}"))
        });
    }
    tokio::task::yield_now().await;
    assert_eq!((provider.opens(1), provider.opens(2)), (1, 0));

    let bus = MemoryBus::default();
    bus.publish();
    bus.deliver(&ledger).await.unwrap();
    bus.deliver(&ledger).await.unwrap();
    assert_eq!((provider.opens(1), provider.opens(2)), (1, 0));
    assert_eq!(bus.state.lock().unwrap().pending.len(), 1);
    assert_eq!(
        late_stream_snapshot(&ledger)["providers"]["prefrontal-core"]["reads"],
        1
    );

    let feed = late_feed(&ledger, "prefrontal-core");
    provider.allow(1);
    provider.allow(2);
    let waiter = feed.wait(
        "msg_1/call_1",
        provider.source_for("prefrontal-core", 2, "caller"),
    );
    tokio::task::yield_now().await;
    assert_eq!(provider.opens(2), 1, "the waiter bypasses backoff");
    drop(waiter);

    bus.deliver(&ledger).await.unwrap();
    assert_eq!(bus.state.lock().unwrap().acks, 1);
    assert_eq!(
        provider.opens(1) + provider.opens(2),
        3,
        "the successful open cleared the provider's backoff"
    );
}

#[derive(Default)]
struct RefusedConnector(std::sync::atomic::AtomicUsize);
#[async_trait]
impl Connector for RefusedConnector {
    async fn bind(&self) -> Result<Box<dyn Reader>, &'static str> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err("bus_reader_bind")
    }
}

#[tokio::test(start_paused = true)]
async fn late_bus_refused_durable_keeps_polling_and_backs_off_once_logged() {
    let log = test_log::Log::default();
    let _guard = log.enter();
    let rig = held_rig().await;
    let connector = Arc::new(RefusedConnector::default());
    let reader = late_events::start(
        rig.ledger.clone(),
        Arc::new(SdkBus::with_connector(connector.clone())),
    );
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(connector.0.load(Ordering::SeqCst), 2);
    let snapshot = late_stream_snapshot(&rig.ledger);
    assert_eq!(snapshot["reader"]["failures"], 2);
    assert_eq!(snapshot["reader"]["reason"], "bus_reader_bind");
    assert_eq!(snapshot["providers"]["prefrontal-core"]["events"], 0);
    assert_eq!(log.events("late-results bus reader unavailable").len(), 1);
    let reads = rig.yielding.named("late_results").len();
    rig.yielding
        .finish("msg_1/call_1", "polling survived the refused durable");
    tokio::time::sleep(LATE_SLOW + Duration::from_secs(1)).await;
    delivered(&rig).await;
    assert!(rig.yielding.named("late_results").len() > reads);
    assert!(rig.notices.0.lock().unwrap()[0]
        .1
        .text
        .contains("polling survived"));
    // The second failure waits ten seconds, not another five-second hot retry.
    assert_eq!(connector.0.load(Ordering::SeqCst), 2);
    reader.abort();
    assert!(reader.await.unwrap_err().is_cancelled());
}
