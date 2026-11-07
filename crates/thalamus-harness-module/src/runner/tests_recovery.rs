//! What a module restart's recovery and a closed route leave behind.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};

fn request_frame(channel: u16, corr: u64, body: Value) -> subc_protocol::Frame {
    subc_protocol::Frame::build(
        subc_protocol::FrameType::Request,
        subc_protocol::Flags::new(false, subc_protocol::Priority::Interactive, false),
        channel,
        if channel == 0 { 0 } else { 7 },
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap()
}

/// On a Pi heads module, a compaction provider's `session.entries` over the wire reaches
/// the compaction route's own admission, as on OpenCode 2. The wire used to check the op
/// against Pi's llm-runner op list first and refused it `invalid_params {field: method}`,
/// so the provider could never read a Pi head.
#[tokio::test]
async fn a_pi_heads_module_serves_the_compaction_provider_route_over_the_wire() {
    use subc_protocol::FrameType;
    use subc_transport::write_frame;
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("pi.db"));
    let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let runner = Runner::with_mode_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        BTreeMap::from([("pi".into(), host as Arc<dyn host::Host>)]),
        None,
        Arc::new(|| 1_000_000),
        crate::config::ModuleMode::PiHeads,
    )
    .unwrap();
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let control = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Arc::new(crate::health::Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    write_frame(
        &mut daemon,
        &request_frame(
            0,
            1,
            json!({"op":"route.bind","route_channel":7,"epoch":7,
                "target":{"kind":"management_surface","module_id":"thalamus-pi"},
                "identity":{"harness":"pi","session":"pi-head"},
                "principal":{"kind":"reserved","module_id":"magic-context"},
                "role_versions":{"compaction-runner":"v1"}}),
        ),
    )
    .await
    .unwrap();
    let bound = rx.recv().await.unwrap();
    assert_eq!(
        bound.header.ty,
        FrameType::Response,
        "route.bind was refused"
    );
    write_frame(
        &mut daemon,
        &request_frame(7, 2, json!({"method":"session.entries","params":{}})),
    )
    .await
    .unwrap();
    let answer = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("no answer to session.entries")
        .unwrap();
    let body: Value = serde_json::from_slice(&answer.body).unwrap();
    assert_ne!(
        (body["code"].as_str(), body["detail"]["field"].as_str()),
        (Some("invalid_params"), Some("method")),
        "the Pi heads wire refused the compaction op itself: {body}"
    );
    drop(daemon);
    let _ = control.await;
}

/// A prompt handed over before a restart and never stored may still be held by the host
/// to run later, as OpenCode 2 parks prompts in a session's inbox. Recovery asks the host
/// to withdraw it before counting the send as not sent, so it never runs after all; while
/// the host can't be asked, the send stays unresolved.
#[tokio::test]
async fn recovery_withdraws_an_unstored_prompt_the_host_still_holds() {
    let mut f = fixture();
    *f.host.park_next_delivery.lock().unwrap() = true;
    f.call(&owner(), "session.send", send("parked", "handoff"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let receipt = |f: &Fixture| {
        let sends: Vec<SendRecord> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
        f.ledger
            .lock()
            .unwrap()
            .record(&thalamus_harness::contract::DeliveryId(
                sends[0].delivery_id.clone(),
            ))
            .unwrap()
            .unwrap()
    };
    let message = receipt(&f).host_metadata.unwrap().message_id.0;
    assert!(f.host.parked.lock().unwrap().contains(&message));
    *f.host.fail_withdraw.lock().unwrap() = true;
    f.host.forget();
    f.restart();
    let _ = f.runner.recover().await;
    assert_eq!(
        receipt(&f).state,
        thalamus_harness::ledger::ReceiptState::OutcomeUnknown,
        "a prompt the host may still run is not counted as not sent"
    );
    assert!(f.host.parked.lock().unwrap().contains(&message));

    *f.host.fail_withdraw.lock().unwrap() = false;
    f.host.forget();
    f.restart();
    f.runner.recover().await.unwrap();
    assert!(
        f.host.parked.lock().unwrap().is_empty(),
        "the held prompt was withdrawn"
    );
    assert!(matches!(
        receipt(&f).state,
        thalamus_harness::ledger::ReceiptState::NotSent { .. }
    ));
    let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
    assert_eq!(runs[0].state, "interrupted");
}

/// A route that closes ends the `session.subscribe` streams opened on it. A stream on a
/// quiet session sends nothing, so without that it held its place until the module
/// restarted, and every app or core restart left more behind until the module refused
/// every new request `bounded runner queue full`.
#[tokio::test]
async fn a_closed_route_ends_its_subscriptions() {
    use subc_protocol::FrameType;
    use subc_transport::write_frame;
    let f = fixture();
    let core = owner();
    f.call(&core, "session.send", send("hello", "first"))
        .await
        .unwrap();
    let session_ref = core.session_ref().unwrap();
    let (mut module, mut daemon) = tokio::io::duplex(1 << 20);
    let (tx, mut rx) = tokio::sync::mpsc::channel(256);
    let runner = f.runner.clone();
    let control = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Arc::new(crate::health::Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    let bind = |channel: u16| {
        json!({"op":"route.bind","route_channel":channel,"epoch":7,
            "target":{"kind":"management_surface","module_id":"thalamus-harness"},
            "identity":core.identity, "principal":core.principal, "scope":core.stamp})
    };
    write_frame(&mut daemon, &request_frame(0, 1, bind(7)))
        .await
        .unwrap();
    assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);
    const STREAMS: u64 = 40;
    for corr in 0..STREAMS {
        write_frame(
            &mut daemon,
            &request_frame(
                7,
                100 + corr,
                json!({"method":"session.subscribe","params":{"from":"live"}}),
            ),
        )
        .await
        .unwrap();
    }
    let listening = || {
        f.runner
            .live_events
            .lock()
            .unwrap()
            .get(&session_ref)
            .map_or(0, |state| state.subscribers())
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while listening() < STREAMS as usize {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the subscriptions did not open");
    let closed = subc_protocol::Frame::build(
        FrameType::Push,
        subc_protocol::Flags::new(false, subc_protocol::Priority::Interactive, false),
        0,
        0,
        2,
        serde_json::to_vec(&json!({"op":"route.closed","channels":[7]})).unwrap(),
    )
    .unwrap();
    write_frame(&mut daemon, &closed).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while listening() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} subscriptions outlived their route", listening()));
    // A request on a new route is served, not refused for a full queue.
    write_frame(&mut daemon, &request_frame(0, 3, bind(8)))
        .await
        .unwrap();
    let head = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let frame = rx.recv().await.unwrap();
            if frame.header.channel == 8 {
                return frame;
            }
            if frame.header.channel == 0 && frame.header.corr == 3 {
                write_frame(
                    &mut daemon,
                    &request_frame(8, 4, json!({"method":"session.head","params":{}})),
                )
                .await
                .unwrap();
            }
        }
    })
    .await
    .expect("no answer to session.head");
    assert_eq!(
        head.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&head.body)
    );
    drop(daemon);
    let _ = control.await;
}
