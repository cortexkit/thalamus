use super::*;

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
