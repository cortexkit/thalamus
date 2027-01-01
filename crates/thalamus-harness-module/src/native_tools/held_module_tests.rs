#[tokio::test(start_paused = true)]
async fn an_explicit_tool_call_opens_even_when_the_idle_feed_skips_the_role() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(ScopedProvider::default());
    let mut scope = tests::scope();
    scope.epoch = 1;
    let lane = Lane::freeze(
        provider.clone(),
        ledger.clone(),
        scope,
        &tests::selections(),
        SessionBind::new(tool_harness(), "head"),
    )
    .await
    .unwrap();
    let catalog_opens = provider.opens(1);
    provider.refuse(1, "module_removed");
    let watch = provider.catalog.watch_for_test();
    watch.send_replace(Some(Ok(aft_listing(false))));
    let feed = late_feed(&ledger, "aft");
    keep_late_source(&ledger, "aft", "head", || provider.source(1));
    wait_for_feed_pass(&feed, 1).await;
    assert_eq!(provider.opens(1), catalog_opens);

    let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let outcome = lane
        .execute(
            NoticeTarget::Host(host, "key".into()),
            session("head"),
            "read",
            "call-1",
            json!({"filePath":"README.md"}),
        )
        .await;
    assert!(matches!(outcome, Outcome::ProviderUnavailable { provider, .. } if provider == "aft"));
    assert_eq!(provider.opens(1), catalog_opens + 1);
}

/// A cancel that arrives while a call's route is still opening stops the call: it never
/// reaches its provider, and it ends cancelled.
#[tokio::test]
async fn a_cancel_while_the_route_opens_stops_the_call() {
    let (_root, ledger) = tests::freeze_ledger();
    let provider = Arc::new(SlowOpen {
        armed: Default::default(),
        opening: Default::default(),
        open: tokio::sync::Semaphore::new(0),
        calls: Default::default(),
    });
    let lane = Lane::freeze(
        provider.clone(),
        ledger.clone(),
        tests::scope(),
        &tests::selections(),
        SessionBind::new(tool_harness(), "s1"),
    )
    .await
    .unwrap();
    provider
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let host: Arc<dyn crate::runner::host::Host> =
        Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let call = {
        let lane = lane.clone();
        tokio::spawn(async move {
            lane.execute(
                NoticeTarget::Host(host, "key".into()),
                session("s1"),
                "bash",
                "call-1",
                json!({"command": "true"}),
            )
            .await
        })
    };
    provider.opening.notified().await;
    lane.cancel("call-1", Stop::Other).await;
    provider.open.add_permits(1);
    let outcome = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the call didn't end")
        .unwrap();
    assert_eq!(outcome, Outcome::Cancelled);
    assert!(
        provider.calls.lock().unwrap().is_empty(),
        "the cancelled call reached its provider"
    );
}
