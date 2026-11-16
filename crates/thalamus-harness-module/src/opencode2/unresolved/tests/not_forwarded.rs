use super::*;
use thalamus_harness::contract::MessageId;
use thalamus_harness::ledger::{not_forwarded_causes as causes, HostDeliveryMetadata};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_holder_that_cannot_reach_its_server_records_a_typed_no_forward_proof() {
    let rig = Rig::with_unreachable_server(true).await;
    for id in ["unreachable", "unreachable-again"] {
        let receipt = rig
            .host
            .deliver("head", delivery(id, "never reached the server"))
            .await
            .unwrap();
        assert!(matches!(receipt.state, ReceiptState::NotSent { .. }));
        assert_eq!(
            receipt
                .not_forwarded
                .as_ref()
                .map(|proof| proof.cause.as_str()),
            Some(causes::HOST_UNREACHABLE)
        );
    }
    rig.reattach(2).await;
    let replay = rig
        .host
        .deliver(
            "head",
            delivery("unreachable-again", "never reached the server"),
        )
        .await
        .unwrap();
    assert_eq!(
        replay.not_forwarded.unwrap().cause,
        causes::HOST_UNREACHABLE
    );
    assert!(rig.prompts().is_empty());
    rig.host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_holder_pre_forward_refusal_unknown_to_the_decoder_never_posts_the_prompt() {
    let rig = Rig::new().await;
    let client = rig.host.client().await.unwrap();
    assert!(client
        .prompt(
            "other-session",
            json!({"id":"reserved-subject", "text":"lose"})
        )
        .await
        .is_err());
    let request = delivery("bad-subject", "one accepted prompt");
    {
        let mut ledger = rig.ledger.lock().unwrap();
        ledger.accept(request.clone(), crate::now()).unwrap();
        // Reusing a held operation id for a different session is refused before
        // forwarding. Its code is not one of the decoder's older proofs.
        ledger
            .bind_host_metadata(
                &request.delivery_id,
                HostDeliveryMetadata {
                    encoding: super::super::super::MESSAGE_ENCODING.into(),
                    message_id: MessageId("reserved-subject".into()),
                    part_id: String::new(),
                },
            )
            .unwrap();
    }
    let refused = rig.host.deliver("head", request.clone()).await.unwrap();
    assert_eq!(refused.not_forwarded.unwrap().cause, causes::NOT_FORWARDED);
    assert_eq!(rig.prompts(), ["lose"]);
    rig.reattach(2).await;
    rig.host.deliver("head", request).await.unwrap();
    assert!(
        rig.prompts() == ["lose"],
        "a retired hand-over was posted after reattachment"
    );
    rig.host
        .deliver("head", delivery("valid-retry", "one accepted prompt"))
        .await
        .unwrap();
    assert_eq!(rig.prompts(), ["lose", "one accepted prompt"]);
    rig.host
        .deliver("head", delivery("valid-retry", "one accepted prompt"))
        .await
        .unwrap();
    assert_eq!(rig.prompts(), ["lose", "one accepted prompt"]);
    rig.host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checked_holder_resolution_releases_the_blocked_input_not_the_unknown_earlier_one() {
    let rig = Rig::new().await;
    std::fs::write(rig.markers.join("reads-fail"), "").unwrap();
    std::fs::write(rig.markers.join("absent"), "").unwrap();
    rig.lose_one().await;
    let blocked = rig
        .host
        .deliver("head", delivery("blocked", "after the unknown input"))
        .await
        .unwrap();
    let proof = blocked
        .not_forwarded
        .as_ref()
        .expect("typed blocked refusal");
    assert_eq!(proof.cause, causes::BLOCKED);
    assert_eq!(proof.blocked_by, Some(DeliveryId("lost".into())));
    assert!(!blocked.blocker_resolved);
    assert_eq!(rig.prompts(), ["lose"]);
    rig.reattach(2).await;
    assert_eq!(rig.state("lost"), ReceiptState::OutcomeUnknown);
    assert!(
        !rig.ledger
            .lock()
            .unwrap()
            .record(&DeliveryId("blocked".into()))
            .unwrap()
            .unwrap()
            .blocker_resolved
    );
    std::fs::remove_file(rig.markers.join("reads-fail")).unwrap();
    rig.host.settle_unresolved().await;
    rig.advance(super::super::NOT_LANDED_AFTER + Duration::from_secs(1));
    rig.host.settle_unresolved().await;
    let released = rig
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId("blocked".into()))
        .unwrap()
        .unwrap();
    assert!(
        released.blocker_resolved,
        "only the checked holder answer releases this input"
    );
    assert_eq!(rig.state("lost"), ReceiptState::OutcomeUnknown);
    rig.reattach(3).await;
    assert!(
        rig.ledger
            .lock()
            .unwrap()
            .record(&DeliveryId("blocked".into()))
            .unwrap()
            .unwrap()
            .blocker_resolved
    );
    rig.host
        .deliver("head", delivery("blocked-again", "after the unknown input"))
        .await
        .unwrap();
    rig.host
        .deliver("head", delivery("blocked-again", "after the unknown input"))
        .await
        .unwrap();
    assert_eq!(rig.prompts(), ["lose", "after the unknown input"]);
    assert_eq!(rig.state("lost"), ReceiptState::OutcomeUnknown);
    rig.host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_attachment_is_recorded_not_sent_with_its_permanent_error() {
    let rig = Rig::new().await;
    let f = crate::runner::stand_in::fixture();
    let _ = rig.host.runner.set(Arc::downgrade(&f.runner));
    f.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO harness_runner_upload_send VALUES ('head-ref','unreadable','[\"missing-upload\"]')", [])?;
        Ok(())
    }).unwrap();
    let request = delivery("unreadable", "never forward a partial prompt");
    let receipt = rig.host.deliver("head", request.clone()).await.unwrap();
    assert!(matches!(receipt.state, ReceiptState::NotSent { .. }));
    assert_eq!(
        receipt.run_error.as_deref(),
        Some(thalamus_harness::ledger::ATTACHMENT_UNREADABLE)
    );
    assert!(receipt.not_forwarded.is_none());
    rig.reattach(2).await;
    rig.host.deliver("head", request).await.unwrap();
    assert!(rig.prompts().is_empty());
    rig.host.shutdown().await;
}
