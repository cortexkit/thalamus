#[test]
fn either_winning_alias_has_one_saved_request_and_one_pending_obligation() {
    use crate::d5_local_transfer::{
        load_custody_requirements, load_redeem_request, CustodyRequirements,
    };
    for later_wins in [false, true] {
        let (_directory, descriptor, store) = tests::new_store();
        let (a, ia) = admit(&store, "a", 2, 4);
        let (b, ib) = admit(&store, "b", 3, 4);
        bind_ticket_cas(&store, &a.key, &tests::ticket(1)).unwrap();
        bind_ticket_cas(&store, &b.key, &tests::ticket(2)).unwrap();
        let (winner, ingress, observer) = if later_wins {
            (&b, &ib, &a)
        } else {
            (&a, &ia, &b)
        };
        let receipt = receipt_for(&store, winner, ingress, &[&a.key, &b.key]);
        publish(&store, &winner.key, receipt.clone(), 5).unwrap();
        publish(&store, &observer.key, receipt.clone(), 5).unwrap();
        let edge = tests::edge(winner, &receipt);
        tests::save_redeem_request(&store, &observer.key, &edge).unwrap();
        assert_eq!(
            load_redeem_request(&store, &observer.key)
                .unwrap()
                .unwrap()
                .0,
            winner.key
        );
        let saved = super::local_transfer_tests::database(&store);
        tests::save_redeem_request(&store, &winner.key, &edge).unwrap();
        assert_eq!(super::local_transfer_tests::database(&store), saved);
        let result = crate::d5_protocol::RedeemResult::Redeemed {
            receipt_id: receipt.receipt_id.clone(),
            edge: Box::new(edge.clone()),
            existing: false,
            fence_generation: 6,
            lineage_adopted_from: None,
        };
        record_redeem_result(&store, &observer.key, &result).unwrap();
        let before = super::local_transfer_tests::database(&store);
        record_redeem_result(&store, &winner.key, &result).unwrap();
        assert_eq!(super::local_transfer_tests::database(&store), before);
        assert_eq!(
            load_successor_carry_attempts(&store, &edge.successor_key, &edge.agent)
                .unwrap()
                .len(),
            2
        );
        assert!(matches!(
            load_custody_requirements(&store, &edge.successor_key, &edge.agent).unwrap(),
            CustodyRequirements::CurrentProof { pending: true, .. }
        ));
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(
            super::local_transfer_tests::database(&reopened),
            super::local_transfer_tests::with_next_lease_fence(before)
        );
        assert_eq!(
            load_redeem_request(&reopened, &a.key).unwrap(),
            load_redeem_request(&reopened, &b.key).unwrap()
        );
        let proof = super::final_audit_tests::frozen_proof(&receipt, &edge, 1);
        let returned = super::final_audit_tests::returned_messages(&receipt)
            .into_iter()
            .map(|message| crate::d5_returned::ReturnedMessageViewV1 {
                harness_id: Some(message.mid),
                ordinal: Some(message.ordinal),
                synthetic: false,
                role: message.role,
                blocks: message
                    .blocks
                    .into_iter()
                    .map(|block| crate::d5_returned::ReturnedBlockV1 {
                        index: block.index,
                        kind: block.kind,
                        bytes: block.bytes,
                    })
                    .collect(),
            })
            .collect::<Vec<_>>();
        let bytes = bytes::Bytes::from(serde_json::to_vec(&returned).unwrap());
        let pass = crate::d5_local_transfer::prevalidate_pass(
            &reopened,
            b.key.clone(),
            proof,
            returned,
            None,
            &bytes,
            1_048_576,
        )
        .unwrap();
        let boot =
            super::local_authorization_tests::register(&reopened, edge.successor_key.as_str());
        let (body, _, _) = super::local_authorization_tests::body(
            &reopened,
            &boot,
            edge.successor_key.as_str(),
            bytes,
        );
        let prepared = super::local_authorization_tests::prepare(
            body,
            4,
            std::time::Instant::now() + std::time::Duration::from_secs(30),
        );
        assert!(matches!(
            crate::d5_authorization::authorize_normal_send(&reopened, &boot, prepared, Some(pass))
                .unwrap(),
            crate::d5_authorization::AuthorizationResult::Authorized(_)
        ));
    }
}
