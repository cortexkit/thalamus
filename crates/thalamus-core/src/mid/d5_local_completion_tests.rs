fn observed(held: &HeldReceipt) -> Vec<crate::d5_returned::ReturnedMessageViewV1> {
    frozen_pass(held)
        .1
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
        .collect()
}

#[test]
fn local_complete_authorization_is_atomic_and_never_sets_origin_mc_discharge() {
    use crate::d5_authorization::{authorize_normal_send, AuthorizationResult};
    use crate::d5_local_transfer::{
        load_custody_requirements, prevalidate_pass, CustodyRequirements,
    };
    use std::time::{Duration, Instant};
    let fixture = transfer_fixture(2);
    let boot = super::local_authorization_tests::register(&fixture.store, "descendant");
    let before_origin = load_attempt_by_key(&fixture.store, &fixture.origin.key)
        .unwrap()
        .unwrap();
    let origin_proof = load_accepted_carry(&fixture.store, &fixture.origin.key).unwrap();
    let mut proof = load_accepted_carry(&fixture.store, &fixture.target.key)
        .unwrap()
        .unwrap()
        .proof;
    // Change the proof's row version and unit digests before forcing a later SQL
    // write to fail. The rollback assertion must detect a proof saved too early;
    // writing the unchanged old proof would make that transaction bug invisible.
    proof.row_version = 8;
    proof.projection_digest.row_version = 8;
    let unit = &mut proof.projection_digest.units[0];
    unit.sha256 = crate::d5_protocol::unit_projection_digest("u1", 8, b"red");
    proof.members[0].validation = CarryMemberValidationV1::Projected {
        unit: unit.unit.clone(),
        row_version: 8,
        sha256: unit.sha256.clone(),
    };
    proof.projection_digest.sha256 = crate::d5_protocol::aggregate_projection_digest(
        8,
        &[crate::d5_protocol::AggregateUnit {
            unit: "u1",
            kind: &unit.kind,
            coverage: &unit.coverage,
            bytes: b"red",
        }],
    );
    let returned = observed(&fixture.target);
    let bytes = bytes::Bytes::from(serde_json::to_vec(&returned).unwrap());
    let (body, record, estimate) =
        super::local_authorization_tests::body(&fixture.store, &boot, "descendant", bytes.clone());
    let before = super::local_transfer_tests::database(&fixture.store);
    assert!(authorize_normal_send(
        &fixture.store,
        &boot,
        super::local_authorization_tests::prepare(
            body,
            4,
            Instant::now() + Duration::from_secs(30)
        ),
        None
    )
    .is_err());
    assert_eq!(
        super::local_transfer_tests::database(&fixture.store),
        before
    );
    let pass = prevalidate_pass(
        &fixture.store,
        fixture.target.key.clone(),
        proof.clone(),
        returned.clone(),
        None,
        &bytes,
        1_048_576,
    )
    .unwrap();
    let body =
        crate::d5_authorization::CheckedBody::new(bytes.clone(), estimate.clone(), record.clone())
            .unwrap();
    with_domain_txn(&fixture.store, |conn| { conn.execute_batch("CREATE TEMP TRIGGER fail_authorization BEFORE UPDATE OF current_binding ON d5_ordinary_heads BEGIN SELECT RAISE(ABORT,'storage fault after completion'); END;")?; Ok(()) }).unwrap();
    assert!(authorize_normal_send(
        &fixture.store,
        &boot,
        super::local_authorization_tests::prepare(
            body,
            4,
            Instant::now() + Duration::from_secs(30)
        ),
        Some(pass)
    )
    .is_err());
    assert_eq!(
        super::local_transfer_tests::database(&fixture.store),
        before
    );
    with_domain_txn(&fixture.store, |conn| {
        conn.execute_batch("DROP TRIGGER fail_authorization")?;
        Ok(())
    })
    .unwrap();
    let pass = prevalidate_pass(
        &fixture.store,
        fixture.target.key.clone(),
        proof,
        returned,
        None,
        &bytes,
        1_048_576,
    )
    .unwrap();
    let body = crate::d5_authorization::CheckedBody::new(bytes, estimate, record).unwrap();
    assert!(matches!(
        authorize_normal_send(
            &fixture.store,
            &boot,
            super::local_authorization_tests::prepare(
                body,
                4,
                Instant::now() + Duration::from_secs(30)
            ),
            Some(pass)
        )
        .unwrap(),
        AuthorizationResult::Authorized(_)
    ));
    assert_eq!(
        load_attempt_by_key(&fixture.store, &fixture.origin.key).unwrap(),
        Some(before_origin)
    );
    assert_eq!(
        load_accepted_carry(&fixture.store, &fixture.origin.key).unwrap(),
        origin_proof
    );
    assert_eq!(
        load_custody_requirements(
            &fixture.store,
            &fixture.target.key.predecessor_key,
            &fixture.target.key.agent
        )
        .unwrap(),
        CustodyRequirements::None
    );
    assert!(matches!(
        load_custody_requirements(
            &fixture.store,
            &fixture.target.edge.successor_key,
            &fixture.target.key.agent
        )
        .unwrap(),
        CustodyRequirements::CurrentProof { pending: false, .. }
    ));
    let after = super::local_transfer_tests::database(&fixture.store);
    drop(boot);
    drop(fixture.store);
    let reopened = MidStore::open(&fixture.descriptor).unwrap();
    assert_eq!(
        super::local_transfer_tests::database(&reopened),
        super::local_transfer_tests::with_next_lease_fence(after)
    );
    assert_eq!(
        load_custody_requirements(
            &reopened,
            &fixture.target.key.predecessor_key,
            &fixture.target.key.agent
        )
        .unwrap(),
        CustodyRequirements::None
    );
}

#[test]
fn omitted_original_member_blocks_but_keeps_positive_edge_and_all_custody() {
    use crate::d5_local_transfer::{
        load_custody_requirements, prevalidate_pass, CustodyRequirements,
    };
    let fixture = transfer_fixture(1);
    let before = super::local_transfer_tests::database(&fixture.store);
    let proof = load_accepted_carry(&fixture.store, &fixture.target.key)
        .unwrap()
        .unwrap()
        .proof;
    assert!(prevalidate_pass(
        &fixture.store,
        fixture.target.key.clone(),
        proof,
        observed(&fixture.target),
        None,
        b"body",
        1_048_576
    )
    .is_err());
    assert!(matches!(
        load_custody_requirements(
            &fixture.store,
            &fixture.target.edge.successor_key,
            &fixture.target.key.agent
        )
        .unwrap(),
        CustodyRequirements::Unavailable { .. }
    ));
    let target = load_attempt_by_key(&fixture.store, &fixture.target.key)
        .unwrap()
        .unwrap();
    assert_eq!(target.redeemed_edge, Some(fixture.target.edge.clone()));
    assert!(!target.outstanding_carry.unwrap().discharged);
    assert_eq!(
        super::local_transfer_tests::database(&fixture.store),
        before
    );
}

fn complete_fixture(fixture: &TransferFixture) {
    use crate::d5_authorization::{authorize_normal_send, AuthorizationResult};
    let boot = super::local_authorization_tests::register(&fixture.store, "descendant");
    let returned = observed(&fixture.target);
    let bytes = bytes::Bytes::from(serde_json::to_vec(&returned).unwrap());
    let proof = load_accepted_carry(&fixture.store, &fixture.target.key)
        .unwrap()
        .unwrap()
        .proof;
    let pass = crate::d5_local_transfer::prevalidate_pass(
        &fixture.store,
        fixture.target.key.clone(),
        proof,
        returned,
        None,
        &bytes,
        1_048_576,
    )
    .unwrap();
    let (body, _, _) =
        super::local_authorization_tests::body(&fixture.store, &boot, "descendant", bytes);
    let prepared = super::local_authorization_tests::prepare(
        body,
        4,
        std::time::Instant::now() + std::time::Duration::from_secs(30),
    );
    assert!(matches!(
        authorize_normal_send(&fixture.store, &boot, prepared, Some(pass)).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
}

#[test]
fn complete_boundary_missing_original_roster_refuses_without_writes() {
    use crate::d5_local_transfer::{load_custody_requirements, CustodyRequirements};
    let fixture = transfer_fixture(2);
    complete_fixture(&fixture);
    let original = with_domain_txn(&fixture.store, |conn| {
        let (allocation, _, _) = allocation_for_key(conn, &fixture.target.key)?;
        let json: String = conn.query_row(
            "SELECT local_transfer_json FROM d5_allocations WHERE allocation_id=?1",
            [&allocation],
            |row| row.get(0),
        )?;
        let mut damaged: serde_json::Value = serde_json::from_str(&json)?;
        damaged["origins"] = serde_json::json!([]);
        damaged["required_allocations"] = serde_json::json!([]);
        conn.execute(
            "UPDATE d5_allocations SET local_transfer_json=?2 WHERE allocation_id=?1",
            params![allocation, damaged.to_string()],
        )?;
        Ok((allocation, json))
    })
    .unwrap();
    let before = super::local_transfer_tests::database(&fixture.store);
    let result = load_custody_requirements(
        &fixture.store,
        &fixture.target.edge.successor_key,
        &fixture.target.key.agent,
    );
    assert!(matches!(
        result,
        Err(_) | Ok(CustodyRequirements::Unavailable { .. })
    ));
    assert_eq!(
        super::local_transfer_tests::database(&fixture.store),
        before
    );
    with_domain_txn(&fixture.store, |conn| {
        conn.execute(
            "UPDATE d5_allocations SET local_transfer_json=?2 WHERE allocation_id=?1",
            params![original.0, original.1],
        )?;
        Ok(())
    })
    .unwrap();
    assert!(matches!(
        load_custody_requirements(
            &fixture.store,
            &fixture.target.edge.successor_key,
            &fixture.target.key.agent
        )
        .unwrap(),
        CustodyRequirements::CurrentProof { pending: false, .. }
    ));
}

#[test]
fn complete_boundary_keeps_current_proof_then_mc_discharge_needs_no_pass() {
    use crate::d5_authorization::{authorize_normal_send, AuthorizationResult};
    use crate::d5_local_transfer::{
        load_custody_requirements, prevalidate_pass, CustodyRequirements,
    };
    let fixture = transfer_fixture(2);
    complete_fixture(&fixture);
    let mut proof = load_accepted_carry(&fixture.store, &fixture.target.key)
        .unwrap()
        .unwrap()
        .proof;
    proof.row_version = 8;
    proof.projection_digest.row_version = 8;
    let unit = &mut proof.projection_digest.units[0];
    unit.coverage.end = 1;
    unit.sha256 = crate::d5_protocol::unit_projection_digest("u1", 8, b"red");
    for member in &mut proof.members {
        member.validation = CarryMemberValidationV1::Projected {
            unit: unit.unit.clone(),
            row_version: 8,
            sha256: unit.sha256.clone(),
        };
    }
    proof.coverage_proof = vec![CoverageProofV1::Discharged {
        by: DischargeByV1::Reduction {
            units: vec![unit.unit.clone()],
        },
    }];
    proof.projection_digest.sha256 = crate::d5_protocol::aggregate_projection_digest(
        8,
        &[crate::d5_protocol::AggregateUnit {
            unit: "u1",
            kind: &unit.kind,
            coverage: &unit.coverage,
            bytes: b"red",
        }],
    );
    let mut returned = observed(&fixture.target);
    returned.truncate(1);
    let bytes = bytes::Bytes::from(serde_json::to_vec(&returned).unwrap());
    let boot = super::local_authorization_tests::register(&fixture.store, "descendant");
    let pass = prevalidate_pass(
        &fixture.store,
        fixture.target.key.clone(),
        proof.clone(),
        returned.clone(),
        None,
        &bytes,
        1_048_576,
    )
    .unwrap();
    let (body, _, _) =
        super::local_authorization_tests::body(&fixture.store, &boot, "descendant", bytes);
    let prepared = super::local_authorization_tests::prepare(
        body,
        4,
        std::time::Instant::now() + std::time::Duration::from_secs(30),
    );
    assert!(matches!(
        authorize_normal_send(&fixture.store, &boot, prepared, Some(pass)).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
    assert_eq!(
        load_custody_requirements(
            &fixture.store,
            &fixture.target.edge.successor_key,
            &fixture.target.key.agent
        )
        .unwrap(),
        CustodyRequirements::None
    );
    let accepted = load_accepted_carry(&fixture.store, &fixture.target.key).unwrap();
    let before = super::local_transfer_tests::database(&fixture.store);
    returned[0].blocks[0].bytes = b"wrong".to_vec();
    assert!(
        super::accept_carry_pass(&fixture.store, &fixture.target.key, &proof, &returned, None)
            .is_err()
    );
    assert_eq!(
        super::local_transfer_tests::database(&fixture.store),
        before
    );
    let (body, _, _) = super::local_authorization_tests::body(
        &fixture.store,
        &boot,
        "descendant",
        bytes::Bytes::from_static(b"ordinary after discharge"),
    );
    let prepared = super::local_authorization_tests::prepare(
        body,
        4,
        std::time::Instant::now() + std::time::Duration::from_secs(30),
    );
    assert!(matches!(
        authorize_normal_send(&fixture.store, &boot, prepared, None).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
    assert_eq!(
        load_accepted_carry(&fixture.store, &fixture.target.key).unwrap(),
        accepted
    );
}

#[test]
fn unexpected_equal_byte_origin_cannot_enlarge_a_complete_boundary() {
    use crate::d5_local_transfer::{load_custody_requirements, CustodyRequirements};
    let fixture = transfer_fixture(2);
    complete_fixture(&fixture);
    let late = hold_receipt(
        &fixture.store,
        ReceiptSetup {
            predecessor: "p2",
            successor: "successor",
            attempt_id: "late-origin",
            receipt_id: "2f5c2d7e-1234-4abc-8def-0123456789ab",
            inherited: None,
        },
    );
    assert_ne!(late.sealed.receipt_id, fixture.origin.sealed.receipt_id);
    assert_eq!(
        late.sealed.manifest.as_ref().unwrap().messages[0].blocks[0].source,
        fixture.origin.sealed.manifest.as_ref().unwrap().messages[0].blocks[0].source
    );
    let before = super::local_transfer_tests::database(&fixture.store);
    let result = load_custody_requirements(
        &fixture.store,
        &fixture.target.edge.successor_key,
        &fixture.target.key.agent,
    );
    assert!(matches!(
        result,
        Err(_) | Ok(CustodyRequirements::Unavailable { .. })
    ));
    assert_eq!(
        super::local_transfer_tests::database(&fixture.store),
        before
    );
    assert!(
        !load_attempt_by_key(&fixture.store, &late.key)
            .unwrap()
            .unwrap()
            .outstanding_carry
            .unwrap()
            .discharged
    );
    assert!(
        !load_attempt_by_key(&fixture.store, &fixture.origin.key)
            .unwrap()
            .unwrap()
            .outstanding_carry
            .unwrap()
            .discharged
    );
}

#[test]
fn complete_boundary_stops_history_decoding_but_requires_original_references_and_current_pass() {
    use crate::d5_local_transfer::{
        load_custody_requirements, prevalidate_pass, CustodyRequirements,
    };
    let fixture = transfer_fixture(2);
    complete_fixture(&fixture);
    with_domain_txn(&fixture.store, |conn| {
        let (allocation, _, _) = allocation_for_key(conn, &fixture.origin.key)?;
        conn.execute("UPDATE d5_allocations SET local_transfer_json='unavailable historical journal' WHERE allocation_id=?1", [allocation])?;
        Ok(())
    }).unwrap();
    assert!(matches!(
        load_custody_requirements(
            &fixture.store,
            &fixture.target.edge.successor_key,
            &fixture.target.key.agent
        )
        .unwrap(),
        CustodyRequirements::CurrentProof { pending: false, .. }
    ));
    let returned = observed(&fixture.target);
    let bytes = serde_json::to_vec(&returned).unwrap();
    let proof = load_accepted_carry(&fixture.store, &fixture.target.key)
        .unwrap()
        .unwrap()
        .proof;
    assert!(prevalidate_pass(
        &fixture.store,
        fixture.target.key.clone(),
        proof.clone(),
        returned.clone(),
        None,
        &bytes,
        1_048_576
    )
    .is_ok());
    let retained = with_domain_txn(&fixture.store, |conn| {
        let (allocation, _, _) = allocation_for_key(conn, &fixture.origin.key)?;
        let receipt: String = conn.query_row(
            "SELECT sealed_receipt_json FROM d5_allocations WHERE allocation_id=?1",
            [&allocation],
            |row| row.get(0),
        )?;
        conn.execute(
            "UPDATE d5_allocations SET sealed_receipt_json=NULL WHERE allocation_id=?1",
            [&allocation],
        )?;
        Ok((allocation, receipt))
    })
    .unwrap();
    let before = super::local_transfer_tests::database(&fixture.store);
    assert_eq!(
        load_custody_requirements(
            &fixture.store,
            &fixture.target.edge.successor_key,
            &fixture.target.key.agent
        )
        .unwrap(),
        CustodyRequirements::Unavailable {
            reason: "transfer bindings or frozen roster unavailable".to_owned()
        }
    );
    assert_eq!(
        super::local_transfer_tests::database(&fixture.store),
        before
    );
    let boot = super::local_authorization_tests::register(&fixture.store, "descendant");
    let (body, _, _) = super::local_authorization_tests::body(
        &fixture.store,
        &boot,
        "descendant",
        bytes::Bytes::from(bytes.clone()),
    );
    let prepared = super::local_authorization_tests::prepare(
        body,
        4,
        std::time::Instant::now() + std::time::Duration::from_secs(30),
    );
    let before_authorization = super::local_transfer_tests::database(&fixture.store);
    assert!(matches!(
        crate::d5_authorization::authorize_normal_send(&fixture.store, &boot, prepared, None),
        Err(D5StoreError::PreservationUnavailable(_))
    ));
    assert_eq!(
        super::local_transfer_tests::database(&fixture.store),
        before_authorization
    );
    with_domain_txn(&fixture.store, |conn| {
        conn.execute(
            "UPDATE d5_allocations SET sealed_receipt_json=?2 WHERE allocation_id=?1",
            params![retained.0, retained.1],
        )?;
        Ok(())
    })
    .unwrap();
    assert!(prevalidate_pass(
        &fixture.store,
        fixture.target.key.clone(),
        proof,
        returned,
        None,
        &bytes,
        1_048_576
    )
    .is_ok());
}

#[test]
fn null_completion_is_pending_and_missing_completion_is_corrupt_not_ready() {
    use crate::d5_local_transfer::{load_custody_requirements, CustodyRequirements};
    let fixture = transfer_fixture(2);
    complete_fixture(&fixture);
    let (allocation, original) = with_domain_txn(&fixture.store, |conn| {
        let (allocation, _, _) = allocation_for_key(conn, &fixture.target.key)?;
        let json: String = conn.query_row(
            "SELECT local_transfer_json FROM d5_allocations WHERE allocation_id=?1",
            [&allocation],
            |row| row.get(0),
        )?;
        Ok((allocation, json))
    })
    .unwrap();
    let mut pending: serde_json::Value = serde_json::from_str(&original).unwrap();
    pending["completion"] = serde_json::Value::Null;
    with_domain_txn(&fixture.store, |conn| {
        conn.execute(
            "UPDATE d5_allocations SET local_transfer_json=?2 WHERE allocation_id=?1",
            params![allocation, pending.to_string()],
        )?;
        Ok(())
    })
    .unwrap();
    assert!(matches!(
        load_custody_requirements(
            &fixture.store,
            &fixture.target.edge.successor_key,
            &fixture.target.key.agent
        )
        .unwrap(),
        CustodyRequirements::CurrentProof { pending: true, .. }
    ));
    pending.as_object_mut().unwrap().remove("completion");
    with_domain_txn(&fixture.store, |conn| {
        conn.execute(
            "UPDATE d5_allocations SET local_transfer_json=?2 WHERE allocation_id=?1",
            params![allocation, pending.to_string()],
        )?;
        Ok(())
    })
    .unwrap();
    let before = super::local_transfer_tests::database(&fixture.store);
    assert!(load_custody_requirements(
        &fixture.store,
        &fixture.target.edge.successor_key,
        &fixture.target.key.agent
    )
    .is_err());
    assert_eq!(
        super::local_transfer_tests::database(&fixture.store),
        before
    );
    with_domain_txn(&fixture.store, |conn| {
        conn.execute(
            "UPDATE d5_allocations SET local_transfer_json=?2 WHERE allocation_id=?1",
            params![allocation, original],
        )?;
        Ok(())
    })
    .unwrap();
    assert!(matches!(
        load_custody_requirements(
            &fixture.store,
            &fixture.target.edge.successor_key,
            &fixture.target.key.agent
        )
        .unwrap(),
        CustodyRequirements::CurrentProof { pending: false, .. }
    ));
}

fn fixture_tool_block(kind: &BlockKind) -> serde_json::Value {
    match kind {
        BlockKind::ToolUse => {
            serde_json::json!({"type":"tool_use","id":"call","name":"lookup","input":{"q":"x"}})
        }
        BlockKind::ToolResult => {
            serde_json::json!({"type":"tool_result","tool_use_id":"call","content":"value"})
        }
        _ => panic!("a tool block is required"),
    }
}

fn fixture_block_bytes(block: &ManifestBlockV1) -> Vec<u8> {
    if block.applied_unit.is_some() {
        return b"red".to_vec();
    }
    if block.kind == BlockKind::Text {
        return if block.served.sha256.as_str() == SERVED_RED {
            b"red".to_vec()
        } else {
            b"tail\n".to_vec()
        };
    }
    let raw = serde_json::value::RawValue::from_string(fixture_tool_block(&block.kind).to_string())
        .unwrap();
    crate::d5_normalize::normalize_provider_block(
        if block.kind == BlockKind::ToolUse {
            "assistant"
        } else {
            "user"
        },
        &raw,
    )
    .unwrap()
    .bytes
}

fn tool_manifest(manifest: &mut ManifestV1) {
    let addresses = manifest
        .messages
        .iter()
        .map(|message| BlockIdentity {
            mid: message.native_mid.clone(),
            index: 0,
            ordinal: message.ordinal,
        })
        .collect::<Vec<_>>();
    let arc = NativeToolArc {
        tool_use_id: "call".to_owned(),
        use_identity: Some(addresses[0].clone()),
        result_identity: Some(addresses[1].clone()),
    };
    for (index, message) in manifest.messages.iter_mut().enumerate() {
        message.role = if index == 0 {
            Role::Assistant
        } else {
            Role::User
        };
        let block = &mut message.blocks[0];
        block.kind = if index == 0 {
            BlockKind::ToolUse
        } else {
            BlockKind::ToolResult
        };
        block.applied_unit = None;
        block.tool_links = vec![arc.clone()];
        let bytes = fixture_block_bytes(block);
        let mut source = (bytes.len() as u64).to_be_bytes().to_vec();
        source.extend_from_slice(&bytes);
        block.source = crate::d5_protocol::ManifestBlockSource {
            len: bytes.len() as u64,
            sha256: Digest::from_hash(&Sha256::digest(crate::d5_protocol::domain_preimage(
                "mc.d5.block.source.v1",
                1,
                &source,
            ))),
        };
        block.served = crate::d5_protocol::ManifestBlockSource {
            len: bytes.len() as u64,
            sha256: served_digest(&bytes),
        };
    }
}

#[test]
fn normalized_tool_arcs_require_exact_ids_membership_and_resolved_endpoints() {
    for defect in [
        "none",
        "unresolved",
        "id",
        "missing",
        "duplicate",
        "dangling",
        "reversed",
        "source",
    ] {
        let (directory, descriptor, store) = tests::new_store();
        let origin = hold_receipt_with_manifest(
            &store,
            ReceiptSetup {
                predecessor: "p",
                successor: "successor",
                attempt_id: "tool-origin",
                receipt_id: "0f5c2d7e-1234-4abc-8def-0123456789ab",
                inherited: None,
            },
            |manifest| {
                tool_manifest(manifest);
                if defect == "unresolved" {
                    for message in &mut manifest.messages {
                        message.blocks[0].tool_links[0].use_identity = None;
                    }
                }
            },
        );
        let target = hold_receipt_with_manifest(
            &store,
            ReceiptSetup {
                predecessor: "successor",
                successor: "descendant",
                attempt_id: "tool-target",
                receipt_id: "1f5c2d7e-1234-4abc-8def-0123456789ab",
                inherited: Some((&origin, 2)),
            },
            |manifest| {
                tool_manifest(manifest);
                match defect {
                    "none" => {}
                    "unresolved" => {
                        for message in &mut manifest.messages {
                            message.blocks[0].tool_links[0].use_identity = None;
                        }
                    }
                    "id" => {
                        manifest.messages[0].blocks[0].tool_links[0].tool_use_id =
                            "substituted".to_owned()
                    }
                    "missing" => manifest.messages[0].blocks[0].tool_links.clear(),
                    "duplicate" => {
                        let arc = manifest.messages[0].blocks[0].tool_links[0].clone();
                        manifest.messages[0].blocks[0].tool_links.push(arc);
                    }
                    "dangling" => {
                        manifest.messages[0].blocks[0].tool_links[0]
                            .result_identity
                            .as_mut()
                            .unwrap()
                            .index = 99
                    }
                    "reversed" => {
                        let arc = &mut manifest.messages[0].blocks[0].tool_links[0];
                        std::mem::swap(&mut arc.use_identity, &mut arc.result_identity);
                    }
                    "source" => manifest.messages[0].blocks[0].source.len += 1,
                    _ => unreachable!(),
                }
            },
        );
        let (proof, returned) = frozen_pass(&target);
        accept_carry_pass(&store, &target.key, &proof, &returned, None).unwrap();
        let fixture = TransferFixture {
            _directory: directory,
            descriptor,
            store,
            origin,
            target,
        };
        if matches!(defect, "none" | "unresolved") {
            complete_fixture(&fixture);
        } else {
            let before = super::local_transfer_tests::database(&fixture.store);
            let result = crate::d5_local_transfer::prevalidate_pass(
                &fixture.store,
                fixture.target.key.clone(),
                proof,
                observed(&fixture.target),
                None,
                b"body",
                1_048_576,
            );
            assert!(
                result.is_err(),
                "{defect} must not complete original custody"
            );
            assert_eq!(
                super::local_transfer_tests::database(&fixture.store),
                before
            );
        }
    }
}

fn fresh_tool_origin(store: &MidStore) -> HeldReceipt {
    let positions = tests::issue(store, 2);
    let old = tests::persist_attempt(
        store,
        &tests::attempt(
            "released-tools",
            "11",
            "released-tools-allocation",
            positions.clone(),
        ),
    )
    .unwrap();
    let ticket = tests::ticket(1);
    bind_ticket_cas(store, &old.key, &ticket).unwrap();
    let mut old_receipt = tests::sealed_receipt(
        &load_attempt_by_key(store, &old.key).unwrap().unwrap(),
        &ticket,
    );
    tool_manifest(old_receipt.manifest.as_mut().unwrap());
    bind_fixture_archive(&mut old_receipt);
    super::release_allocation_tests::record_seal(store, &old.key, &old_receipt, 5).unwrap();
    close_alias(store, &old.key, &old.key.attempt_id).unwrap();
    revoke_to_never_send(store, &old.key, &old_receipt.receipt_id).unwrap();
    tests::record_released(store, &old.key, &old_receipt.receipt_id).unwrap();
    let scope = AttemptScope::from_key(&old.key);
    record_restart_fence(
        store,
        &scope,
        &ResolveResult::Resolved {
            attempt_outcome: None,
            p_fence: PFence::None,
            fence_generation: 7,
            resolve_generation: 2,
        },
    )
    .unwrap();
    let registration = register_ingress_boot(store, &scope, "boot").unwrap();
    record_ingress_ownership(
        store,
        &IngressOwnership {
            scope,
            boot_id: registration.boot_id,
            watermark: registration.durable_watermark,
            sequence_seen: 2,
            ownership_id: "fresh-owner".to_owned(),
            fence_generation: 7,
            acquired_at_ms: 11,
        },
    )
    .unwrap();
    let mut proposal = tests::attempt("fresh-tools", "11", "fresh-tools-allocation", positions);
    proposal.fence_generation = 7;
    proposal.ingress_ownership_id = "fresh-owner".to_owned();
    proposal.created_at_ms = 11;
    proposal.updated_at_ms = 11;
    let fresh = persist_attempt(store, &proposal, tests::limits()).unwrap();
    let ticket = tests::ticket(2);
    bind_ticket_cas(store, &fresh.key, &ticket).unwrap();
    let mut sealed = super::release_allocation_tests::fresh_receipt(
        store,
        &fresh.key,
        &ticket,
        (
            "3f5c2d7e-1234-4abc-8def-0123456789ab",
            "baisem2ekvthpcezvk5q",
        ),
        1,
        8,
    );
    tool_manifest(sealed.manifest.as_mut().unwrap());
    bind_fixture_archive(&mut sealed);
    super::release_allocation_tests::record_seal(store, &fresh.key, &sealed, 8).unwrap();
    let retry = crate::d5_protocol::RetryIdentity::new("fresh-tools-reply").unwrap();
    acquire_send_authority(
        store,
        &fresh.key,
        &ticket,
        &sealed,
        &fresh.key.attempt_id,
        &retry,
    )
    .unwrap();
    complete_send_retry(store, &fresh.key, &retry).unwrap();
    let edge = tests::edge(&fresh, &sealed);
    tests::save_redeem_request(store, &fresh.key, &edge).unwrap();
    record_redeem_result(
        store,
        &fresh.key,
        &RedeemResult::Redeemed {
            receipt_id: sealed.receipt_id.clone(),
            edge: Box::new(edge.clone()),
            existing: false,
            fence_generation: 9,
            lineage_adopted_from: None,
        },
    )
    .unwrap();
    HeldReceipt {
        key: fresh.key,
        sealed,
        edge,
    }
}

#[test]
fn manifest_address_join_is_independent_of_preserved_source_identity_after_release() {
    for wrong_join in [false, true] {
        let (directory, descriptor, store) = tests::new_store();
        let origin = fresh_tool_origin(&store);
        let original = &origin.sealed.manifest.as_ref().unwrap().messages[0];
        assert_ne!(
            original.native_mid,
            original.blocks[0].predecessor_identity.mid
        );
        assert_eq!(
            original.ordinal,
            original.blocks[0].predecessor_identity.ordinal
        );
        let target = hold_receipt_with_manifest(
            &store,
            ReceiptSetup {
                predecessor: "successor",
                successor: "descendant",
                attempt_id: "joined-tools",
                receipt_id: "4f5c2d7e-1234-4abc-8def-0123456789ab",
                inherited: Some((&origin, 2)),
            },
            |manifest| {
                tool_manifest(manifest);
                if wrong_join {
                    for (index, message) in manifest.messages.iter_mut().enumerate() {
                        let ManifestProvenance::InheritedFrom {
                            origin_identity, ..
                        } = &mut message.blocks[0].provenance
                        else {
                            unreachable!()
                        };
                        *origin_identity = origin.sealed.manifest.as_ref().unwrap().messages[index]
                            .blocks[0]
                            .predecessor_identity
                            .clone();
                    }
                }
            },
        );
        for (before, after) in origin
            .sealed
            .manifest
            .as_ref()
            .unwrap()
            .messages
            .iter()
            .zip(&target.sealed.manifest.as_ref().unwrap().messages)
        {
            assert_eq!(
                before.blocks[0].predecessor_identity,
                after.blocks[0].predecessor_identity
            );
            assert_ne!(before.blocks[0].tool_links, after.blocks[0].tool_links);
        }
        let (proof, returned) = frozen_pass(&target);
        accept_carry_pass(&store, &target.key, &proof, &returned, None).unwrap();
        let fixture = TransferFixture {
            _directory: directory,
            descriptor,
            store,
            origin,
            target,
        };
        if wrong_join {
            let before = super::local_transfer_tests::database(&fixture.store);
            assert!(crate::d5_local_transfer::prevalidate_pass(
                &fixture.store,
                fixture.target.key.clone(),
                proof,
                observed(&fixture.target),
                None,
                b"body",
                1_048_576
            )
            .is_err());
            assert_eq!(
                super::local_transfer_tests::database(&fixture.store),
                before
            );
        } else {
            complete_fixture(&fixture);
        }
    }
}

fn current_reduction(held: &HeldReceipt, name: &str) -> (CarryProjectionV1, Vec<NativeMessage>) {
    let (mut proof, returned) = frozen_pass(held);
    proof.row_version = 7;
    let unit = UnitRecordV1 {
        unit: UnitKey::new(name).unwrap(),
        kind: UnitKindV1::Reduction,
        coverage: UnitCoverageV1 { start: 0, end: 0 },
        locator: Some(UnitLocatorV1 {
            mid: returned[0].mid.clone(),
            index: 0,
        }),
        sha256: crate::d5_protocol::unit_projection_digest(name, 7, &returned[0].blocks[0].bytes),
    };
    proof.members[0].validation = CarryMemberValidationV1::Projected {
        unit: unit.unit.clone(),
        row_version: 7,
        sha256: unit.sha256.clone(),
    };
    proof.projection_digest = ProjectionDigestV1 {
        row_version: 7,
        sha256: crate::d5_protocol::aggregate_projection_digest(
            7,
            &[crate::d5_protocol::AggregateUnit {
                unit: name,
                kind: &unit.kind,
                coverage: &unit.coverage,
                bytes: &returned[0].blocks[0].bytes,
            }],
        ),
        units: vec![unit],
    };
    (proof, returned)
}

#[test]
fn applied_transitions_require_current_witness_even_for_unchanged_unit_and_bytes() {
    for (prior_applied, next_unit, witness) in [
        (false, None, false),
        (false, Some("u1"), true),
        (true, Some("u1"), true),
        (true, Some("u2"), true),
        (true, Some("u1"), false),
        (true, None, false),
    ] {
        let (directory, descriptor, store) = tests::new_store();
        let origin = hold_receipt_with_manifest(
            &store,
            ReceiptSetup {
                predecessor: "p",
                successor: "successor",
                attempt_id: "transition-origin",
                receipt_id: "0f5c2d7e-1234-4abc-8def-0123456789ab",
                inherited: None,
            },
            |manifest| {
                if prior_applied {
                    let block = &mut manifest.messages[0].blocks[0];
                    block.applied_unit = Some(UnitKey::new("u1").unwrap());
                    block.served.len = 3;
                    block.served.sha256 = Digest::new(SERVED_RED).unwrap();
                }
            },
        );
        if prior_applied {
            seed_recorded_projection(&store, &origin);
        }
        let target = hold_receipt_with_manifest(
            &store,
            ReceiptSetup {
                predecessor: "successor",
                successor: "descendant",
                attempt_id: "transition-target",
                receipt_id: "1f5c2d7e-1234-4abc-8def-0123456789ab",
                inherited: Some((&origin, 2)),
            },
            |manifest| {
                let block = &mut manifest.messages[0].blocks[0];
                block.applied_unit = next_unit.map(|name| UnitKey::new(name).unwrap());
                if next_unit.is_none() {
                    block.served = origin.sealed.manifest.as_ref().unwrap().messages[0].blocks[0]
                        .served
                        .clone();
                }
            },
        );
        let (proof, returned) = if witness {
            current_reduction(&target, next_unit.unwrap())
        } else {
            frozen_pass(&target)
        };
        accept_carry_pass(&store, &target.key, &proof, &returned, None).unwrap();
        let fixture = TransferFixture {
            _directory: directory,
            descriptor,
            store,
            origin,
            target,
        };
        if (prior_applied && next_unit.is_none()) || (next_unit.is_some() && !witness) {
            let before = super::local_transfer_tests::database(&fixture.store);
            assert!(crate::d5_local_transfer::prevalidate_pass(
                &fixture.store,
                fixture.target.key.clone(),
                proof,
                observed(&fixture.target),
                None,
                b"body",
                1_048_576
            )
            .is_err());
            assert_eq!(
                super::local_transfer_tests::database(&fixture.store),
                before
            );
            if let Some(name) = next_unit {
                let (repair, returned) = current_reduction(&fixture.target, name);
                accept_carry_pass(
                    &fixture.store,
                    &fixture.target.key,
                    &repair,
                    &returned,
                    None,
                )
                .unwrap();
                complete_fixture(&fixture);
            }
        } else {
            complete_fixture(&fixture);
        }
    }
}

#[test]
fn valid_descendant_proof_cannot_repair_unavailable_pending_ancestry() {
    use crate::d5_authorization::{authorize_normal_send, AuthorizationResult};
    use crate::d5_local_transfer::{
        load_custody_requirements, prevalidate_pass, CustodyRequirements,
    };
    for ancestor_complete in [false, true] {
        let fixture = transfer_fixture(2);
        if ancestor_complete {
            complete_fixture(&fixture);
        }
        let descendant = hold_receipt(
            &fixture.store,
            ReceiptSetup {
                predecessor: "descendant",
                successor: "great-descendant",
                attempt_id: "third-receipt",
                receipt_id: "5f5c2d7e-1234-4abc-8def-0123456789ab",
                inherited: Some((&fixture.target, 2)),
            },
        );
        seed_recorded_projection(&fixture.store, &descendant);
        let proof = load_accepted_carry(&fixture.store, &descendant.key)
            .unwrap()
            .unwrap()
            .proof;
        let returned = observed(&descendant);
        let bytes = bytes::Bytes::from(serde_json::to_vec(&returned).unwrap());
        let pass = prevalidate_pass(
            &fixture.store,
            descendant.key.clone(),
            proof,
            returned,
            None,
            &bytes,
            1_048_576,
        )
        .unwrap();
        let boot = super::local_authorization_tests::register(&fixture.store, "great-descendant");
        let (body, _, _) = super::local_authorization_tests::body(
            &fixture.store,
            &boot,
            "great-descendant",
            bytes,
        );
        let prepared = super::local_authorization_tests::prepare(
            body,
            4,
            std::time::Instant::now() + std::time::Duration::from_secs(30),
        );
        let before = super::local_transfer_tests::database(&fixture.store);
        let result = authorize_normal_send(&fixture.store, &boot, prepared, Some(pass));
        if ancestor_complete {
            assert!(matches!(
                result.unwrap(),
                AuthorizationResult::Authorized(_)
            ));
        } else {
            assert!(matches!(
                result,
                Err(D5StoreError::PreservationUnavailable(_))
            ));
            assert_eq!(
                super::local_transfer_tests::database(&fixture.store),
                before
            );
            assert!(matches!(
                load_custody_requirements(
                    &fixture.store,
                    &descendant.edge.successor_key,
                    &descendant.key.agent
                )
                .unwrap(),
                CustodyRequirements::Unavailable { .. }
            ));
        }
    }
}

#[test]
fn sealing_and_releasing_r2_do_not_transfer_r1_or_publish_an_edge() {
    use crate::d5_local_transfer::{load_custody_requirements, CustodyRequirements};
    let (_directory, _descriptor, store) = tests::new_store();
    let origin = hold_receipt(
        &store,
        ReceiptSetup {
            predecessor: "p",
            successor: "successor",
            attempt_id: "seal-origin",
            receipt_id: "0f5c2d7e-1234-4abc-8def-0123456789ab",
            inherited: None,
        },
    );
    seed_recorded_projection(&store, &origin);
    let original = snapshot(&store, &[&origin]);
    let sealed = hold_receipt_mode(
        &store,
        ReceiptSetup {
            predecessor: "successor",
            successor: "descendant",
            attempt_id: "sealed-only",
            receipt_id: "1f5c2d7e-1234-4abc-8def-0123456789ab",
            inherited: Some((&origin, 2)),
        },
        1,
        |_| {},
        false,
    );
    assert_eq!(snapshot(&store, &[&origin]), original);
    assert!(load_attempt_by_key(&store, &sealed.key)
        .unwrap()
        .unwrap()
        .redeemed_edge
        .is_none());
    assert_eq!(
        load_custody_requirements(&store, &sealed.edge.successor_key, &sealed.key.agent).unwrap(),
        CustodyRequirements::None
    );
    assert!(matches!(
        load_custody_requirements(&store, &origin.edge.successor_key, &origin.key.agent).unwrap(),
        CustodyRequirements::CurrentProof { .. }
    ));
    close_alias(&store, &sealed.key, &sealed.key.attempt_id).unwrap();
    revoke_to_never_send(&store, &sealed.key, &sealed.sealed.receipt_id).unwrap();
    tests::record_released(&store, &sealed.key, &sealed.sealed.receipt_id).unwrap();
    assert_eq!(snapshot(&store, &[&origin]), original);
    let proof = load_accepted_carry(&store, &origin.key)
        .unwrap()
        .unwrap()
        .proof;
    let mut returned = frozen_pass(&origin).1;
    returned[0].blocks[0].bytes = b"red".to_vec();
    accept_carry_pass(&store, &origin.key, &proof, &returned, None).unwrap();
    assert_eq!(snapshot(&store, &[&origin]), original);
    assert!(
        load_successor_carry_attempts(&store, &sealed.edge.successor_key, &sealed.key.agent)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn seeded_cycle_cannot_authorize_again_at_the_redeemed_original_scope() {
    use crate::d5_authorization::{
        authorize_normal_send, register_owner_boot, LeaseBootRegistration,
    };
    let fixture = transfer_fixture(2);
    complete_fixture(&fixture);
    // R47 forbids this closing edge remotely. Retain the contradictory positive
    // as imported-state coverage and prove it cannot reopen ordinary authority.
    let closing = hold_receipt(
        &fixture.store,
        ReceiptSetup {
            predecessor: "descendant",
            successor: "p",
            attempt_id: "closing-cycle",
            receipt_id: "6f5c2d7e-1234-4abc-8def-0123456789ab",
            inherited: Some((&fixture.target, 2)),
        },
    );
    seed_recorded_projection(&fixture.store, &closing);
    let proof = load_accepted_carry(&fixture.store, &closing.key)
        .unwrap()
        .unwrap()
        .proof;
    let returned = observed(&closing);
    let bytes = bytes::Bytes::from(serde_json::to_vec(&returned).unwrap());
    let pass = crate::d5_local_transfer::prevalidate_pass(
        &fixture.store,
        closing.key.clone(),
        proof,
        returned,
        None,
        &bytes,
        1_048_576,
    )
    .unwrap();
    let registration = LeaseBootRegistration::new(
        &fixture.store,
        super::local_authorization_tests::allocator(),
    )
    .unwrap();
    let boot = register_owner_boot(
        &fixture.store,
        AttemptScope::from_key(&fixture.origin.key),
        &registration,
    )
    .unwrap();
    let (body, _, _) = super::local_authorization_tests::body_for_incarnation(
        &fixture.store,
        &boot,
        "p",
        bytes,
        1,
        6,
    );
    let prepared = super::local_authorization_tests::prepare(
        body,
        6,
        std::time::Instant::now() + std::time::Duration::from_secs(30),
    );
    let before = super::local_transfer_tests::database(&fixture.store);
    assert!(matches!(
        authorize_normal_send(&fixture.store, &boot, prepared, Some(pass)),
        Err(D5StoreError::NewerUnusable)
    ));
    assert_eq!(
        super::local_transfer_tests::database(&fixture.store),
        before
    );
    assert_eq!(
        load_attempt_by_key(&fixture.store, &closing.key)
            .unwrap()
            .unwrap()
            .redeemed_edge,
        Some(closing.edge)
    );
}

#[test]
fn static_conflict_and_unavailable_evidence_have_distinct_sanitized_refusal_causes() {
    use crate::d5_authorization::authorize_normal_send;
    use crate::d5_local_transfer::{
        load_custody_requirements, prevalidate_pass, CustodyRequirements,
    };
    let mut causes = Vec::new();
    for defect in ["blocked", "missing", "corrupt"] {
        let fixture = transfer_fixture(2);
        let returned = observed(&fixture.target);
        let bytes = bytes::Bytes::from(serde_json::to_vec(&returned).unwrap());
        let proof = load_accepted_carry(&fixture.store, &fixture.target.key)
            .unwrap()
            .unwrap()
            .proof;
        let pass = prevalidate_pass(
            &fixture.store,
            fixture.target.key.clone(),
            proof,
            returned,
            None,
            &bytes,
            1_048_576,
        )
        .unwrap();
        let boot = super::local_authorization_tests::register(&fixture.store, "descendant");
        let (body, _, _) =
            super::local_authorization_tests::body(&fixture.store, &boot, "descendant", bytes);
        let prepared = super::local_authorization_tests::prepare(
            body,
            4,
            std::time::Instant::now() + std::time::Duration::from_secs(30),
        );
        with_domain_txn(&fixture.store, |conn| {
            if defect == "blocked" {
                let (allocation, _, _) = allocation_for_key(conn, &fixture.target.key)?;
                let json: String = conn.query_row(
                    "SELECT local_transfer_json FROM d5_allocations WHERE allocation_id=?1",
                    [&allocation],
                    |row| row.get(0),
                )?;
                let mut journal: serde_json::Value = serde_json::from_str(&json)?;
                journal["blocked"] = serde_json::json!(
                    "sensitive imported detail: ../../private/source token=do-not-return"
                );
                conn.execute(
                    "UPDATE d5_allocations SET local_transfer_json=?2 WHERE allocation_id=?1",
                    params![allocation, journal.to_string()],
                )?;
            } else {
                let (allocation, _, _) = allocation_for_key(conn, &fixture.origin.key)?;
                let receipt = (defect == "corrupt")
                    .then_some("sensitive malformed receipt token=do-not-return");
                conn.execute(
                    "UPDATE d5_allocations SET sealed_receipt_json=?2 WHERE allocation_id=?1",
                    params![allocation, receipt],
                )?;
            }
            Ok(())
        })
        .unwrap();
        let before = super::local_transfer_tests::database(&fixture.store);
        let expected = if defect == "blocked" {
            "recorded static custody conflict"
        } else {
            "transfer bindings or frozen roster unavailable"
        };
        assert_eq!(
            load_custody_requirements(
                &fixture.store,
                &fixture.target.edge.successor_key,
                &fixture.target.key.agent
            )
            .unwrap(),
            CustodyRequirements::Unavailable {
                reason: expected.to_owned()
            }
        );
        assert_eq!(
            super::local_transfer_tests::database(&fixture.store),
            before
        );
        let Err(D5StoreError::PreservationUnavailable(reason)) =
            authorize_normal_send(&fixture.store, &boot, prepared, Some(pass))
        else {
            panic!("{defect} must refuse without authority even with a valid prepared proof")
        };
        assert_eq!(reason, expected);
        assert!(!reason.contains("sensitive") && !reason.contains("do-not-return"));
        assert_eq!(
            super::local_transfer_tests::database(&fixture.store),
            before
        );
        causes.push(reason);
    }
    assert_ne!(causes[0], causes[1]);
    assert_eq!(causes[1], causes[2]);
}
