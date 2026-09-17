use super::*;
use crate::d5_local_transfer::{
    load_custody_requirements, load_redeem_request, CustodyRequirements,
};
use crate::d5_protocol::RedeemResult;
use rusqlite::types::Value;

pub(super) type Database = Vec<(String, Vec<Vec<Value>>)>;

pub(super) fn database(store: &MidStore) -> Database {
    with_domain_txn(store, |conn| {
        let mut schema = conn.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")?;
        let names = schema.query_map([], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        names.into_iter().map(|name| {
            let mut statement = conn.prepare(&format!("SELECT * FROM \"{}\" ORDER BY rowid", name.replace('"', "\"\"")))?;
            let count = statement.column_count();
            let rows = statement.query_map([], |row| (0..count).map(|column| row.get::<_,Value>(column)).collect::<rusqlite::Result<Vec<_>>>())?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((name, rows))
        }).collect()
    }).unwrap()
}

fn sealed(store: &MidStore) -> (D5AttemptRecord, LineageEdge, RedeemResult) {
    let positions = tests::issue(store, 2);
    let attempt = tests::persist_attempt(
        store,
        &tests::attempt("request-winner", "11", "request-allocation", positions),
    )
    .unwrap();
    let receipt = tests::seal(store, &attempt.key, &tests::ticket(1));
    let edge = tests::edge(&attempt, &receipt);
    let result = RedeemResult::Redeemed {
        receipt_id: receipt.receipt_id,
        edge: Box::new(edge.clone()),
        existing: false,
        fence_generation: 6,
        lineage_adopted_from: None,
    };
    (attempt, edge, result)
}

#[test]
fn redeem_without_actual_request_cannot_publish_any_state() {
    let (_directory, _descriptor, store) = tests::new_store();
    let (attempt, edge, result) = sealed(&store);
    let before = database(&store);
    assert_eq!(
        record_redeem_result(&store, &attempt.key, &result).unwrap_err(),
        D5StoreError::Unknown
    );
    assert_eq!(database(&store), before);
    tests::save_redeem_request(&store, &attempt.key, &edge).unwrap();
    record_redeem_result(&store, &attempt.key, &result).unwrap();
    assert!(load_attempt_by_key(&store, &attempt.key)
        .unwrap()
        .unwrap()
        .outstanding_carry
        .is_some());
}

#[test]
fn actual_request_winner_reopens_and_matching_replay_is_idempotent() {
    let (_directory, descriptor, store) = tests::new_store();
    let (attempt, edge, result) = sealed(&store);
    tests::save_redeem_request(&store, &attempt.key, &edge).unwrap();
    let saved = load_redeem_request(&store, &attempt.key).unwrap().unwrap();
    assert_eq!(saved.0, attempt.key);
    assert_eq!(
        saved.1.candidate.as_ref().unwrap().successor_key,
        edge.successor_key
    );
    record_redeem_result(&store, &attempt.key, &result).unwrap();
    let before = database(&store);
    record_redeem_result(&store, &attempt.key, &result).unwrap();
    assert_eq!(database(&store), before);
    drop(store);
    let reopened = MidStore::open(&descriptor).unwrap();
    let before = with_next_lease_fence(before);
    assert_eq!(
        load_redeem_request(&reopened, &attempt.key).unwrap(),
        Some(saved)
    );
    record_redeem_result(&reopened, &attempt.key, &result).unwrap();
    assert_eq!(database(&reopened), before);
    assert!(matches!(
        load_custody_requirements(&reopened, &edge.successor_key, &edge.agent).unwrap(),
        CustodyRequirements::CurrentProof { pending: true, .. }
    ));
}

#[test]
fn wrong_saved_candidate_and_replacement_are_write_free() {
    let (_directory, _descriptor, store) = tests::new_store();
    let (attempt, edge, result) = sealed(&store);
    let mut other = edge.clone();
    other.successor_key = crate::d5_protocol::SessionKey::new("other-successor").unwrap();
    tests::save_redeem_request(&store, &attempt.key, &other).unwrap();
    let before = database(&store);
    assert!(record_redeem_result(&store, &attempt.key, &result).is_err());
    assert_eq!(database(&store), before);
    assert!(tests::save_redeem_request(&store, &attempt.key, &edge).is_err());
    assert_eq!(database(&store), before);
}

#[test]
fn legacy_positive_without_request_is_retained_but_unavailable() {
    let (_directory, descriptor, store) = tests::new_store();
    let (attempt, edge, result) = sealed(&store);
    tests::save_redeem_request(&store, &attempt.key, &edge).unwrap();
    record_redeem_result(&store, &attempt.key, &result).unwrap();
    with_domain_txn(&store, |conn| {
        conn.execute("UPDATE d5_allocations SET redeem_request_json=NULL", [])?;
        Ok(())
    })
    .unwrap();
    let before = database(&store);
    record_redeem_result(&store, &attempt.key, &result).unwrap();
    assert_eq!(database(&store), before);
    assert!(load_custody_requirements(&store, &edge.successor_key, &edge.agent).is_err());
    drop(store);
    let reopened = MidStore::open(&descriptor).unwrap();
    let before = with_next_lease_fence(before);
    assert_eq!(database(&reopened), before);
    assert!(load_custody_requirements(&reopened, &edge.successor_key, &edge.agent).is_err());
    tests::save_redeem_request(&reopened, &attempt.key, &edge).unwrap();
    assert!(matches!(
        load_custody_requirements(&reopened, &edge.successor_key, &edge.agent).unwrap(),
        CustodyRequirements::CurrentProof { .. }
    ));
}

pub(super) fn with_next_lease_fence(mut database: Database) -> Database {
    // Opening a new leased writer advances the commons fencing token, not D5 state.
    let rows = &mut database
        .iter_mut()
        .find(|(name, _)| name == "cortexkit_fence")
        .unwrap()
        .1;
    assert_eq!(rows.len(), 1);
    let Value::Integer(generation) = &mut rows[0][1] else {
        panic!("integer lease fence required")
    };
    *generation += 1;
    database
}

#[test]
fn resolve_redeemed_outcome_cannot_supply_the_missing_authenticated_edge() {
    let (_directory, _descriptor, store) = tests::new_store();
    let (attempt, edge, result) = sealed(&store);
    tests::save_redeem_request(&store, &attempt.key, &edge).unwrap();
    let before = database(&store);
    let resolved = crate::d5_protocol::ResolveResult::Resolved {
        attempt_outcome: Some(AttemptOutcome::Redeemed {
            receipt_id: edge.continuation_identity.receipt_id.clone(),
            successor_key: edge.successor_key.clone(),
        }),
        p_fence: crate::d5_protocol::PFence::Redeemed {
            successor_key: edge.successor_key.clone(),
        },
        fence_generation: 6,
        resolve_generation: 2,
    };
    assert!(record_resolve_result(&store, &attempt.key, &resolved).is_err());
    assert_eq!(database(&store), before);
    assert!(
        load_successor_carry_attempts(&store, &edge.successor_key, &edge.agent)
            .unwrap()
            .is_empty()
    );
    record_redeem_result(&store, &attempt.key, &result).unwrap();
    assert!(matches!(
        load_custody_requirements(&store, &edge.successor_key, &edge.agent).unwrap(),
        CustodyRequirements::CurrentProof { pending: true, .. }
    ));
}

#[test]
fn journal_storage_failure_rolls_back_edge_and_fence_but_keeps_replay_input() {
    let (_directory, _descriptor, store) = tests::new_store();
    let (attempt, edge, result) = sealed(&store);
    tests::save_redeem_request(&store, &attempt.key, &edge).unwrap();
    let saved = load_redeem_request(&store, &attempt.key).unwrap();
    with_domain_txn(&store, |conn| { conn.execute_batch("CREATE TEMP TRIGGER refuse_journal BEFORE UPDATE OF local_transfer_json ON d5_allocations BEGIN SELECT RAISE(ABORT,'journal storage unavailable'); END;")?; Ok(()) }).unwrap();
    let before = database(&store);
    assert!(matches!(
        record_redeem_result(&store, &attempt.key, &result),
        Err(D5StoreError::PersistenceFailed(_))
    ));
    assert_eq!(database(&store), before);
    assert_eq!(load_redeem_request(&store, &attempt.key).unwrap(), saved);
    with_domain_txn(&store, |conn| {
        conn.execute_batch("DROP TRIGGER refuse_journal")?;
        Ok(())
    })
    .unwrap();
    record_redeem_result(&store, &attempt.key, &result).unwrap();
    assert!(matches!(
        load_custody_requirements(&store, &edge.successor_key, &edge.agent).unwrap(),
        CustodyRequirements::CurrentProof { pending: true, .. }
    ));
}

fn scanned_request(
    attempt: &D5AttemptRecord,
    edge: &LineageEdge,
    earlier_anchor: bool,
    scalar: bool,
) -> crate::d5_protocol::RedeemRequest {
    use crate::d5_protocol::{RedeemRequest, SuccessorCandidate};
    let marker = format!(
        "<summary>\nretained summary mc-d5:{}:{}\n</summary>",
        edge.continuation_identity.receipt_id, edge.continuation_identity.recognition_token
    );
    let anchor = &edge.native_continuation_identity;
    assert_eq!(anchor.index, 0);
    let mut messages = Vec::new();
    let mut assigned = Vec::new();
    if earlier_anchor {
        messages.push(serde_json::json!({"role":"assistant", "content":"earlier native anchor"}));
        assigned.push(crate::mid::AssignedMid {
            mid: anchor.mid.to_string(),
            ordinal: anchor.ordinal,
        });
    }
    let content = if scalar {
        serde_json::json!(marker)
    } else {
        serde_json::json!([
            {"type":"text", "text":"preface"},
            {"type":"text", "text":marker}
        ])
    };
    messages.push(serde_json::json!({"role":"user", "content":content}));
    assigned.push(crate::mid::AssignedMid {
        mid: if earlier_anchor {
            "marker-message".to_owned()
        } else {
            anchor.mid.to_string()
        },
        ordinal: anchor.ordinal + u64::from(earlier_anchor),
    });
    let scan = crate::d5_recognition::scan_receipt_markers(&messages, &assigned);
    assert_eq!(
        scan.outcome,
        crate::d5_recognition::ReceiptScanOutcome::SingleMarker
    );
    assert_eq!(
        scan.scanned_identity.as_ref().unwrap().index,
        u64::from(!scalar)
    );
    if earlier_anchor {
        assert_ne!(scan.scanned_identity.as_ref().unwrap().mid, anchor.mid);
        assert_ne!(
            scan.scanned_identity.as_ref().unwrap().ordinal,
            anchor.ordinal
        );
    }
    RedeemRequest {
        predecessor_key: attempt.key.predecessor_key.clone(),
        agent: attempt.key.agent.clone(),
        incarnation: attempt.key.incarnation,
        observation: scan.into_observation(true, None),
        candidate: Some(SuccessorCandidate {
            successor_key: edge.successor_key.clone(),
            native_continuation_identity: anchor.clone(),
            continuation_identity: edge.continuation_identity.clone(),
        }),
    }
}

#[test]
fn real_scanner_coordinates_survive_saved_request_reopen_and_replay() {
    use crate::d5_local_transfer::record_redeem_request;
    for (earlier_anchor, scalar) in [(false, false), (true, false), (true, true)] {
        let (_directory, descriptor, store) = tests::new_store();
        let (attempt, edge, result) = sealed(&store);
        let request = scanned_request(&attempt, &edge, earlier_anchor, scalar);
        let bytes = serde_json::to_vec(&request).unwrap();
        let before = database(&store);
        assert_eq!(
            record_redeem_result(&store, &attempt.key, &result).unwrap_err(),
            D5StoreError::Unknown
        );
        assert_eq!(database(&store), before);
        record_redeem_request(&store, &attempt.key, &request).unwrap();
        let saved = database(&store);
        record_redeem_request(&store, &attempt.key, &request).unwrap();
        assert_eq!(database(&store), saved);
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        let loaded = load_redeem_request(&reopened, &attempt.key)
            .unwrap()
            .unwrap();
        assert_eq!(loaded.0, attempt.key);
        assert_eq!(serde_json::to_vec(&loaded.1).unwrap(), bytes);
        assert_eq!(database(&reopened), with_next_lease_fence(saved));
        record_redeem_result(&reopened, &attempt.key, &result).unwrap();
        let published = database(&reopened);
        record_redeem_request(&reopened, &attempt.key, &request).unwrap();
        record_redeem_result(&reopened, &attempt.key, &result).unwrap();
        assert_eq!(database(&reopened), published);
        drop(reopened);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(
            serde_json::to_vec(
                &load_redeem_request(&reopened, &attempt.key)
                    .unwrap()
                    .unwrap()
                    .1
            )
            .unwrap(),
            bytes
        );
        record_redeem_result(&reopened, &attempt.key, &result).unwrap();
        assert_eq!(database(&reopened), with_next_lease_fence(published));
        assert!(matches!(
            load_custody_requirements(&reopened, &edge.successor_key, &edge.agent).unwrap(),
            CustodyRequirements::CurrentProof { pending: true, .. }
        ));
    }
}

#[test]
fn independent_scan_metadata_and_sealed_anchor_refusals_are_write_free() {
    use crate::d5_local_transfer::record_redeem_request;
    use crate::d5_protocol::{BlockKind, ObservedMarker, RecognitionToken, Role, ScanSource};
    let (_directory, _descriptor, store) = tests::new_store();
    let (attempt, edge, _) = sealed(&store);
    let request = scanned_request(&attempt, &edge, true, false);
    let before = database(&store);
    for case in 0..10 {
        let mut bad = request.clone();
        match case {
            0 => bad.observation.scanned_identity = None,
            1 => bad.observation.scanned_bytes_sha256 = None,
            2 => bad.observation.scanned_role = Some(Role::Assistant),
            3 => bad.observation.native_user_index = Some(1),
            4 => {
                let ObservedMarker::Valid { identity } = &mut bad.observation.observed_markers[0]
                else {
                    unreachable!()
                };
                identity.recognition_token = RecognitionToken::new("baisem2ekvthpcezvk5q").unwrap();
            }
            5 => {
                bad.candidate
                    .as_mut()
                    .unwrap()
                    .native_continuation_identity
                    .index += 1
            }
            6 => bad.observation.scan_source = ScanSource::DirectScalar,
            7 => bad.observation.scanned_kind = Some(BlockKind::Image),
            8 => bad.observation.observed_markers.clear(),
            9 => bad
                .observation
                .observed_markers
                .push(bad.observation.observed_markers[0].clone()),
            _ => unreachable!(),
        }
        assert_eq!(
            record_redeem_request(&store, &attempt.key, &bad).unwrap_err(),
            D5StoreError::SealMaterialMismatch,
            "case {case}"
        );
        assert_eq!(database(&store), before, "case {case}");
    }
    record_redeem_request(&store, &attempt.key, &request).unwrap();
    let before = database(&store);
    let replacement = scanned_request(&attempt, &edge, true, true);
    assert!(record_redeem_request(&store, &attempt.key, &replacement).is_err());
    assert_eq!(database(&store), before);
    assert_eq!(
        load_redeem_request(&store, &attempt.key)
            .unwrap()
            .unwrap()
            .1,
        request
    );
}
