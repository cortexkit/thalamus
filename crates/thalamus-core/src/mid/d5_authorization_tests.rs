use super::*;
use crate::d5_authorization::*;
use crate::d5_protocol::{
    CapacityEstimateV1, CapacityEstimatorIdentity, CapacityFit, Known, ReserveRecord,
    ReserveSource, TokenUnits,
};
use crate::ingress::IngressAllocator;
use bytes::Bytes;
use hyper as http;
use std::{
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

pub(super) fn allocator() -> Arc<IngressAllocator> {
    static ALLOCATOR: OnceLock<Arc<IngressAllocator>> = OnceLock::new();
    Arc::clone(ALLOCATOR.get_or_init(|| Arc::new(IngressAllocator::new())))
}

pub(super) fn register(store: &MidStore, predecessor: &str) -> OwnerBootBinding {
    register_incarnation(store, predecessor, 1)
}

fn register_incarnation(store: &MidStore, predecessor: &str, incarnation: u64) -> OwnerBootBinding {
    let scope = AttemptScope {
        predecessor_key: predecessor.to_owned(),
        agent: "agent".to_owned(),
        incarnation,
    };
    record_restart_fence(
        store,
        &scope,
        &crate::d5_protocol::ResolveResult::Resolved {
            attempt_outcome: None,
            p_fence: crate::d5_protocol::PFence::None,
            fence_generation: 4,
            resolve_generation: 1,
        },
    )
    .unwrap();
    let registration = LeaseBootRegistration::new(store, allocator()).unwrap();
    register_owner_boot(store, scope, &registration).unwrap()
}

pub(super) fn body_for_incarnation(
    store: &MidStore,
    boot: &OwnerBootBinding,
    predecessor: &str,
    bytes: Bytes,
    incarnation: u64,
    generation: u64,
) -> (
    CheckedBody,
    crate::d5_protocol::EnvelopeRecordV1,
    CapacityEstimateV1,
) {
    let stamp = allocator().allocate().unwrap();
    let mut record = tests::envelope(
        stamp.request_sequence,
        &stamp.boot_id,
        &format!("request-{}", stamp.request_sequence),
    );
    record.incarnation = incarnation;
    record.system_bytes = crate::d5_protocol::KnownBytes::present(b"system".to_vec());
    record.tools_bytes = crate::d5_protocol::KnownBytes::present(b"tools".to_vec());
    record.predecessor_key = crate::d5_protocol::SessionKey::new(predecessor).unwrap();
    let mut envelope_payload = (bytes.len() as u64).to_be_bytes().to_vec();
    envelope_payload.extend_from_slice(&bytes);
    record.request_sha256 = Digest::from_hash(&Sha256::digest(
        crate::d5_protocol::domain_preimage("mc.d5.envelope-request.v1", 1, &envelope_payload),
    ));
    let estimate = CapacityEstimateV1 {
        schema_version: 1,
        body_sha256: Digest::from_hash(&Sha256::digest(&bytes)),
        body_bytes: bytes.len() as u64,
        model: record.model.clone(),
        geometry_wire: record.geometry.clone(),
        reserve_accounting: record.reserve_accounting.clone(),
        estimator: CapacityEstimatorIdentity {
            identity: "mc-tokenizer".to_owned(),
            version: "core-fixture".to_owned(),
        },
        x: 1,
        reserve: Known::Known {
            value: ReserveRecord {
                model: record.model.clone(),
                tokens: 2,
                source: ReserveSource::Config,
                units: TokenUnits::Tokens,
            },
        },
        soft_bounded: record.geometry.usable_soft.min(record.geometry.usable_hard),
        fit: CapacityFit::Fits,
    };
    record_ingress_ownership(
        store,
        &IngressOwnership {
            scope: AttemptScope {
                predecessor_key: record.predecessor_key.to_string(),
                agent: record.agent.to_string(),
                incarnation: record.incarnation,
            },
            boot_id: record.gateway_boot_id.to_string(),
            watermark: boot.ingress_causal_base(),
            sequence_seen: record.ingress_sequence,
            ownership_id: record.request_id.to_string(),
            fence_generation: generation,
            acquired_at_ms: i64::try_from(stamp.request_observed_at_ms).unwrap(),
        },
    )
    .unwrap();
    envelope_mark_pending(store, &record, boot.envelope_epoch()).unwrap();
    (
        CheckedBody::new(bytes, estimate.clone(), record.clone()).unwrap(),
        record,
        estimate,
    )
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

#[test]
fn ordinary_no_proof_authorization_owns_body_and_duplicate_has_no_token() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let bytes = Bytes::from_static(b"{\"messages\":[]}");
    let (checked, record, estimate) = body(&store, &boot, "ordinary", bytes.clone());
    assert_ne!(record.request_sha256, estimate.body_sha256);
    let result = authorize_normal_send(
        &store,
        &boot,
        super::local_authorization_tests::prepare(checked, 4, deadline()),
        None,
    )
    .unwrap();
    let AuthorizationResult::Authorized(token) = result else {
        panic!("first commit must grant one live capability")
    };
    drop(token);
    let duplicate = CheckedBody::new(bytes, estimate, record.clone()).unwrap();
    assert!(matches!(
        authorize_normal_send(
            &store,
            &boot,
            super::local_authorization_tests::prepare(duplicate, 4, deadline()),
            None
        )
        .unwrap(),
        AuthorizationResult::AlreadyAuthorized
    ));
    assert_eq!(
        load_latest_envelope(&store, &EnvelopeScope::from_record(&record)).unwrap(),
        Some(record)
    );
}

#[test]
fn authorization_storage_abort_rolls_back_head_and_envelope() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let bytes = Bytes::from_static(b"body");
    let (checked, record, estimate) = body(&store, &boot, "ordinary", bytes.clone());
    with_domain_txn(&store, |conn| {
        conn.execute_batch("CREATE TEMP TRIGGER refuse_head BEFORE UPDATE OF current_binding ON d5_ordinary_heads BEGIN SELECT RAISE(ABORT,'storage fault'); END;")?;
        Ok(())
    }).unwrap();
    let before = super::local_transfer_tests::database(&store);
    assert!(authorize_normal_send(
        &store,
        &boot,
        super::local_authorization_tests::prepare(checked, 4, deadline()),
        None
    )
    .is_err());
    assert_eq!(super::local_transfer_tests::database(&store), before);
    with_domain_txn(&store, |conn| {
        conn.execute_batch("DROP TRIGGER refuse_head")?;
        Ok(())
    })
    .unwrap();
    let checked = CheckedBody::new(bytes, estimate, record).unwrap();
    assert!(matches!(
        authorize_normal_send(
            &store,
            &boot,
            super::local_authorization_tests::prepare(checked, 4, deadline()),
            None
        )
        .unwrap(),
        AuthorizationResult::Authorized(_)
    ));
}

#[test]
fn changed_body_expired_deadline_and_foreign_allocator_grant_no_authority() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let (checked, record, estimate) =
        body(&store, &boot, "ordinary", Bytes::from_static(b"original"));
    let before = super::local_transfer_tests::database(&store);
    assert!(CheckedBody::new(Bytes::from_static(b"tampered"), estimate, record).is_err());
    assert!(authorize_normal_send(
        &store,
        &boot,
        super::local_authorization_tests::prepare(checked, 4, Instant::now()),
        None
    )
    .is_err());
    assert!(LeaseBootRegistration::new(
        &store,
        Arc::new(IngressAllocator::with_boot_id(
            allocator().boot_id().to_string()
        ))
    )
    .is_err());
    assert_eq!(super::local_transfer_tests::database(&store), before);
    let (valid, _, _) = body(&store, &boot, "ordinary", Bytes::from_static(b"valid"));
    assert!(matches!(
        authorize_normal_send(
            &store,
            &boot,
            super::local_authorization_tests::prepare(valid, 4, deadline()),
            None
        )
        .unwrap(),
        AuthorizationResult::Authorized(_)
    ));
}

#[test]
fn higher_sequence_retires_exact_binding_without_minting_old_authority() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let (older, record, estimate) = body(&store, &boot, "ordinary", Bytes::from_static(b"old"));
    let AuthorizationResult::Authorized(old_token) = authorize_normal_send(
        &store,
        &boot,
        super::local_authorization_tests::prepare(older, 4, deadline()),
        None,
    )
    .unwrap() else {
        panic!("positive control")
    };
    let (newer, latest, _) = body(&store, &boot, "ordinary", Bytes::from_static(b"new"));
    assert!(matches!(
        authorize_normal_send(
            &store,
            &boot,
            super::local_authorization_tests::prepare(newer, 4, deadline()),
            None
        )
        .unwrap(),
        AuthorizationResult::Authorized(_)
    ));
    let before = super::local_transfer_tests::database(&store);
    let retired = CheckedBody::new(Bytes::from_static(b"old"), estimate, record).unwrap();
    assert!(authorize_normal_send(
        &store,
        &boot,
        super::local_authorization_tests::prepare(retired, 4, deadline()),
        None
    )
    .is_err());
    assert_eq!(super::local_transfer_tests::database(&store), before);
    drop(old_token);
    let head = authorization_attribution(&store, &latest.predecessor_key, &latest.agent).unwrap();
    assert!(
        matches!(head, AuthorizationAttribution::Current(binding) if binding.envelope_id == latest.envelope_id && binding.request_id == latest.request_id && binding.request_sequence == latest.ingress_sequence)
    );
    with_domain_txn(&store, |conn| {
        let count: i64 = conn.query_row("SELECT count(*) FROM d5_ordinary_heads", [], |row| {
            row.get(0)
        })?;
        assert_eq!(count, 1);
        Ok(())
    })
    .unwrap();
}

#[test]
fn outer_commit_failure_returns_no_capability_and_preserves_pending() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let bytes = Bytes::from_static(b"commit-failure");
    let (checked, record, estimate) = body(&store, &boot, "ordinary", bytes.clone());
    with_domain_txn(&store, |conn| {
        let enabled: i64 = conn.query_row("PRAGMA foreign_keys", [], |row| row.get(0))?;
        assert_eq!(enabled, 1, "commit-failure control requires real foreign-key enforcement");
        conn.execute_batch("CREATE TEMP TABLE commit_parent(id INTEGER PRIMARY KEY); CREATE TEMP TABLE commit_child(id INTEGER REFERENCES commit_parent(id) DEFERRABLE INITIALLY DEFERRED); CREATE TEMP TRIGGER fail_at_commit AFTER UPDATE OF current_binding ON d5_ordinary_heads BEGIN INSERT INTO commit_child VALUES(999); END;")?;
        Ok(())
    }).unwrap();
    let before = super::local_transfer_tests::database(&store);
    assert!(matches!(
        authorize_normal_send(
            &store,
            &boot,
            super::local_authorization_tests::prepare(checked, 4, deadline()),
            None
        ),
        Err(D5StoreError::PersistenceFailed(_))
    ));
    assert_eq!(super::local_transfer_tests::database(&store), before);
    with_domain_txn(&store, |conn| {
        conn.execute_batch("DROP TRIGGER fail_at_commit")?;
        Ok(())
    })
    .unwrap();
    let checked = CheckedBody::new(bytes, estimate, record).unwrap();
    assert!(matches!(
        authorize_normal_send(
            &store,
            &boot,
            super::local_authorization_tests::prepare(checked, 4, deadline()),
            None
        )
        .unwrap(),
        AuthorizationResult::Authorized(_)
    ));
}

pub(super) fn prepare(
    body: CheckedBody,
    generation: u64,
    deadline: Instant,
) -> PreparedOrdinaryRequest {
    body.prepare(
        http::Request::builder()
            .method("POST")
            .uri("http://127.0.0.1:1/messages")
            .body(())
            .unwrap(),
        generation,
        deadline,
        1_048_576,
    )
    .unwrap()
}

pub(super) fn body(
    store: &MidStore,
    boot: &OwnerBootBinding,
    predecessor: &str,
    bytes: Bytes,
) -> (
    CheckedBody,
    crate::d5_protocol::EnvelopeRecordV1,
    CapacityEstimateV1,
) {
    body_for_incarnation(store, boot, predecessor, bytes, 1, 4)
}

#[test]
fn owner_floor_survives_incarnation_change_with_old_envelope_still_available() {
    let (_directory, _descriptor, store) = tests::new_store();
    let first_boot = register(&store, "ordinary");
    let (first, old_record, old_estimate) =
        body(&store, &first_boot, "ordinary", Bytes::from_static(b"old"));
    assert!(matches!(
        authorize_normal_send(&store, &first_boot, prepare(first, 4, deadline()), None).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
    let second_boot = register_incarnation(&store, "ordinary", 2);
    let (second, _, _) = body_for_incarnation(
        &store,
        &second_boot,
        "ordinary",
        Bytes::from_static(b"new"),
        2,
        4,
    );
    assert!(matches!(
        authorize_normal_send(&store, &second_boot, prepare(second, 4, deadline()), None).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
    assert_eq!(
        load_latest_envelope(&store, &EnvelopeScope::from_record(&old_record)).unwrap(),
        Some(old_record.clone())
    );
    let before = super::local_transfer_tests::database(&store);
    let retired = CheckedBody::new(Bytes::from_static(b"old"), old_estimate, old_record).unwrap();
    assert!(
        authorize_normal_send(&store, &first_boot, prepare(retired, 4, deadline()), None).is_err()
    );
    assert_eq!(super::local_transfer_tests::database(&store), before);
}

#[test]
fn stale_captured_boot_job_cannot_reactivate_registration_or_mint_authority() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let (checked, record, estimate) = body(&store, &boot, "ordinary", Bytes::from_static(b"stale"));
    // Seed the later boot's committed head while retaining the old captured job.
    // This exercises stale-job comparison, not a claim that two leases can coexist.
    with_domain_txn(&store, |conn| { conn.execute("UPDATE d5_ordinary_heads SET active_boot_id='later-boot',owner_boot_epoch=owner_boot_epoch+1", [])?; Ok(()) }).unwrap();
    let before = super::local_transfer_tests::database(&store);
    assert!(authorize_normal_send(&store, &boot, prepare(checked, 4, deadline()), None).is_err());
    assert_eq!(super::local_transfer_tests::database(&store), before);
    with_domain_txn(&store, |conn| {
        conn.execute(
            "UPDATE d5_ordinary_heads SET active_boot_id=?1,owner_boot_epoch=owner_boot_epoch-1",
            [record.gateway_boot_id.as_str()],
        )?;
        Ok(())
    })
    .unwrap();
    let live = CheckedBody::new(Bytes::from_static(b"stale"), estimate, record).unwrap();
    assert!(matches!(
        authorize_normal_send(&store, &boot, prepare(live, 4, deadline()), None).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consuming_send_keeps_old_bytes_while_stalled_headers_do_not_lock_authorization() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}/messages", listener.local_addr().unwrap());
    let expected = b"old immutable body";
    let (observed_tx, observed_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut wire = Vec::new();
        loop {
            let mut chunk = [0; 1024];
            let count = socket.read(&mut chunk).await.unwrap();
            assert_ne!(count, 0);
            wire.extend_from_slice(&chunk[..count]);
            if let Some(headers) = wire.windows(4).position(|window| window == b"\r\n\r\n") {
                if wire.len() >= headers + 4 + expected.len() {
                    observed_tx.send(wire[headers + 4..].to_vec()).unwrap();
                    break;
                }
            }
        }
        release_rx.await.unwrap();
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    });
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let (checked, _, _) = body(&store, &boot, "ordinary", Bytes::from_static(expected));
    let prepared = checked
        .prepare(
            http::Request::builder()
                .method("POST")
                .uri(uri)
                .body(())
                .unwrap(),
            4,
            deadline(),
            1_048_576,
        )
        .unwrap();
    let AuthorizationResult::Authorized(token) =
        authorize_normal_send(&store, &boot, prepared, None).unwrap()
    else {
        panic!("positive authorization required")
    };
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http();
    let send = tokio::spawn(async move { token.send(&client).await });
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), observed_rx)
            .await
            .unwrap()
            .unwrap(),
        expected
    );
    let (new_body, latest, _) = body(&store, &boot, "ordinary", Bytes::from_static(b"new body"));
    assert!(matches!(
        authorize_normal_send(&store, &boot, prepare(new_body, 4, deadline()), None).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
    assert!(
        matches!(authorization_attribution(&store, &latest.predecessor_key, &latest.agent).unwrap(), AuthorizationAttribution::Current(binding) if binding.request_id == latest.request_id)
    );
    release_tx.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), send)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .status(),
        http::StatusCode::OK
    );
    server.await.unwrap();
}

#[test]
fn cancelled_waiter_cannot_recover_committed_authority_from_rows() {
    use std::sync::{mpsc, Barrier};
    let (_directory, _descriptor, store) = tests::new_store();
    let store = Arc::new(store);
    let boot = Arc::new(register(&store, "ordinary"));
    let bytes = Bytes::from_static(b"cancelled waiter");
    let (checked, record, estimate) = body(&store, &boot, "ordinary", bytes.clone());
    let prepared = prepare(checked, 4, deadline());
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let blocker = {
        let store = Arc::clone(&store);
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        std::thread::spawn(move || {
            with_domain_txn(&store, |_| {
                entered.wait();
                release.wait();
                Ok(())
            })
            .unwrap()
        })
    };
    entered.wait();
    let (handoff_tx, handoff_rx) = mpsc::sync_channel(1);
    let (queued_tx, queued_rx) = mpsc::sync_channel(1);
    let worker = {
        let store = Arc::clone(&store);
        let boot = Arc::clone(&boot);
        std::thread::spawn(move || {
            queued_tx.send(()).unwrap();
            let result = authorize_normal_send(&store, &boot, prepared, None).unwrap();
            assert!(matches!(&result, AuthorizationResult::Authorized(_)));
            assert!(handoff_tx.send(result).is_err());
        })
    };
    queued_rx.recv().unwrap();
    drop(handoff_rx);
    release.wait();
    blocker.join().unwrap();
    worker.join().unwrap();
    assert!(matches!(
        authorization_attribution(&store, &record.predecessor_key, &record.agent).unwrap(),
        AuthorizationAttribution::Current(_)
    ));
    let retry = CheckedBody::new(bytes, estimate, record).unwrap();
    assert!(matches!(
        authorize_normal_send(&store, &boot, prepare(retry, 4, deadline()), None).unwrap(),
        AuthorizationResult::AlreadyAuthorized
    ));
}

#[test]
fn real_process_restart_preserves_owner_floor_and_cannot_recreate_old_authority() {
    const DESCRIPTOR_ENV: &str = "THALAMUS_TEST_AUTH_RESTART_DESCRIPTOR";
    if let Some(encoded) = std::env::var_os(DESCRIPTOR_ENV) {
        let descriptor: cortexkit_store::StorageDescriptor =
            serde_json::from_str(encoded.to_str().unwrap()).unwrap();
        let store = MidStore::open(&descriptor).unwrap();
        let owner = crate::d5_protocol::SessionKey::new("ordinary").unwrap();
        let agent = crate::d5_protocol::AgentId::new("agent").unwrap();
        let AuthorizationAttribution::Current(old) =
            authorization_attribution(&store, &owner, &agent).unwrap()
        else {
            panic!("the parent must have committed a head")
        };
        let scope = EnvelopeScope {
            predecessor_key: owner.clone(),
            agent: agent.clone(),
            lineage_id: old.lineage_id.clone(),
            incarnation: old.incarnation,
        };
        let old_envelope = load_latest_envelope(&store, &scope).unwrap().unwrap();
        if std::env::var_os("THALAMUS_TEST_REUSED_BOOT_LABEL").is_some() {
            let before = super::local_transfer_tests::database(&store);
            let historical = Arc::new(IngressAllocator::with_boot_id(old.boot_id.to_string()));
            let registration = LeaseBootRegistration::new(&store, historical).unwrap();
            let result = register_owner_boot(
                &store,
                AttemptScope {
                    predecessor_key: owner.to_string(),
                    agent: agent.to_string(),
                    incarnation: old.incarnation,
                },
                &registration,
            );
            assert!(matches!(result, Err(D5StoreError::NewerUnusable)));
            assert_eq!(super::local_transfer_tests::database(&store), before);
            return;
        }
        let boot = register(&store, "ordinary");
        assert_ne!(old.boot_id.as_str(), allocator().boot_id().as_ref());
        let before = super::local_transfer_tests::database(&store);
        let old_body = CheckedBody::new(
            Bytes::from_static(b"before restart"),
            old.estimate.clone(),
            old_envelope,
        )
        .unwrap();
        assert!(
            authorize_normal_send(&store, &boot, prepare(old_body, 4, deadline()), None).is_err()
        );
        assert_eq!(super::local_transfer_tests::database(&store), before);
        let forged = Arc::new(IngressAllocator::with_boot_id(old.boot_id.to_string()));
        assert!(LeaseBootRegistration::new(&store, forged).is_err());
        let (new_body, _, _) = body(
            &store,
            &boot,
            "ordinary",
            Bytes::from_static(b"after restart"),
        );
        assert!(matches!(
            authorize_normal_send(&store, &boot, prepare(new_body, 4, deadline()), None).unwrap(),
            AuthorizationResult::Authorized(_)
        ));
        let AuthorizationAttribution::Current(new) =
            authorization_attribution(&store, &owner, &agent).unwrap()
        else {
            panic!("current head required")
        };
        assert_eq!(new.owner_epoch, old.owner_epoch + 1);
        assert!((new.owner_epoch, new.request_sequence) > (old.owner_epoch, old.request_sequence));
        with_domain_txn(&store, |conn| {
            let (count, retired): (u64, u64) = conn.query_row(
                "SELECT count(*),min(retired_uncertainty) FROM d5_ordinary_heads",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            assert_eq!((count, retired), (1, 1));
            Ok(())
        })
        .unwrap();
        return;
    }
    let (_directory, descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let (checked, _, _) = body(
        &store,
        &boot,
        "ordinary",
        Bytes::from_static(b"before restart"),
    );
    assert!(matches!(
        authorize_normal_send(&store, &boot, prepare(checked, 4, deadline()), None).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
    drop(boot);
    drop(store);
    for reused_label in [true, false] {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command.args(["--exact", "mid::d5_store::local_authorization_tests::real_process_restart_preserves_owner_floor_and_cannot_recreate_old_authority", "--nocapture"])
            .env(DESCRIPTOR_ENV, serde_json::to_string(&descriptor).unwrap());
        if reused_label {
            command.env("THALAMUS_TEST_REUSED_BOOT_LABEL", "1");
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "child restart failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn ordinary_turnover_retains_one_head_and_retired_gaps_remain_unknown() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let owner = crate::d5_protocol::SessionKey::new("ordinary").unwrap();
    let agent = crate::d5_protocol::AgentId::new("agent").unwrap();
    assert_eq!(
        authorization_attribution_at(&store, &owner, &agent, 0, 0).unwrap(),
        AuthorizationAttribution::RetiredOrUnknown
    );
    let mut first = None;
    for turn in 0..32 {
        let (checked, _, _) = body(
            &store,
            &boot,
            "ordinary",
            Bytes::from(format!("unarchived private body {turn}")),
        );
        assert!(matches!(
            authorize_normal_send(&store, &boot, prepare(checked, 4, deadline()), None).unwrap(),
            AuthorizationResult::Authorized(_)
        ));
        let AuthorizationAttribution::Current(current) =
            authorization_attribution(&store, &owner, &agent).unwrap()
        else {
            panic!("current binding required")
        };
        if first.is_none() {
            first = Some((current.owner_epoch, current.request_sequence));
        }
        assert!(matches!(
            authorization_attribution_at(
                &store,
                &owner,
                &agent,
                current.owner_epoch,
                current.request_sequence
            )
            .unwrap(),
            AuthorizationAttribution::Current(_)
        ));
        with_domain_txn(&store, |conn| {
            let (count, binding): (u64, String) = conn.query_row(
                "SELECT count(*),current_binding FROM d5_ordinary_heads",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            assert_eq!(count, 1);
            assert!(!binding.contains("unarchived private body"));
            Ok(())
        })
        .unwrap();
    }
    let (epoch, sequence) = first.unwrap();
    assert_eq!(
        authorization_attribution_at(&store, &owner, &agent, epoch, sequence).unwrap(),
        AuthorizationAttribution::RetiredOrUnknown
    );
    assert_eq!(
        authorization_attribution_at(&store, &owner, &agent, epoch, 0).unwrap(),
        AuthorizationAttribution::RetiredOrUnknown
    );
}

#[test]
fn body_digest_domains_cannot_be_substituted_for_each_other() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let bytes = Bytes::from_static(b"domain-separated body");
    let (original, record, estimate) = body(&store, &boot, "ordinary", bytes.clone());
    assert_ne!(estimate.body_sha256, record.request_sha256);
    let before = super::local_transfer_tests::database(&store);
    let mut wrong_estimate = estimate.clone();
    wrong_estimate.body_sha256 = record.request_sha256.clone();
    assert!(CheckedBody::new(bytes.clone(), wrong_estimate, record.clone()).is_err());
    let mut wrong_envelope = record;
    wrong_envelope.request_sha256 = estimate.body_sha256.clone();
    assert!(CheckedBody::new(bytes, estimate, wrong_envelope).is_err());
    assert_eq!(super::local_transfer_tests::database(&store), before);
    assert!(matches!(
        authorize_normal_send(&store, &boot, prepare(original, 4, deadline()), None).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
}

#[test]
fn envelope_commitment_matches_reviewed_producer_ce1_byte_framing() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let bytes = Bytes::from_static(br#"{"model":"model","messages":[{"role":"user","content":"hello"}],"system":[],"tools":[]}"#);
    let (_checked, mut record, mut estimate) = body(&store, &boot, "ordinary", bytes.clone());
    // These literals were calculated independently from the pinned producer's
    // U32 tag length, tag, U32 version, U64 body length, and raw body preimage.
    estimate.body_sha256 =
        Digest::new("0556317a7757a157931a23eb9439147cb56d4fa13acc35329f5b7905b2f10fba").unwrap();
    record.request_sha256 =
        Digest::new("c6a6d4d34fe441bfc1d01217e01aff50cfb80bd50552585df67bf13c0b02db02").unwrap();
    assert_eq!(estimate.body_bytes, 87);
    assert!(CheckedBody::new(bytes.clone(), estimate.clone(), record.clone()).is_ok());
    record.request_sha256 =
        Digest::new("9704c8fb335922087d059ecdd9672db57f455de6816f4b10e9e6bb0bc63af46f").unwrap();
    assert!(CheckedBody::new(bytes, estimate, record).is_err());
}

#[test]
fn once_carved_reserve_cannot_exceed_the_bounded_soft_geometry() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let bytes = Bytes::from_static(b"reserve boundary");
    let (valid, record, mut estimate) = body(&store, &boot, "ordinary", bytes.clone());
    let Known::Known { value } = &mut estimate.reserve else {
        panic!("known fixture reserve")
    };
    value.tokens = 15;
    assert_eq!(estimate.soft_bounded, 10);
    assert!(estimate.x + 15 <= estimate.geometry_wire.usable_hard);
    assert!(CheckedBody::new(bytes, estimate, record).is_err());
    assert!(matches!(
        authorize_normal_send(&store, &boot, prepare(valid, 4, deadline()), None).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
}

#[test]
fn newer_ingress_job_publication_blocks_old_body_before_envelope_replacement() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let (old, old_record, _) = body(&store, &boot, "ordinary", Bytes::from_static(b"old job"));
    let next = allocator().allocate().unwrap();
    record_ingress_ownership(
        &store,
        &IngressOwnership {
            scope: AttemptScope {
                predecessor_key: "ordinary".to_owned(),
                agent: "agent".to_owned(),
                incarnation: 1,
            },
            boot_id: next.boot_id.to_string(),
            watermark: boot.ingress_causal_base(),
            sequence_seen: next.request_sequence,
            ownership_id: "later-queued-job".to_owned(),
            fence_generation: 4,
            acquired_at_ms: i64::try_from(next.request_observed_at_ms).unwrap(),
        },
    )
    .unwrap();
    let before = super::local_transfer_tests::database(&store);
    assert!(matches!(
        authorize_normal_send(&store, &boot, prepare(old, 4, deadline()), None),
        Err(D5StoreError::NewerUnusable)
    ));
    assert_eq!(super::local_transfer_tests::database(&store), before);
    assert!(load_latest_envelope(&store, &EnvelopeScope::from_record(&old_record)).is_err());
    let (new, _, _) = body(&store, &boot, "ordinary", Bytes::from_static(b"new job"));
    assert!(matches!(
        authorize_normal_send(&store, &boot, prepare(new, 4, deadline()), None).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
}

#[test]
fn corrupt_current_attribution_cannot_be_read_as_exact_or_reissued() {
    let (_directory, _descriptor, store) = tests::new_store();
    let boot = register(&store, "ordinary");
    let bytes = Bytes::from_static(b"attribution integrity");
    let (checked, record, estimate) = body(&store, &boot, "ordinary", bytes.clone());
    assert!(matches!(
        authorize_normal_send(&store, &boot, prepare(checked, 4, deadline()), None).unwrap(),
        AuthorizationResult::Authorized(_)
    ));
    with_domain_txn(&store, |conn| {
        conn.execute("UPDATE d5_ordinary_heads SET current_binding=json_set(current_binding,'$.request_sequence',last_sequence+1)", [])?;
        Ok(())
    }).unwrap();
    let before = super::local_transfer_tests::database(&store);
    assert!(authorization_attribution(&store, &record.predecessor_key, &record.agent).is_err());
    let retry = CheckedBody::new(bytes, estimate, record).unwrap();
    assert!(authorize_normal_send(&store, &boot, prepare(retry, 4, deadline()), None).is_err());
    assert_eq!(super::local_transfer_tests::database(&store), before);
}
