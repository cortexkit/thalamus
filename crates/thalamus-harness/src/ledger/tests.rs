use super::*;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use std::{ops::Deref, path::Path};

fn request(id: &str) -> DeliveryRequest {
    DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: SessionId("s".into()),
        class: DeliveryClass::Steer,
        origin: DeliveryOrigin::SystemNotice,
        text: "exact\0text\n".into(),
        text_sha256: None,
        template: None,
        caller: DeliveryCaller::Core,
        hold_limit: None,
        model: None,
    }
}
fn landed() -> ReceiptState {
    ReceiptState::Landed {
        via: LandedVia::Native,
        evidence: LandedEvidence::HostHistory {
            message_id: MessageId("host-row".into()),
        },
    }
}

fn not_sent() -> ReceiptState {
    ReceiptState::NotSent {
        reason: NotSentReason::NoLongerCurrent,
    }
}

#[test]
fn absent_host_metadata_preserves_legacy_receipt_bytes() {
    let receipt = Receipt {
        request: request("effect"),
        state: ReceiptState::OutcomeUnknown,
        accepted_at: Timestamp(0),
        hold_deadline: Timestamp(100),
        updated_at: Timestamp(1),
        host_metadata: None,
        not_forwarded: None,
        run_error: None,
        run_error_detail: None,
        blocker_resolved: false,
    };
    let expected = br#"{"request":{"delivery_id":"effect","session":"s","class":"steer","origin":"system_notice","text":"exact\u0000text\n","caller":{"caller":"core"},"hold_limit":null},"state":{"state":"outcome_unknown"},"accepted_at":0,"hold_deadline":100,"updated_at":1}"#;
    assert_eq!(serde_json::to_vec(&receipt).unwrap(), expected);
}
/// Record every receipt change `ledger` reports from now on.
fn record_changes(ledger: &mut Ledger) -> Arc<std::sync::Mutex<Vec<ReceiptChange>>> {
    let changes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = changes.clone();
    ledger.on_receipt_change(Arc::new(move |change: &ReceiptChange| {
        sink.lock().unwrap().push(change.clone())
    }));
    changes
}

#[test]
fn receipt_commit_hook_writes_atomically_and_an_error_rolls_back() {
    let store = scratch_store();
    let mut ledger = Ledger::open(store.store.clone(), HoldLimit(100)).unwrap();
    ledger.accept(request("observed"), Timestamp(1)).unwrap();
    store
        .store
        .with_conn_fenced(|tx| {
            tx.execute_batch("CREATE TABLE receipt_work(id TEXT NOT NULL, state TEXT NOT NULL)")
        })
        .unwrap();
    ledger.before_receipt_commit(Arc::new(|tx, receipt| {
        tx.execute(
            "INSERT INTO receipt_work VALUES (?1,?2)",
            params![receipt.request.delivery_id.0, receipt.state.name()],
        )?;
        if receipt.state == ReceiptState::OutcomeUnknown {
            return Err(rusqlite::Error::InvalidQuery);
        }
        Ok(())
    }));
    ledger
        .transition(
            &DeliveryId("observed".into()),
            ReceiptState::HandedToHost,
            Timestamp(2),
        )
        .unwrap();
    assert!(ledger
        .transition(
            &DeliveryId("observed".into()),
            ReceiptState::OutcomeUnknown,
            Timestamp(3)
        )
        .is_err());
    assert_eq!(
        ledger
            .record(&DeliveryId("observed".into()))
            .unwrap()
            .unwrap()
            .state,
        ReceiptState::HandedToHost
    );
    assert_eq!(
        store
            .store
            .with_read(
                |c| c.query_row("SELECT count(*) FROM receipt_work", [], |r| r
                    .get::<_, i64>(0))
            )
            .unwrap(),
        1
    );
}

#[test]
fn not_forwarded_refusal_is_atomic_and_cannot_replace_a_later_outcome() {
    let store = scratch_store();
    let mut ledger = Ledger::open(store.store.clone(), HoldLimit(100)).unwrap();
    let changes = record_changes(&mut ledger);
    let proof = NotForwarded {
        cause: not_forwarded_causes::HOST_UNREACHABLE.into(),
        blocked_by: None,
    };
    for (id, handed) in [("accepted-proof", false), ("handed-proof", true)] {
        let req = request(id);
        ledger.accept(req.clone(), Timestamp(1)).unwrap();
        if handed {
            ledger
                .transition(&req.delivery_id, ReceiptState::HandedToHost, Timestamp(2))
                .unwrap();
        }
        changes.lock().unwrap().clear();
        let refused = ledger
            .refuse_not_forwarded(
                &req.delivery_id,
                DeliverError::TransportUnavailable,
                proof.clone(),
                Timestamp(3),
            )
            .unwrap();
        assert_eq!(refused.not_forwarded, Some(proof.clone()));
        assert!(refused.run_error.is_none());
        assert_eq!(
            refused.state,
            ReceiptState::NotSent {
                reason: NotSentReason::AdapterRefused {
                    refusal: DeliverError::TransportUnavailable,
                }
            }
        );
        assert_eq!(
            ledger.record(&req.delivery_id).unwrap(),
            Some(refused.clone())
        );
        assert_eq!(changes.lock().unwrap().len(), 1);
        assert_eq!(changes.lock().unwrap()[0].receipt, refused);
    }
    for (id, state) in [
        ("unknown-proof", ReceiptState::OutcomeUnknown),
        ("landed-proof", landed()),
        ("ended-proof", not_sent()),
    ] {
        let req = request(id);
        ledger.accept(req.clone(), Timestamp(1)).unwrap();
        ledger
            .transition(&req.delivery_id, ReceiptState::HandedToHost, Timestamp(2))
            .unwrap();
        let before = ledger
            .transition(&req.delivery_id, state, Timestamp(3))
            .unwrap();
        changes.lock().unwrap().clear();
        assert!(ledger
            .refuse_not_forwarded(
                &req.delivery_id,
                DeliverError::TransportUnavailable,
                proof.clone(),
                Timestamp(4)
            )
            .is_err());
        assert_eq!(ledger.record(&req.delivery_id).unwrap(), Some(before));
        assert!(changes.lock().unwrap().is_empty());
    }
}

/// Uses only the receipt API available before no-forward proofs were introduced.
#[test]
fn a_receipt_with_additive_not_forwarded_proof_is_readable_by_the_rollback_build() {
    let store = scratch_store();
    let mut ledger = Ledger::open(store.store.clone(), HoldLimit(100)).unwrap();
    let req = request("rollback-proof");
    ledger.accept(req.clone(), Timestamp(1)).unwrap();
    let before = ledger
        .transition(
            &req.delivery_id,
            ReceiptState::NotSent {
                reason: NotSentReason::AdapterRefused {
                    refusal: DeliverError::TransportUnavailable,
                },
            },
            Timestamp(2),
        )
        .unwrap();
    let mut value = serde_json::to_value(&before).unwrap();
    value["not_forwarded"] = serde_json::json!({"cause":"blocked", "blocked_by":"earlier"});
    value["blocker_resolved"] = serde_json::json!(true);
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_delivery SET receipt = ?1 WHERE id = ?2",
                params![value.to_string(), req.delivery_id.0],
            )?;
            Ok(())
        })
        .unwrap();
    let read = ledger.record(&req.delivery_id).unwrap().unwrap();
    assert_eq!(read.state, before.state);
    assert_eq!(read.request, before.request);
    value.as_object_mut().unwrap().remove("not_forwarded");
    value.as_object_mut().unwrap().remove("blocker_resolved");
    value["run_error"] = serde_json::json!("attachment_unreadable");
    store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_delivery SET receipt = ?1 WHERE id = ?2",
                params![value.to_string(), req.delivery_id.0],
            )?;
            Ok(())
        })
        .unwrap();
    let read = ledger.record(&req.delivery_id).unwrap().unwrap();
    assert_eq!(read.state, before.state);
    assert_eq!(read.request, before.request);
}

#[test]
fn permanent_refusal_is_atomic_and_cannot_replace_a_later_outcome() {
    let store = scratch_store();
    let mut ledger = Ledger::open(store.store.clone(), HoldLimit(100)).unwrap();
    let changes = record_changes(&mut ledger);
    for (id, handed) in [("accepted-permanent", false), ("handed-permanent", true)] {
        let req = request(id);
        ledger.accept(req.clone(), Timestamp(1)).unwrap();
        if handed {
            ledger
                .transition(&req.delivery_id, ReceiptState::HandedToHost, Timestamp(2))
                .unwrap();
        }
        changes.lock().unwrap().clear();
        let refused = ledger
            .refuse_for_good(
                &req.delivery_id,
                DeliverError::NotAdmitted,
                "attachment_unreadable",
                None,
                Timestamp(3),
            )
            .unwrap();
        assert!(refused.not_forwarded.is_none());
        assert_eq!(refused.run_error.as_deref(), Some("attachment_unreadable"));
        assert_eq!(
            refused.state,
            ReceiptState::NotSent {
                reason: NotSentReason::AdapterRefused {
                    refusal: DeliverError::NotAdmitted
                }
            }
        );
        assert_eq!(
            ledger.record(&req.delivery_id).unwrap(),
            Some(refused.clone())
        );
        assert_eq!(changes.lock().unwrap().len(), 1);
        assert_eq!(changes.lock().unwrap()[0].receipt, refused);
    }
    for (id, state) in [
        ("unknown-permanent", ReceiptState::OutcomeUnknown),
        ("landed-permanent", landed()),
        ("ended-permanent", not_sent()),
    ] {
        let req = request(id);
        ledger.accept(req.clone(), Timestamp(1)).unwrap();
        ledger
            .transition(&req.delivery_id, ReceiptState::HandedToHost, Timestamp(2))
            .unwrap();
        let before = ledger
            .transition(&req.delivery_id, state, Timestamp(3))
            .unwrap();
        changes.lock().unwrap().clear();
        assert!(ledger
            .refuse_for_good(
                &req.delivery_id,
                DeliverError::NotAdmitted,
                "attachment_unreadable",
                None,
                Timestamp(4)
            )
            .is_err());
        assert_eq!(ledger.record(&req.delivery_id).unwrap(), Some(before));
        assert!(changes.lock().unwrap().is_empty());
    }
}

#[test]
fn checked_blocker_resolution_releases_only_its_blocked_receipts() {
    let store = scratch_store();
    let mut ledger = Ledger::open(store.store.clone(), HoldLimit(100)).unwrap();
    let blocker = request("earlier");
    ledger.accept(blocker.clone(), Timestamp(1)).unwrap();
    ledger
        .transition(
            &blocker.delivery_id,
            ReceiptState::HandedToHost,
            Timestamp(2),
        )
        .unwrap();
    let unknown = ledger
        .transition(
            &blocker.delivery_id,
            ReceiptState::OutcomeUnknown,
            Timestamp(3),
        )
        .unwrap();
    for (id, earlier) in [("blocked", "earlier"), ("other-blocked", "other-earlier")] {
        let req = request(id);
        ledger.accept(req.clone(), Timestamp(1)).unwrap();
        ledger
            .refuse_not_forwarded(
                &req.delivery_id,
                DeliverError::TransportUnavailable,
                NotForwarded {
                    cause: not_forwarded_causes::BLOCKED.into(),
                    blocked_by: Some(DeliveryId(earlier.into())),
                },
                Timestamp(4),
            )
            .unwrap();
    }
    let changes = record_changes(&mut ledger);
    let released = ledger
        .resolve_blocked_by(&blocker.delivery_id, Timestamp(5))
        .unwrap();
    assert_eq!(released.len(), 1);
    assert_eq!(released[0].request.delivery_id.0, "blocked");
    assert!(released[0].blocker_resolved);
    assert_eq!(changes.lock().unwrap().len(), 1);
    assert_eq!(ledger.record(&blocker.delivery_id).unwrap(), Some(unknown));
    assert!(
        !ledger
            .record(&DeliveryId("other-blocked".into()))
            .unwrap()
            .unwrap()
            .blocker_resolved
    );
    assert!(ledger
        .resolve_blocked_by(&blocker.delivery_id, Timestamp(6))
        .unwrap()
        .is_empty());
    assert_eq!(changes.lock().unwrap().len(), 1);
}

#[test]
fn caller_transaction_defers_receipt_notification_until_commit() {
    let store = scratch_store();
    let mut ledger = Ledger::open(store.store.clone(), HoldLimit(100)).unwrap();
    let request = request("transaction");
    ledger.accept(request.clone(), Timestamp(10)).unwrap();
    let changes = record_changes(&mut ledger);
    let notification = store
        .with_conn_fenced(|tx| {
            let notification = ledger
                .transition_in_transaction(
                    tx,
                    &request.delivery_id,
                    ReceiptState::HandedToHost,
                    Timestamp(20),
                )
                .unwrap();
            assert!(changes.lock().unwrap().is_empty());
            Ok(notification)
        })
        .unwrap();
    assert!(changes.lock().unwrap().is_empty());
    let receipt = notification.publish();
    assert_eq!(receipt.updated_at, Timestamp(20));
    assert_eq!(receipt.state, ReceiptState::HandedToHost);
    assert_eq!(
        ledger.record(&request.delivery_id).unwrap(),
        Some(receipt.clone())
    );
    assert_eq!(changes.lock().unwrap().len(), 1);
    assert_eq!(changes.lock().unwrap()[0].receipt, receipt);
}

#[test]
fn caller_transaction_rollback_discards_receipt_and_notification() {
    let store = scratch_store();
    let mut ledger = Ledger::open(store.store.clone(), HoldLimit(100)).unwrap();
    let request = request("rollback");
    let before = ledger
        .accept(request.clone(), Timestamp(10))
        .unwrap()
        .receipt;
    let changes = record_changes(&mut ledger);
    let result = store.with_conn_fenced::<()>(|tx| {
        let _notification = ledger
            .transition_in_transaction(
                tx,
                &request.delivery_id,
                ReceiptState::HandedToHost,
                Timestamp(20),
            )
            .unwrap();
        Err(rusqlite::Error::InvalidQuery)
    });
    assert!(result.is_err());
    assert!(changes.lock().unwrap().is_empty());
    assert_eq!(ledger.record(&request.delivery_id).unwrap(), Some(before));
    store
        .with_conn_fenced(|tx| {
            assert!(matches!(
                ledger.transition_in_transaction(tx, &request.delivery_id, landed(), Timestamp(30)),
                Err(LedgerError::Refused(
                    LedgerRefusal::InvalidTransition { .. }
                ))
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
fn caller_transaction_acceptance_retires_before_a_delayed_adapter_and_rolls_back_atomically() {
    let store = scratch_store();
    let mut ledger = Ledger::open(store.store.clone(), HoldLimit(100)).unwrap();
    let retired = request("retired-before-admission");
    let changes = record_changes(&mut ledger);
    let notification = store
        .with_conn_fenced(|tx| {
            assert!(
                ledger
                    .accept_in_transaction(tx, retired.clone(), Timestamp(10))
                    .unwrap()
                    .created
            );
            Ok(ledger
                .transition_in_transaction(
                    tx,
                    &retired.delivery_id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::NoLongerCurrent,
                    },
                    Timestamp(10),
                )
                .unwrap())
        })
        .unwrap();
    assert!(changes.lock().unwrap().is_empty());
    notification.publish();
    let delayed = ledger.accept(retired.clone(), Timestamp(20)).unwrap();
    assert!(!delayed.created);
    assert_eq!(
        delayed.receipt.state,
        ReceiptState::NotSent {
            reason: NotSentReason::NoLongerCurrent
        }
    );
    assert!(delayed.receipt.not_forwarded.is_none());
    let mut changed = retired.clone();
    changed.text.push_str("different");
    assert!(matches!(
        ledger.accept(changed, Timestamp(20)),
        Err(LedgerError::Refused(LedgerRefusal::DeliveryIdTextMismatch))
    ));
    let rolled_back = request("rolled-back-admission");
    let result = store.with_conn_fenced::<()>(|tx| {
        ledger
            .accept_in_transaction(tx, rolled_back.clone(), Timestamp(10))
            .unwrap();
        let _notification = ledger
            .transition_in_transaction(
                tx,
                &rolled_back.delivery_id,
                ReceiptState::NotSent {
                    reason: NotSentReason::NoLongerCurrent,
                },
                Timestamp(10),
            )
            .unwrap();
        Err(rusqlite::Error::InvalidQuery)
    });
    assert!(result.is_err());
    assert!(ledger.record(&rolled_back.delivery_id).unwrap().is_none());
    assert_eq!(changes.lock().unwrap().len(), 1);
}
fn outbox_rows(store: &SqliteStore) -> i64 {
    store
        .with_conn(|c| c.query_row("SELECT count(*) FROM harness_outbox", [], |r| r.get(0)))
        .unwrap()
}
fn anchor(id: &str, sequence: u64) -> TailAnchor {
    TailAnchor {
        after_message: MessageId(id.into()),
        host_sequence: sequence,
    }
}
struct TestStore {
    store: Arc<SqliteStore>,
    _directory: Option<tempfile::TempDir>,
}
impl Deref for TestStore {
    type Target = SqliteStore;
    fn deref(&self) -> &Self::Target {
        &self.store
    }
}
fn file_store(path: &Path) -> TestStore {
    let descriptor = StorageDescriptor {
        module_id: "thalamus".into(),
        storage_namespace: "thalamus".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    };
    TestStore {
        store: Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap()),
        _directory: None,
    }
}
fn scratch_store() -> TestStore {
    let directory = tempfile::tempdir().unwrap();
    let mut store = file_store(&directory.path().join("ledger.sqlite"));
    store._directory = Some(directory);
    store
}
fn open(store: &mut TestStore) -> Ledger {
    Ledger::open(Arc::clone(&store.store), HoldLimit(100)).unwrap()
}
/// Compare every stored column on each refusal, the callback tables older builds wrote
/// included.
fn snapshot(store: &SqliteStore) -> Vec<String> {
    store
        .with_conn(|connection| {
            let mut result = Vec::new();
            for table in [
                "harness_delivery",
                "harness_outbox",
                "harness_callback_refusal",
                "harness_emulated_steer",
                "harness_provider_target",
                "harness_adapter_checkpoint",
                "cortexkit_schema_version",
            ] {
                let mut statement = connection
                    .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
                    .unwrap();
                let columns = statement.column_count();
                let rows = statement
                    .query_map([], |row| {
                        let mut values = Vec::new();
                        for column in 0..columns {
                            values.push(format!("{:?}", row.get_ref(column)?));
                        }
                        Ok(format!("{table}: {values:?}"))
                    })
                    .unwrap();
                result.extend(rows.map(|r| r.unwrap()));
            }
            Ok(result)
        })
        .unwrap()
}
fn refused<T: std::fmt::Debug>(
    ledger: &mut Ledger,
    expected: LedgerRefusal,
    operation: impl FnOnce(&mut Ledger) -> Result<T>,
) {
    let before = snapshot(&ledger.store);
    let error = operation(ledger).unwrap_err();
    match error {
        LedgerError::Refused(actual) => assert_eq!(actual, expected),
        other => panic!("expected named refusal, got {other}"),
    }
    assert_eq!(
        snapshot(&ledger.store),
        before,
        "refusal changed stored state"
    );
}

#[test]
fn same_id_and_exact_text_returns_the_current_stored_receipt() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    let first = ledger.accept(request("effect"), Timestamp(10)).unwrap();
    assert!(first.created);
    assert_eq!(first.receipt.hold_deadline, Timestamp(110));
    let before = snapshot(&ledger.store);
    let retry = ledger.accept(request("effect"), Timestamp(1000)).unwrap();
    assert!(!retry.created);
    assert_eq!(retry.receipt, first.receipt);
    assert_eq!(snapshot(&ledger.store), before);
    let handed = ledger
        .transition(
            &DeliveryId("effect".into()),
            ReceiptState::HandedToHost,
            Timestamp(11),
        )
        .unwrap();
    assert_eq!(
        ledger
            .accept(request("effect"), Timestamp(12))
            .unwrap()
            .receipt,
        handed
    );
    let terminal = ledger
        .transition(&DeliveryId("effect".into()), landed(), Timestamp(13))
        .unwrap();
    assert_eq!(
        ledger
            .accept(request("effect"), Timestamp(14))
            .unwrap()
            .receipt,
        terminal
    );
}

#[test]
fn receipt_changes_reach_the_listener_in_commit_order_and_write_no_callback_rows() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    let changes = record_changes(&mut ledger);
    let id = DeliveryId("effect".into());
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    assert!(
        changes.lock().unwrap().is_empty(),
        "acceptance is not a change"
    );
    ledger
        .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
        .unwrap();
    // A refused transition commits nothing and reports nothing.
    assert!(ledger
        .transition(&id, ReceiptState::Accepted, Timestamp(2))
        .is_err());
    let landed_receipt = ledger.transition(&id, landed(), Timestamp(3)).unwrap();
    let changes = changes.lock().unwrap().clone();
    assert_eq!(
        changes
            .iter()
            .map(|c| (c.from.clone(), c.receipt.state.clone()))
            .collect::<Vec<_>>(),
        [
            (ReceiptState::Accepted, ReceiptState::HandedToHost),
            (ReceiptState::HandedToHost, landed()),
        ]
    );
    assert_eq!(changes[1].receipt, landed_receipt);
    assert_eq!(ledger.record(&id).unwrap().unwrap(), landed_receipt);
    assert_eq!(outbox_rows(&ledger.store), 0);
}

#[test]
fn different_text_is_refused_without_changing_any_stored_state() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    for text in ["exact\0text", "exact\0text\r\n", "é", "e\u{301}"] {
        let mut changed = request("effect");
        changed.text = text.into();
        refused(&mut ledger, LedgerRefusal::DeliveryIdTextMismatch, |l| {
            l.accept(changed, Timestamp(1))
        });
    }
}

#[test]
fn retries_cannot_retarget_or_change_delivery_metadata() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    let original = request("effect");
    let mut changes = vec![original.clone(); 4];
    changes[0].session = SessionId("other".into());
    changes[1].class = DeliveryClass::Queue;
    changes[2].origin = DeliveryOrigin::Person;
    changes[3].hold_limit = Some(HoldLimit(99));
    for changed in changes {
        refused(
            &mut ledger,
            LedgerRefusal::DeliveryIdMetadataMismatch,
            |l| l.accept(changed, Timestamp(1)),
        );
    }
}

#[test]
fn only_declared_forward_edges_are_allowed_in_api_and_sql() {
    // List allowed edges without using the store's predicate, so weakening that predicate
    // cannot also weaken the test. Never-sent refusals and unknown-to-landed corrections
    // are the only extra edges beyond acceptance, handoff, and a final outcome.
    let states = [
        ReceiptState::Accepted,
        ReceiptState::HandedToHost,
        landed(),
        not_sent(),
        ReceiptState::OutcomeUnknown,
    ];
    let allowed = [(0, 1), (0, 3), (1, 2), (1, 3), (1, 4), (4, 2)];
    for (from_index, from) in states.iter().enumerate() {
        for (to_index, to) in states.iter().enumerate() {
            let mut connection = scratch_store();
            let mut ledger = open(&mut connection);
            let id = DeliveryId("effect".into());
            ledger.accept(request("effect"), Timestamp(0)).unwrap();
            if from_index == 1 || from_index == 2 || from_index == 4 {
                ledger
                    .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
                    .unwrap();
            }
            if from_index >= 2 {
                ledger.transition(&id, from.clone(), Timestamp(2)).unwrap();
            }
            if allowed.contains(&(from_index, to_index)) {
                assert_eq!(
                    ledger
                        .transition(&id, to.clone(), Timestamp(3))
                        .unwrap()
                        .state,
                    *to
                );
            } else {
                let before = snapshot(&ledger.store);
                let mut raw = ledger.record(&id).unwrap().unwrap();
                raw.state = to.clone();
                assert!(ledger.store.with_conn(|connection| connection.execute("UPDATE harness_delivery SET state = ?1, receipt = ?2 WHERE id = 'effect'", params![to.name(), serde_json::to_string(&raw).unwrap()])).is_err(), "SQL allowed {from_index} → {to_index}");
                assert_eq!(snapshot(&ledger.store), before);
                refused(
                    &mut ledger,
                    LedgerRefusal::InvalidTransition {
                        from: from.clone(),
                        to: to.clone(),
                    },
                    |l| l.transition(&id, to.clone(), Timestamp(3)),
                );
            }
        }
    }
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    refused(&mut ledger, LedgerRefusal::NotFound, |l| {
        l.transition(&DeliveryId("absent".into()), landed(), Timestamp(3))
    });
    let id = DeliveryId("effect".into());
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    ledger
        .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
        .unwrap();
    ledger
        .record_emulated(&id, b"rendered", anchor("tail", 1))
        .unwrap();
    ledger
        .transition(&id, ReceiptState::OutcomeUnknown, Timestamp(2))
        .unwrap();
    let to = ReceiptState::Landed {
        via: LandedVia::Emulated,
        evidence: LandedEvidence::EmulatedProviderCompletion {
            request_id: RequestId("r".into()),
        },
    };
    refused(
        &mut ledger,
        LedgerRefusal::InvalidTransition {
            from: ReceiptState::OutcomeUnknown,
            to: to.clone(),
        },
        |l| l.transition(&id, to, Timestamp(3)),
    );
}

#[test]
fn unknown_resolves_to_host_history_once_and_reports_the_correction_in_order() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    let changes = record_changes(&mut ledger);
    let id = DeliveryId("effect".into());
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    ledger
        .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
        .unwrap();
    ledger
        .transition(&id, ReceiptState::OutcomeUnknown, Timestamp(2))
        .unwrap();
    ledger.transition(&id, landed(), Timestamp(3)).unwrap();
    let changes = changes.lock().unwrap().clone();
    assert_eq!(changes.len(), 3);
    assert_eq!(changes[1].receipt.state, ReceiptState::OutcomeUnknown);
    assert!(!changes[1].resolves_unknown());
    assert_eq!(changes[2].receipt.state, landed());
    assert!(changes[2].resolves_unknown());
    refused(
        &mut ledger,
        LedgerRefusal::InvalidTransition {
            from: landed(),
            to: landed(),
        },
        |l| l.transition(&id, landed(), Timestamp(4)),
    );
}

fn not_sent_for(reason: NotSentReason) -> ReceiptState {
    ReceiptState::NotSent { reason }
}
/// Every reason, listed here rather than derived from the ledger, so a new reason has to be
/// placed on one side of the `outcome_unknown` rule deliberately.
fn every_not_sent_reason() -> Vec<NotSentReason> {
    vec![
        NotSentReason::RecheckUnavailable,
        NotSentReason::NoLongerCurrent,
        NotSentReason::AdapterRefused {
            refusal: DeliverError::NoAdapter,
        },
        NotSentReason::WithdrawnByInterrupt,
        NotSentReason::HostExitedBeforeLanding,
    ]
}

#[test]
fn outcome_unknown_moves_to_not_sent_only_when_the_host_exited_before_landing() {
    for reason in every_not_sent_reason() {
        let mut connection = scratch_store();
        let mut ledger = open(&mut connection);
        let id = DeliveryId("effect".into());
        ledger.accept(request("effect"), Timestamp(0)).unwrap();
        ledger
            .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
            .unwrap();
        ledger
            .transition(&id, ReceiptState::OutcomeUnknown, Timestamp(2))
            .unwrap();
        let changes = record_changes(&mut ledger);
        let to = not_sent_for(reason.clone());
        if reason == NotSentReason::HostExitedBeforeLanding {
            assert_eq!(
                ledger
                    .transition(&id, to.clone(), Timestamp(3))
                    .unwrap()
                    .state,
                to
            );
            let changes = changes.lock().unwrap().clone();
            assert_eq!(changes.len(), 1);
            assert_eq!(changes[0].receipt.state, to);
            assert!(
                changes[0].resolves_unknown(),
                "settling an unknown outcome is a correction and must be reported as one"
            );
            // The settled delivery is terminal: no evidence reopens it.
            for later in [landed(), ReceiptState::OutcomeUnknown, to.clone()] {
                refused(
                    &mut ledger,
                    LedgerRefusal::InvalidTransition {
                        from: to.clone(),
                        to: later.clone(),
                    },
                    |l| l.transition(&id, later, Timestamp(4)),
                );
            }
        } else {
            refused(
                &mut ledger,
                LedgerRefusal::InvalidTransition {
                    from: ReceiptState::OutcomeUnknown,
                    to: to.clone(),
                },
                |l| l.transition(&id, to, Timestamp(3)),
            );
        }
    }
    // A landed delivery cannot be relabelled as lost with its host either.
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    let id = DeliveryId("effect".into());
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    ledger
        .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
        .unwrap();
    ledger.transition(&id, landed(), Timestamp(2)).unwrap();
    let to = not_sent_for(NotSentReason::HostExitedBeforeLanding);
    refused(
        &mut ledger,
        LedgerRefusal::InvalidTransition {
            from: landed(),
            to: to.clone(),
        },
        |l| l.transition(&id, to, Timestamp(3)),
    );
}

#[test]
fn handed_over_delivery_withdrawn_by_interrupt_is_not_sent() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    let id = DeliveryId("effect".into());
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    ledger
        .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
        .unwrap();
    let to = not_sent_for(NotSentReason::WithdrawnByInterrupt);
    let changes = record_changes(&mut ledger);
    assert_eq!(
        ledger
            .transition(&id, to.clone(), Timestamp(2))
            .unwrap()
            .state,
        to
    );
    let changes = changes.lock().unwrap().clone();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].from, ReceiptState::HandedToHost);
    assert_eq!(changes[0].receipt.state, to);
    assert!(!changes[0].resolves_unknown());
}

/// Write a delivery row in any state, bypassing `transition_in`; the trigger guards updates only.
fn insert_raw(connection: &Connection, id: &str, state: &ReceiptState) {
    let receipt = Receipt {
        request: request(id),
        state: state.clone(),
        accepted_at: Timestamp(0),
        hold_deadline: Timestamp(100),
        updated_at: Timestamp(0),
        host_metadata: None,
        not_forwarded: None,
        run_error: None,
        run_error_detail: None,
        blocker_resolved: false,
    };
    connection
        .execute(
            "INSERT INTO harness_delivery (id, session, state, receipt, caller_namespace, caller_id) VALUES (?1, 's', ?2, ?3, 'core', ?1)",
            params![id, state.name(), serde_json::to_string(&receipt).unwrap()],
        )
        .unwrap();
}
/// Update a row's state straight in SQLite, so only the trigger can refuse it.
fn update_raw(connection: &Connection, id: &str, to: &ReceiptState) -> rusqlite::Result<usize> {
    let mut receipt: Receipt = serde_json::from_str(
        &connection
            .query_row(
                "SELECT receipt FROM harness_delivery WHERE id = ?1",
                [id],
                |r| r.get::<_, String>(0),
            )
            .unwrap(),
    )
    .unwrap();
    receipt.state = to.clone();
    connection.execute(
        "UPDATE harness_delivery SET state = ?2, receipt = ?3 WHERE id = ?1",
        params![id, to.name(), serde_json::to_string(&receipt).unwrap()],
    )
}

#[test]
fn migrated_trigger_admits_only_the_host_exit_edge_out_of_outcome_unknown() {
    let mut store = scratch_store();
    // Start from the version-3 schema, whose trigger refused every move out of
    // `outcome_unknown` except a host-history landing, then apply the later migrations.
    store
        .migrate(HARNESS_LEDGER_NAMESPACE, &MIGRATIONS[..3])
        .unwrap();
    let host_exited = not_sent_for(NotSentReason::HostExitedBeforeLanding);
    store
        .with_conn(|connection| {
            insert_raw(connection, "before-v4", &ReceiptState::OutcomeUnknown);
            assert!(
                update_raw(connection, "before-v4", &host_exited).is_err(),
                "version 3 already allowed the host-exit edge, so this test proves nothing"
            );
            Ok(())
        })
        .unwrap();
    open(&mut store);
    let emulated = ReceiptState::Landed {
        via: LandedVia::Emulated,
        evidence: LandedEvidence::EmulatedProviderCompletion {
            request_id: RequestId("r".into()),
        },
    };
    let mut states = vec![
        ReceiptState::Accepted,
        ReceiptState::HandedToHost,
        landed(),
        emulated,
        ReceiptState::OutcomeUnknown,
    ];
    states.extend(every_not_sent_reason().into_iter().map(not_sent_for));
    // The edges the trigger must admit, written out independently of its SQL text.
    let admitted = |from: &ReceiptState, to: &ReceiptState| match (from, to) {
        (ReceiptState::Accepted, ReceiptState::HandedToHost | ReceiptState::NotSent { .. }) => true,
        (
            ReceiptState::HandedToHost,
            ReceiptState::Landed { .. }
            | ReceiptState::NotSent { .. }
            | ReceiptState::OutcomeUnknown,
        ) => true,
        (ReceiptState::OutcomeUnknown, to) => *to == landed() || *to == host_exited,
        _ => false,
    };
    store
        .with_conn(|connection| {
            let mut row = 0;
            for from in &states {
                for to in &states {
                    row += 1;
                    let id = format!("edge-{row}");
                    insert_raw(connection, &id, from);
                    let result = update_raw(connection, &id, to);
                    if admitted(from, to) {
                        assert_eq!(result.unwrap(), 1, "trigger refused {from:?} -> {to:?}");
                    } else {
                        let error =
                            result.expect_err(&format!("trigger allowed {from:?} -> {to:?}"));
                        assert!(
                            error.to_string().contains("harness_invalid_transition"),
                            "{from:?} -> {to:?}: {error}"
                        );
                    }
                }
            }
            assert_eq!(
                update_raw(connection, "before-v4", &host_exited).unwrap(),
                1
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn system_notice_lands_natively_with_host_history_evidence() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    let id = DeliveryId("notice".into());
    let notice = request("notice");
    assert_eq!(notice.origin, DeliveryOrigin::SystemNotice);
    ledger.accept(notice, Timestamp(0)).unwrap();
    ledger
        .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
        .unwrap();
    let state = ReceiptState::Landed {
        via: LandedVia::Native,
        evidence: LandedEvidence::HostHistory {
            message_id: MessageId("host-entry".into()),
        },
    };
    ledger.transition(&id, state.clone(), Timestamp(2)).unwrap();
    let stored = ledger.record(&id).unwrap().unwrap();
    assert_eq!(stored.request.origin, DeliveryOrigin::SystemNotice);
    assert_eq!(stored.state, state);
}

#[test]
fn hold_limits_use_the_passed_clock_default_and_explicit_limit() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    ledger.accept(request("default"), Timestamp(10)).unwrap();
    let mut explicit = request("explicit");
    explicit.hold_limit = Some(HoldLimit(5));
    ledger.accept(explicit, Timestamp(10)).unwrap();
    ledger.accept(request("in-flight"), Timestamp(0)).unwrap();
    ledger
        .transition(
            &DeliveryId("in-flight".into()),
            ReceiptState::HandedToHost,
            Timestamp(1),
        )
        .unwrap();
    let changes = record_changes(&mut ledger);
    assert!(ledger.expire_held(Timestamp(15)).unwrap().is_empty());
    let expired = ledger.expire_held(Timestamp(16)).unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].request.delivery_id.0, "explicit");
    assert_eq!(
        expired[0].state,
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        }
    );
    assert!(ledger.expire_held(Timestamp(110)).unwrap().is_empty());
    assert_eq!(ledger.expire_held(Timestamp(111)).unwrap().len(), 1);
    assert!(ledger.expire_held(Timestamp(9999)).unwrap().is_empty());
    assert_eq!(
        ledger
            .record(&DeliveryId("in-flight".into()))
            .unwrap()
            .unwrap()
            .state,
        ReceiptState::HandedToHost
    );
    // Each expiry is reported as a change, as a direct transition is.
    assert_eq!(
        changes
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.receipt.request.delivery_id.0.as_str())
            .collect::<Vec<_>>(),
        ["explicit", "default"]
    );
    refused(&mut ledger, LedgerRefusal::InvalidHoldLimit, |l| {
        l.accept(request("overflow"), Timestamp(u64::MAX))
    });
}

#[test]
fn pre_handoff_adapter_refusal_keeps_its_typed_reason() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    let id = DeliveryId("effect".into());
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    let state = ReceiptState::NotSent {
        reason: NotSentReason::AdapterRefused {
            refusal: DeliverError::SteerUnsupported,
        },
    };
    assert_eq!(
        ledger
            .transition(&id, state.clone(), Timestamp(1))
            .unwrap()
            .state,
        state
    );
    assert_eq!(ledger.record(&id).unwrap().unwrap().state, state);
}

/// A sweep that keeps some deliveries in flight (those handed to a host that outlives
/// the restart) moves only the others to `outcome_unknown`; the kept ones stay
/// `handed_to_host`, so their host's evidence can still land them.
#[test]
fn restart_sweep_except_leaves_the_kept_deliveries_in_flight() {
    let dir = tempfile::tempdir().unwrap();
    let mut connection = file_store(&dir.path().join("ledger.sqlite"));
    let mut ledger = open(&mut connection);
    for id in ["held", "unheld"] {
        ledger.accept(request(id), Timestamp(0)).unwrap();
        ledger
            .transition(
                &DeliveryId(id.into()),
                ReceiptState::HandedToHost,
                Timestamp(1),
            )
            .unwrap();
    }
    let swept = ledger
        .restart_sweep_except(Timestamp(2), |receipt| {
            receipt.request.delivery_id.0 == "held"
        })
        .unwrap();
    assert_eq!(
        swept
            .iter()
            .map(|r| r.request.delivery_id.0.as_str())
            .collect::<Vec<_>>(),
        ["unheld"]
    );
    let state = |id: &str| {
        ledger
            .record(&DeliveryId(id.into()))
            .unwrap()
            .unwrap()
            .state
    };
    assert_eq!(state("held"), ReceiptState::HandedToHost);
    assert_eq!(state("unheld"), ReceiptState::OutcomeUnknown);
}

#[test]
fn restart_sweep_marks_only_in_flight_unknown_without_resending() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    {
        let mut connection = file_store(&path);
        let mut ledger = open(&mut connection);
        for id in [
            "held", "flight-a", "flight-b", "landed", "not-sent", "unknown",
        ] {
            ledger.accept(request(id), Timestamp(0)).unwrap();
        }
        for id in ["flight-a", "flight-b", "landed", "unknown"] {
            ledger
                .transition(
                    &DeliveryId(id.into()),
                    ReceiptState::HandedToHost,
                    Timestamp(1),
                )
                .unwrap();
        }
        ledger
            .transition(&DeliveryId("landed".into()), landed(), Timestamp(2))
            .unwrap();
        ledger
            .transition(&DeliveryId("not-sent".into()), not_sent(), Timestamp(2))
            .unwrap();
        ledger
            .transition(
                &DeliveryId("unknown".into()),
                ReceiptState::OutcomeUnknown,
                Timestamp(2),
            )
            .unwrap();
    }
    {
        let mut connection = file_store(&path);
        let mut ledger = open(&mut connection);
        let changes = record_changes(&mut ledger);
        let before = snapshot(&ledger.store);
        let swept = ledger.restart_sweep(Timestamp(3)).unwrap();
        assert_eq!(
            swept
                .iter()
                .map(|r| r.request.delivery_id.0.as_str())
                .collect::<Vec<_>>(),
            ["flight-a", "flight-b"]
        );
        assert_eq!(
            changes
                .lock()
                .unwrap()
                .iter()
                .map(|c| c.receipt.clone())
                .collect::<Vec<_>>(),
            swept
        );
        assert!(swept
            .iter()
            .all(|r| r.state == ReceiptState::OutcomeUnknown));
        assert_ne!(snapshot(&ledger.store), before);
        let after = snapshot(&ledger.store);
        assert!(ledger.restart_sweep(Timestamp(4)).unwrap().is_empty());
        assert_eq!(snapshot(&ledger.store), after);
        assert_eq!(
            ledger
                .record(&DeliveryId("held".into()))
                .unwrap()
                .unwrap()
                .state,
            ReceiptState::Accepted
        );
        assert_eq!(
            ledger
                .record(&DeliveryId("landed".into()))
                .unwrap()
                .unwrap()
                .state,
            landed()
        );
        assert_eq!(
            ledger
                .record(&DeliveryId("not-sent".into()))
                .unwrap()
                .unwrap()
                .state,
            not_sent()
        );
    }
    let mut connection = file_store(&path);
    let ledger = open(&mut connection);
    assert_eq!(
        ledger
            .record(&DeliveryId("flight-a".into()))
            .unwrap()
            .unwrap()
            .state,
        ReceiptState::OutcomeUnknown
    );
}

#[test]
fn every_receipt_state_survives_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut expected = Vec::new();
    for (id, terminal) in [
        ("accepted", None),
        ("handed", Some(ReceiptState::HandedToHost)),
        ("landed", Some(landed())),
        ("not-sent", Some(not_sent())),
        ("unknown", Some(ReceiptState::OutcomeUnknown)),
    ] {
        // Reopen between admission, handoff, and finalization, not only after all writes.
        {
            let mut connection = file_store(&path);
            open(&mut connection)
                .accept(request(id), Timestamp(0))
                .unwrap();
        }
        if matches!(
            terminal,
            Some(ReceiptState::Landed { .. } | ReceiptState::OutcomeUnknown)
        ) {
            let mut connection = file_store(&path);
            open(&mut connection)
                .transition(
                    &DeliveryId(id.into()),
                    ReceiptState::HandedToHost,
                    Timestamp(1),
                )
                .unwrap();
        }
        {
            let mut connection = file_store(&path);
            let mut ledger = open(&mut connection);
            if let Some(terminal) = terminal {
                ledger
                    .transition(&DeliveryId(id.into()), terminal, Timestamp(2))
                    .unwrap();
            }
            expected.push(ledger.record(&DeliveryId(id.into())).unwrap().unwrap());
        }
    }
    let mut connection = file_store(&path);
    let ledger = open(&mut connection);
    for receipt in &expected {
        assert_eq!(
            ledger.record(&receipt.request.delivery_id).unwrap(),
            Some(receipt.clone())
        );
    }
}

/// Builds before this one wrote a callback row for every outcome, and a rollback build
/// still reads them. Rows already in a store are left exactly as they are, and the
/// ledger keeps working beside them.
#[test]
fn callback_rows_an_older_build_wrote_are_left_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut connection = file_store(&path);
    let mut ledger = open(&mut connection);
    let id = DeliveryId("effect".into());
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    ledger
        .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
        .unwrap();
    let legacy = |store: &SqliteStore| -> Vec<String> {
        store
            .with_conn(|c| {
                let outbox: Vec<String> = c
                    .prepare("SELECT sequence || '|' || recipient || '|' || receipt || '|' || resolution || '|' || acknowledged FROM harness_outbox ORDER BY sequence")?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                let refusals: Vec<String> = c
                    .prepare("SELECT sequence || '|' || code || '|' || refused_at FROM harness_callback_refusal")?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                Ok([outbox, refusals].concat())
            })
            .unwrap()
    };
    // Rows in the form an older build stored them: an unacknowledged callback, an
    // acknowledged one, and a refusal kept for the first.
    let receipt = serde_json::to_string(&ledger.record(&id).unwrap().unwrap()).unwrap();
    ledger
        .store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO harness_outbox (recipient, receipt, resolution) VALUES (?1, ?2, 0), (?1, ?2, 1)",
                params![r#"{"recipient":"core","effect_id":"effect"}"#, receipt],
            )?;
            c.execute("UPDATE harness_outbox SET acknowledged = 1 WHERE sequence = 2", [])?;
            c.execute("INSERT INTO harness_callback_refusal VALUES (1, 'unknown_effect', 5)", [])
        })
        .unwrap();
    let before = legacy(&ledger.store);
    assert_eq!(before.len(), 3);
    drop(ledger);
    drop(connection);
    let mut connection = file_store(&path);
    let mut ledger = open(&mut connection);
    ledger.transition(&id, landed(), Timestamp(2)).unwrap();
    assert_eq!(ledger.record(&id).unwrap().unwrap().state, landed());
    assert_eq!(legacy(&ledger.store), before);
}

fn provider_request(id: &str) -> DeliveryRequest {
    DeliveryRequest {
        template: None,
        caller: DeliveryCaller::Provider {
            provider: ProviderId("aft".into()),
            delivery_id: "bash-completed".into(),
            scope: ScopeId("worker-scope".into()),
        },
        ..request(id)
    }
}
#[test]
fn provider_targets_require_the_exact_durable_provider_session_scope() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    {
        let mut connection = file_store(&path);
        let mut ledger = open(&mut connection);
        ledger
            .record_provider_call(
                &ProviderId("aft".into()),
                &SessionId("s".into()),
                &ScopeId("worker-scope".into()),
            )
            .unwrap();
        ledger
            .record_provider_call(
                &ProviderId("aft".into()),
                &SessionId("s".into()),
                &ScopeId("worker-scope".into()),
            )
            .unwrap();
    }
    let mut connection = file_store(&path);
    let mut ledger = open(&mut connection);
    let mut wrong_session = provider_request("wrong-session");
    wrong_session.session = SessionId("other".into());
    let wrong_provider = DeliveryRequest {
        template: None,
        caller: DeliveryCaller::Provider {
            provider: ProviderId("mc".into()),
            delivery_id: "notice".into(),
            scope: ScopeId("worker-scope".into()),
        },
        ..request("wrong-provider")
    };
    let wrong_scope = DeliveryRequest {
        template: None,
        caller: DeliveryCaller::Provider {
            provider: ProviderId("aft".into()),
            delivery_id: "notice".into(),
            scope: ScopeId("head-scope".into()),
        },
        ..request("wrong-scope")
    };
    for wrong in [wrong_session, wrong_provider, wrong_scope] {
        refused(&mut ledger, LedgerRefusal::ProviderTargetNotCalled, |l| {
            l.accept(wrong, Timestamp(0))
        });
    }
    assert!(
        ledger
            .accept(provider_request("provider-effect"), Timestamp(1))
            .unwrap()
            .created
    );
}

#[test]
fn provider_delivery_keeps_its_own_id_and_reports_every_revision() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    ledger
        .record_provider_call(
            &ProviderId("aft".into()),
            &SessionId("s".into()),
            &ScopeId("worker-scope".into()),
        )
        .unwrap();
    ledger
        .accept(provider_request("module-tracking-id"), Timestamp(0))
        .unwrap();
    refused(&mut ledger, LedgerRefusal::CallerIdReuse, |l| {
        l.accept(provider_request("another-tracking-id"), Timestamp(0))
    });
    let changes = record_changes(&mut ledger);
    let id = DeliveryId("module-tracking-id".into());
    ledger
        .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
        .unwrap();
    ledger
        .transition(&id, ReceiptState::OutcomeUnknown, Timestamp(2))
        .unwrap();
    ledger.transition(&id, landed(), Timestamp(3)).unwrap();
    let changes = changes.lock().unwrap().clone();
    assert_eq!(changes.len(), 3);
    for change in &changes {
        assert_eq!(change.receipt.request.delivery_id, id);
        assert_eq!(
            change.receipt.request.caller,
            DeliveryCaller::Provider {
                provider: ProviderId("aft".into()),
                delivery_id: "bash-completed".into(),
                scope: ScopeId("worker-scope".into()),
            }
        );
    }
    assert_eq!(
        changes
            .iter()
            .map(ReceiptChange::resolves_unknown)
            .collect::<Vec<_>>(),
        [false, false, true]
    );
}

#[test]
fn emulated_ids_bytes_anchors_and_order_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut originals = Vec::new();
    {
        let mut connection = file_store(&path);
        let mut ledger = open(&mut connection);
        for (id, sequence) in [("late", 90), ("early", 10), ("same-anchor", 10)] {
            ledger.accept(request(id), Timestamp(0)).unwrap();
            originals.push(
                ledger
                    .record_emulated(
                        &DeliveryId(id.into()),
                        b"\0stable rendered bytes\n",
                        anchor(
                            if sequence == 10 {
                                "host-early"
                            } else {
                                "host-late"
                            },
                            sequence,
                        ),
                    )
                    .unwrap(),
            );
        }
        let mut other = request("other-session");
        other.session = SessionId("other".into());
        ledger.accept(other, Timestamp(0)).unwrap();
        ledger
            .record_emulated(
                &DeliveryId("other-session".into()),
                b"elsewhere",
                anchor("other-tail", 0),
            )
            .unwrap();
    }
    let mut connection = file_store(&path);
    let mut ledger = open(&mut connection);
    let ordered = ledger.steers_to_reinsert(&SessionId("s".into())).unwrap();
    assert_eq!(
        ordered,
        [
            originals[1].clone(),
            originals[2].clone(),
            originals[0].clone()
        ]
    );
    for original in originals {
        assert_eq!(
            ledger
                .record_emulated(
                    &original.delivery_id,
                    &original.bytes,
                    original.anchor.clone()
                )
                .unwrap(),
            original
        );
        refused(&mut ledger, LedgerRefusal::EmulationConflict, |l| {
            l.record_emulated(&original.delivery_id, b"changed", original.anchor.clone())
        });
        refused(&mut ledger, LedgerRefusal::EmulationConflict, |l| {
            l.record_emulated(
                &original.delivery_id,
                &original.bytes,
                anchor("new-tail", 100),
            )
        });
    }
    assert_eq!(
        emulated_message_id(&DeliveryId("effect".into())).0,
        "msg_harness_008c66b6ebf8725c8c4097a73ea6ab56590eecf14c2b56d2ed5cd07cca807320"
    );
    assert_ne!(
        emulated_message_id(&DeliveryId("effect".into())),
        emulated_message_id(&DeliveryId("other-effect".into()))
    );
}

#[test]
fn hand_over_is_recorded_exactly_once_and_stops_reinsertion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let id = DeliveryId("effect".into());
    let original;
    {
        let mut connection = file_store(&path);
        let mut ledger = open(&mut connection);
        ledger.accept(request("effect"), Timestamp(0)).unwrap();
        original = ledger
            .record_emulated(&id, b"rendered", anchor("tail", 1))
            .unwrap();
    }
    {
        let mut connection = file_store(&path);
        let mut ledger = open(&mut connection);
        assert_eq!(
            ledger.steers_to_reinsert(&SessionId("s".into())).unwrap(),
            std::slice::from_ref(&original)
        );
        let handed = ledger
            .hand_over(&id, &original.message_id, &original.bytes)
            .unwrap();
        assert!(handed.handed_over);
        assert_eq!(handed.bytes, original.bytes);
        assert_eq!(handed.message_id, original.message_id);
        assert!(ledger
            .steers_to_reinsert(&SessionId("s".into()))
            .unwrap()
            .is_empty());
    }
    let mut connection = file_store(&path);
    let mut ledger = open(&mut connection);
    refused(&mut ledger, LedgerRefusal::AlreadyHandedOver, |l| {
        l.hand_over(&id, &original.message_id, &original.bytes)
    });
    assert!(ledger
        .steers_to_reinsert(&SessionId("s".into()))
        .unwrap()
        .is_empty());
}

#[test]
fn invalid_emulation_and_hand_over_inputs_leave_records_unchanged() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    refused(&mut ledger, LedgerRefusal::NotFound, |l| {
        l.record_emulated(&DeliveryId("absent".into()), b"bytes", anchor("tail", 1))
    });
    refused(&mut ledger, LedgerRefusal::EmulationNotFound, |l| {
        l.hand_over(
            &DeliveryId("absent".into()),
            &MessageId("x".into()),
            b"bytes",
        )
    });
    let mut queue = request("queue");
    queue.class = DeliveryClass::Queue;
    ledger.accept(queue, Timestamp(0)).unwrap();
    refused(&mut ledger, LedgerRefusal::EmulationRequiresSteer, |l| {
        l.record_emulated(&DeliveryId("queue".into()), b"bytes", anchor("tail", 1))
    });
    let id = DeliveryId("effect".into());
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    let record = ledger
        .record_emulated(&id, b"bytes", anchor("tail", 1))
        .unwrap();
    refused(&mut ledger, LedgerRefusal::EmulationConflict, |l| {
        l.hand_over(&id, &MessageId("wrong".into()), &record.bytes)
    });
    refused(&mut ledger, LedgerRefusal::EmulationConflict, |l| {
        l.hand_over(&id, &record.message_id, b"wrong bytes")
    });
    ledger.accept(request("ended"), Timestamp(0)).unwrap();
    ledger
        .transition(&DeliveryId("ended".into()), not_sent(), Timestamp(1))
        .unwrap();
    refused(&mut ledger, LedgerRefusal::EmulationConflict, |l| {
        l.record_emulated(&DeliveryId("ended".into()), b"bytes", anchor("tail", 1))
    });
}

#[test]
fn emulated_landing_requires_provider_completion_and_a_persisted_steer() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    let id = DeliveryId("effect".into());
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    ledger
        .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
        .unwrap();
    let state = ReceiptState::Landed {
        via: LandedVia::Emulated,
        evidence: LandedEvidence::EmulatedProviderCompletion {
            request_id: RequestId("completed-request".into()),
        },
    };
    refused(&mut ledger, LedgerRefusal::InvalidLandingEvidence, |l| {
        l.transition(&id, state.clone(), Timestamp(2))
    });
    let record = ledger
        .record_emulated(&id, b"rendered", anchor("tail", 1))
        .unwrap();
    for via in [LandedVia::Native, LandedVia::InterruptRestart] {
        refused(&mut ledger, LedgerRefusal::InvalidLandingEvidence, |l| {
            l.transition(
                &id,
                ReceiptState::Landed {
                    via,
                    evidence: LandedEvidence::EmulatedProviderCompletion {
                        request_id: RequestId("completed-request".into()),
                    },
                },
                Timestamp(2),
            )
        });
    }
    let mut queue = request("queue");
    queue.class = DeliveryClass::Queue;
    ledger.accept(queue, Timestamp(0)).unwrap();
    ledger
        .transition(
            &DeliveryId("queue".into()),
            ReceiptState::HandedToHost,
            Timestamp(1),
        )
        .unwrap();
    refused(&mut ledger, LedgerRefusal::InvalidLandingEvidence, |l| {
        l.transition(&DeliveryId("queue".into()), state.clone(), Timestamp(2))
    });
    let receipt = ledger.transition(&id, state, Timestamp(2)).unwrap();
    assert_eq!(
        ledger.steers_to_reinsert(&SessionId("s".into())).unwrap(),
        std::slice::from_ref(&record)
    );
    ledger
        .hand_over(&id, &record.message_id, &record.bytes)
        .unwrap();
    assert_eq!(ledger.record(&id).unwrap(), Some(receipt));
}

#[test]
fn revert_removes_steers_past_host_anchors_but_keeps_receipts() {
    let mut connection = scratch_store();
    let mut ledger = open(&mut connection);
    for (id, tail, sequence) in [
        ("keep", "host-1", 1),
        ("remove", "host-2", 2),
        ("handed", "host-2", 2),
    ] {
        ledger.accept(request(id), Timestamp(0)).unwrap();
        ledger
            .record_emulated(&DeliveryId(id.into()), b"bytes", anchor(tail, sequence))
            .unwrap();
    }
    let id = DeliveryId("handed".into());
    let record = ledger.emulated_record(&id).unwrap().unwrap();
    ledger
        .hand_over(&id, &record.message_id, &record.bytes)
        .unwrap();
    assert_eq!(
        ledger
            .revert_to_branch(&SessionId("s".into()), &[MessageId("host-1".into())])
            .unwrap(),
        2
    );
    assert!(ledger.emulated_record(&id).unwrap().is_none());
    assert!(ledger.record(&id).unwrap().is_some());
    assert_eq!(
        ledger.steers_to_reinsert(&SessionId("s".into())).unwrap()[0]
            .delivery_id
            .0,
        "keep"
    );
    assert_eq!(
        ledger
            .revert_to_branch(&SessionId("s".into()), &[])
            .unwrap(),
        1
    );
    assert!(ledger
        .steers_to_reinsert(&SessionId("s".into()))
        .unwrap()
        .is_empty());
}

#[test]
fn migration_namespace_is_independent_and_newer_schema_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("ledger.sqlite");
    {
        let mut store = file_store(&path);
        store.with_conn(|connection| connection.execute_batch("CREATE TABLE steer_send (sentinel TEXT); INSERT INTO steer_send VALUES ('untouched'); PRAGMA user_version = 17;")).unwrap();
        {
            let ledger = open(&mut store);
            assert_eq!(MIGRATIONS.len(), 5);
            assert_eq!(HARNESS_LEDGER_NAMESPACE, "harness_ledger");
            ledger.store.with_conn(|connection| {
                assert_eq!(connection.query_row("SELECT sentinel FROM steer_send", [], |r| r.get::<_, String>(0))?, "untouched");
                assert_eq!(connection.query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))?, 17);
                assert_eq!(connection.query_row("SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace = ?1", [HARNESS_LEDGER_NAMESPACE], |r| r.get::<_, u32>(0))?, MIGRATION_VERSION);
                assert!(!connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name = 'harness_ledger_migrations')", [], |r| r.get::<_, bool>(0))?);
                Ok(())
            }).unwrap();
        }
        open(&mut store);
        store
            .migrate(
                HARNESS_LEDGER_NAMESPACE,
                &[Migration {
                    version: MIGRATION_VERSION + 1,
                    statements: "SELECT 1;",
                }],
            )
            .unwrap();
    }
    // Reopening must read cortexkit_schema_version and refuse a schema newer than this build.
    let store = file_store(&path);
    let before = snapshot(&store);
    assert!(matches!(
        Ledger::open(Arc::clone(&store.store), HoldLimit(100)),
        Err(LedgerError::Refused(LedgerRefusal::SchemaAhead {
            recorded: 6,
            supported: 5
        }))
    ));
    assert_eq!(snapshot(&store), before);
}

#[test]
fn failed_receipt_write_rolls_back_and_reports_no_change() {
    let mut store = scratch_store();
    let mut ledger = open(&mut store);
    let id = DeliveryId("effect".into());
    ledger.accept(request("effect"), Timestamp(0)).unwrap();
    ledger
        .transition(&id, ReceiptState::HandedToHost, Timestamp(1))
        .unwrap();
    let changes = record_changes(&mut ledger);
    ledger.store.with_conn(|connection| connection.execute_batch("CREATE TRIGGER refuse_landing BEFORE UPDATE ON harness_delivery WHEN NEW.state = 'landed' BEGIN SELECT RAISE(ABORT, 'disk full'); END;")).unwrap();
    let before = snapshot(&ledger.store);
    assert!(matches!(
        ledger.transition(&id, landed(), Timestamp(2)),
        Err(LedgerError::Sqlite(_))
    ));
    assert_eq!(snapshot(&ledger.store), before);
    assert!(changes.lock().unwrap().is_empty());
}

#[test]
fn delete_namespace_does_not_raise_the_rollback_ledger_chain() {
    let mut store = scratch_store();
    store
        .migrate(delete::NAMESPACE, delete::MIGRATIONS)
        .unwrap();
    // Ledger::open applies only the existing ledger chain, as a rollback build would.
    let ledger = open(&mut store);
    assert!(ledger
        .session_receipts(&SessionId("s".into()))
        .unwrap()
        .is_empty());
    assert_eq!(MIGRATION_VERSION, 5);
}

#[test]
fn open_namespace_keeps_deployed_ledger_and_delete_versions_readable() {
    let mut store = scratch_store();
    let mut ledger = open(&mut store);
    ledger.enable_session_deletion().unwrap();
    ledger.enable_session_open().unwrap();
    ledger
        .reserve_open(
            "owner",
            "uuid",
            "digest",
            &SessionId("reserved".into()),
            &serde_json::json!({"pending":true}),
        )
        .unwrap();
    assert!(ledger
        .open_records::<serde_json::Value>(Some("other"))
        .unwrap()
        .is_empty());
    drop(ledger);
    let ledger = open(&mut store);
    ledger.enable_session_deletion().unwrap();
    assert_eq!(MIGRATION_VERSION, 5);
    assert_eq!(delete::VERSION, 1);
    let rows = ledger
        .open_records::<serde_json::Value>(Some("owner"))
        .unwrap();
    assert_eq!(rows[0].session, SessionId("reserved".into()));
    assert_eq!(rows[0].digest, "digest");
    assert_eq!(rows[0].metadata, serde_json::json!({"pending":true}));
}

#[test]
fn remember_session_is_immutable_and_owner_filtered_including_tombstones() {
    let mut store = scratch_store();
    let mut ledger = open(&mut store);
    ledger.enable_session_deletion().unwrap();
    ledger.enable_session_deletion().unwrap();
    let session = SessionId("s".into());
    ledger
        .remember_session("owner", &session, &Some("original"))
        .unwrap();
    ledger
        .remember_session("other", &session, &Some("replacement"))
        .unwrap();
    assert!(ledger
        .managed_sessions::<Option<String>>("other")
        .unwrap()
        .is_empty());
    let rows = ledger.managed_sessions::<Option<String>>("owner").unwrap();
    assert_eq!(rows[0].metadata.as_deref(), Some("original"));
    assert!(!rows[0].deleting);
    assert!(ledger.begin_session_deletion("other", &session).is_err());
    ledger.begin_session_deletion("owner", &session).unwrap();
    assert!(ledger.finish_deletion_step("owner", &session, 2).is_err());
    for step in 1..=3 {
        ledger
            .finish_deletion_step("owner", &session, step)
            .unwrap();
    }
    let rows = ledger.managed_sessions::<Option<String>>("owner").unwrap();
    assert_eq!(rows[0].completed, 3);
    assert_eq!(rows[0].metadata, None);
    assert!(rows[0].deleting);
    assert!(ledger
        .managed_sessions::<Option<String>>("other")
        .unwrap()
        .is_empty());
}

#[test]
fn forget_session_preserves_callback_rows_an_older_build_wrote() {
    let mut store = scratch_store();
    let mut ledger = open(&mut store);
    ledger.enable_session_deletion().unwrap();
    let session = SessionId("s".into());
    ledger
        .remember_session("owner", &session, &Some("metadata"))
        .unwrap();
    ledger.accept(request("retired"), Timestamp(0)).unwrap();
    let receipt = ledger
        .transition(&DeliveryId("retired".into()), not_sent(), Timestamp(1))
        .unwrap();
    // A callback and its refusal, as an older build recorded them for this delivery.
    ledger
        .store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO harness_outbox (recipient, receipt, resolution) VALUES (?1, ?2, 0)",
                params![
                    r#"{"recipient":"core","effect_id":"retired"}"#,
                    serde_json::to_string(&receipt).unwrap()
                ],
            )?;
            c.execute(
                "INSERT INTO harness_callback_refusal VALUES (1, 'refused', 2)",
                [],
            )
        })
        .unwrap();
    ledger
        .save_adapter_checkpoint("pi", &session, &"checkpoint")
        .unwrap();
    ledger.begin_session_deletion("owner", &session).unwrap();
    for step in 1..=3 {
        ledger
            .finish_deletion_step("owner", &session, step)
            .unwrap();
    }
    assert!(ledger.session_receipts(&session).unwrap().is_empty());
    assert_eq!(
        ledger.adapter_checkpoint::<String>("pi", &session).unwrap(),
        None
    );
    store
        .with_conn(|c| {
            assert_eq!(
                c.query_row("SELECT count(*) FROM harness_outbox", [], |r| r
                    .get::<_, u32>(0))?,
                1
            );
            assert_eq!(
                c.query_row("SELECT count(*) FROM harness_callback_refusal", [], |r| r
                    .get::<_, u32>(
                    0
                ))?,
                1
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn deletion_respects_agent_data_fences_and_namespace_ahead() {
    let mut store = scratch_store();
    let mut ledger = open(&mut store);
    ledger.enable_session_deletion().unwrap();
    let session = SessionId("s".into());
    ledger
        .remember_session("owner", &session, &Some("metadata"))
        .unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO harness_agent_fence VALUES ('s','cut','holder')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(ledger.begin_session_deletion("owner", &session).is_err());
    assert!(ledger.finish_deletion_step("owner", &session, 1).is_err());
    store
        .migrate(
            delete::NAMESPACE,
            &[
                delete::MIGRATIONS[0],
                cortexkit_store::Migration {
                    version: 2,
                    statements: "SELECT 1;",
                },
            ],
        )
        .unwrap();
    assert!(ledger.enable_session_deletion().is_err());
}
