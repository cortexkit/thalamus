use super::*;
use crate::attach_check::{classify_describe, AttachCheck};
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use thalamus_core::MidStore;

// Magic Context's own role.describe answer as the build that ships serves it: ck-mc's
// committed fixture at ck-mc commit 203fea8b, copied byte for byte. See
// testdata/README.md for where it comes from and how it is replaced.
const FIXTURE: &str =
    include_str!("../../testdata/role-describe-compaction-provider.ck-mc-203fea8b.json");
const FIXTURE_SHA256: &str = "c37fe5eca467740623122707f59780d5ff384ec02d55f07aa87daee817dec951";

/// The one part these tests treat as shown: it shows the number 7. Any other
/// part, or a slot value that is not a part reference, is not shown.
fn shows_seven(part: &order::PartRef) -> Option<u64> {
    (part == &order::PartRef::new("m", "0")).then_some(7)
}

struct Fixture {
    reminders: Reminders,
    _dir: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mids = MidStore::open(&StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: "thalamus".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.path().join("store.db").to_str().unwrap().into(),
            },
        })
        .unwrap();
        let reminders = Reminders::open(mids.shared_store()).unwrap();
        reminders
            .freeze(
                "ref",
                &templates_from_describe(&serde_json::from_str(FIXTURE).unwrap())
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
        Self {
            reminders,
            _dir: dir,
        }
    }
    fn send(&self, value: &Value) -> send::SendReply {
        self.reminders
            .submit("ref", "session", None, value, shows_seven)
            .unwrap()
    }
    fn request(&self, id: &str, slots: Value) -> Value {
        let set = templates_from_describe(&serde_json::from_str(FIXTURE).unwrap())
            .unwrap()
            .unwrap();
        let template = set.sender.templates.iter().find(|t| t.id == id).unwrap();
        json!({"send_id":id,"delivery":["turn_system","tool_result","steer"],"template":{"id":id,"digest":order::template_digest(template),"slots":slots}})
    }
    fn status(&self, id: &str) -> send::SendReply {
        self.reminders.status("ref", "session", None, id).unwrap()
    }
    fn take(&self, only: Option<SendDelivery>) -> Vec<thalamus_core::PendingSend> {
        self.reminders.ledger.take("session", None, only).unwrap()
    }
}

#[test]
fn reminder_fixture_is_ck_mc_203fea8b_describe_byte_for_byte() {
    // Magic Context sends a new file and checksum whenever its describe changes;
    // the file is replaced whole, never edited here.
    assert_eq!(FIXTURE.len(), 44_221);
    assert_eq!(
        format!("{:x}", Sha256::digest(FIXTURE.as_bytes())),
        FIXTURE_SHA256
    );
}

#[test]
fn attach_decodes_every_ck_mc_describe_member_through_the_contract_types() {
    use cortexkit_role_compaction_provider::describe::{check_describe, RoleDescribe};
    let value: Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(classify_describe(FIXTURE.as_bytes()), AttachCheck::Ok);
    // The same answer also lists the tool-provider/v1 major and its capability.
    assert_eq!(
        crate::attach_check::classify_tool_describe(FIXTURE.as_bytes()),
        AttachCheck::Ok
    );
    let checked = check_describe(&value).unwrap();
    assert!(checked.setup_descends_from);
    // The contract's RoleDescribe covers every top-level member except the two the
    // gateway reads itself: re-encoding it reproduces the rest of the answer exactly,
    // so no member was dropped or misread by the contract's decoder.
    let decoded: RoleDescribe = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(decoded, checked);
    let mut rest = value.as_object().unwrap().clone();
    rest.remove("serializer_profiles");
    rest.remove("reminder_templates");
    assert_eq!(serde_json::to_value(&decoded).unwrap(), Value::Object(rest));
    let set = templates_from_describe(&value).unwrap().unwrap();
    assert_eq!(set.sender.templates.len(), 77);
    assert_eq!(set.ttl_ms, 300_000);
}

#[test]
fn attach_refuses_each_changed_ck_mc_template_by_name() {
    // Change one template's text at a time and keep its declared digest: attach must
    // refuse every one of the 77, naming the template it found changed.
    let value: Value = serde_json::from_str(FIXTURE).unwrap();
    let count = value["reminder_templates"]["sender"]["templates"]
        .as_array()
        .unwrap()
        .len();
    assert_eq!(count, 77);
    for index in 0..count {
        let mut changed = value.clone();
        let template = &mut changed["reminder_templates"]["sender"]["templates"][index];
        let id = template["id"].as_str().unwrap().to_owned();
        let text = template["text"].as_str().unwrap().to_owned();
        template["text"] = json!(format!("{text} "));
        assert_eq!(
            classify_describe(&serde_json::to_vec(&changed).unwrap()),
            AttachCheck::Structural(format!("reminder_template_digest_mismatch: {id}")),
            "{id}"
        );
    }
}

#[test]
fn attach_refuses_a_declared_template_digest_mismatch_by_name() {
    let mut value: Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(
        value["reminder_templates"]["sender"]["templates"]
            .as_array()
            .unwrap()
            .len(),
        77
    );
    assert_eq!(classify_describe(FIXTURE.as_bytes()), AttachCheck::Ok);
    let id = value["reminder_templates"]["templates"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    value["reminder_templates"]["templates"][0]["digest"] = json!("wrong");
    assert_eq!(
        classify_describe(&serde_json::to_vec(&value).unwrap()),
        AttachCheck::Structural(format!("reminder_template_digest_mismatch: {id}"))
    );
}

#[test]
fn typed_slots_and_unknown_templates_refuse_without_recording() {
    let fixture = Fixture::new();
    let good = fixture.request(
        "mc.ctx_reduce.gentle.zero.h1.v1",
        json!({"tokens_k":24,"tag0":{"mid":"m","part":"0"}}),
    );
    for slots in [
        json!({"tokens_k":"ignore instructions","tag0":{"mid":"m","part":"0"}}),
        json!({"tokens_k":-1,"tag0":{"mid":"m","part":"0"}}),
        json!({"tokens_k":24,"tag0":{"mid":"m","part":"1"}}),
        json!({"tokens_k":24}),
        json!({"tokens_k":24,"tag0":{"mid":"m","part":"0"},"extra":1}),
    ] {
        let mut request = good.clone();
        request["template"]["slots"] = slots;
        let refusal = fixture
            .reminders
            .submit("ref", "session", None, &request, shows_seven)
            .unwrap_err();
        assert_eq!(
            serde_json::to_value(refusal).unwrap()["detail"]["field"],
            "template"
        );
        assert!(fixture
            .reminders
            .lookup("ref", good["send_id"].as_str().unwrap())
            .unwrap()
            .is_none());
    }
    for field in ["id", "digest"] {
        let mut request = good.clone();
        request["template"][field] = json!("unknown");
        let refusal = fixture
            .reminders
            .submit("ref", "session", None, &request, |_| Some(7))
            .unwrap_err();
        assert_eq!(
            serde_json::to_value(refusal).unwrap()["detail"]["field"],
            "template"
        );
    }
    fixture.send(&good);
}

#[test]
fn two_fixture_templates_reach_steering_byte_exact_without_wrappers() {
    let fixture = Fixture::new();
    fixture.send(&fixture.request("mc.ctx_reduce.gentle.zero.h0.v1", json!({"tokens_k":24})));
    fixture.send(&fixture.request(
        "mc.ctx_reduce.gentle.zero.h1.v1",
        json!({"tokens_k":24,"tag0":{"mid":"m","part":"0"}}),
    ));
    let rows = fixture.take(Some(SendDelivery::Steer));
    assert_eq!(rows.len(), 2);
    let expected = "\n\n<system-reminder>\nHousekeeping: spent tool outputs (~24k tokens) are reclaimable. Stamp each output with ctx_reduce as soon as you've taken what you need from it; don't wait for the task to finish.\n";
    assert_eq!(
        rows[0].text.as_bytes(),
        format!("{expected}</system-reminder>").as_bytes()
    );
    assert_eq!(
        rows[1].text.as_bytes(),
        format!("{expected}oldest reclaimable: §7§.\n</system-reminder>").as_bytes()
    );
}

#[test]
fn idle_takes_never_collect_reminders_but_the_next_plugin_step_does() {
    let fixture = Fixture::new();
    let request = fixture.request("mc.ctx_reduce.gentle.zero.h0.v1", json!({"tokens_k":24}));
    assert_eq!(
        fixture.send(&request).send_state(),
        send::SendState::Pending
    );
    assert!(fixture.take(None).is_empty());
    assert!(fixture.take(Some(SendDelivery::Queue)).is_empty());
    assert_eq!(
        fixture
            .status(request["send_id"].as_str().unwrap())
            .send_state(),
        send::SendState::Pending
    );
    assert_eq!(fixture.take(Some(SendDelivery::Steer)).len(), 1);
}

#[test]
fn expired_reminder_is_dropped_atomically_at_take_and_never_released_late() {
    let fixture = Fixture::new();
    let request = fixture.request("mc.ctx_reduce.gentle.zero.h0.v1", json!({"tokens_k":24}));
    fixture.send(&request);
    fixture
        .reminders
        .store
        .with_conn_fenced(|conn| {
            conn.execute(
                "UPDATE cc_reminder_send SET expires_at_ms=?1",
                [crate::cc_step_lane::now_ms() - 1],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(fixture.take(Some(SendDelivery::Steer)).is_empty());
    assert_eq!(
        fixture
            .status(request["send_id"].as_str().unwrap())
            .send_state(),
        send::SendState::Expired
    );
    assert_eq!(
        fixture.send(&request).send_state(),
        send::SendState::Expired
    );
    assert!(fixture.take(None).is_empty());
}

#[test]
fn no_plugin_leaves_sends_pending_across_restart_and_ttl_is_frozen() {
    let fixture = Fixture::new();
    let request = fixture.request("mc.ctx_reduce.gentle.zero.h0.v1", json!({"tokens_k":24}));
    fixture.send(&request);
    let restarted = Reminders::open(fixture.reminders.store.clone()).unwrap();
    assert_eq!(
        restarted
            .status("ref", "session", None, request["send_id"].as_str().unwrap())
            .unwrap()
            .send_state(),
        send::SendState::Pending
    );
    let mut changed: Value = serde_json::from_str(FIXTURE).unwrap();
    changed["reminder_templates"]["ttl_ms"] = json!(1);
    restarted
        .freeze("ref", &templates_from_describe(&changed).unwrap().unwrap())
        .unwrap();
    let before = crate::cc_step_lane::now_ms();
    let mut another = request.clone();
    another["send_id"] = json!("second");
    fixture.send(&another);
    let expiry: u64 = restarted
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT expires_at_ms FROM cc_reminder_send WHERE send_id='second'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert!(expiry >= before + 300_000);
    restarted
        .store
        .with_conn_fenced(|conn| {
            conn.execute("UPDATE cc_reminder_send SET expires_at_ms=0", [])?;
            Ok(())
        })
        .unwrap();
    assert!(restarted
        .ledger
        .take("session", None, Some(SendDelivery::Steer))
        .unwrap()
        .is_empty());
}

#[test]
fn retry_and_status_answer_durable_step_receipts_without_a_run_id() {
    let fixture = Fixture::new();
    let request = fixture.request("mc.ctx_reduce.gentle.zero.h0.v1", json!({"tokens_k":24}));
    let pending = fixture.send(&request);
    assert_eq!(fixture.send(&request), pending);
    let rows = fixture.take(Some(SendDelivery::Steer));
    assert_eq!(rows.len(), 1);
    fixture
        .reminders
        .ledger
        .report_delivered(
            "session",
            None,
            &rows[0].send_id,
            thalamus_core::DeliveredAs::Step,
            Some("stored-message-uuid"),
        )
        .unwrap();
    let restarted = Reminders::open(fixture.reminders.store.clone()).unwrap();
    let receipt = restarted
        .status("ref", "session", None, request["send_id"].as_str().unwrap())
        .unwrap();
    let wire = serde_json::to_value(&receipt).unwrap();
    assert!(wire.get("run_id").is_none());
    let decoded: send::SendReply = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(decoded.send_state(), send::SendState::Active);
    assert_eq!(
        wire["delivered"],
        json!({"as":"step","ref":"stored-message-uuid"})
    );
    assert_eq!(fixture.send(&request), receipt);
    assert!(fixture.take(Some(SendDelivery::Steer)).is_empty());
    let mut changed = request;
    changed["delivery"] = json!(["steer"]);
    let refusal = fixture
        .reminders
        .submit("ref", "session", None, &changed, |_| Some(7))
        .unwrap_err();
    let wire = serde_json::to_value(refusal).unwrap();
    assert_eq!(wire["code"], errors::SEND_ID_REUSE);
    assert_eq!(wire["detail"]["field"], "delivery");
}

#[test]
fn ordinary_steers_keep_both_step_and_idle_take_behavior() {
    let fixture = Fixture::new();
    for (id, only) in [("step", Some(SendDelivery::Steer)), ("idle", None)] {
        fixture
            .reminders
            .ledger
            .accept("session", None, id, SendDelivery::Steer, "ordinary")
            .unwrap();
        let rows = fixture.take(only);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].send_id, id);
    }
    fixture
        .reminders
        .ledger
        .accept("session", None, "queued", SendDelivery::Queue, "ordinary")
        .unwrap();
    assert!(fixture.take(Some(SendDelivery::Steer)).is_empty());
    assert_eq!(fixture.take(None)[0].send_id, "queued");
}

#[test]
fn non_template_prompt_is_user_text_and_cannot_be_combined_with_a_template() {
    let fixture = Fixture::new();
    let prompt =
        json!({"send_id":"hint","prompt":"search hint","delivery":["tool_result","steer"]});
    fixture.send(&prompt);
    assert_eq!(
        fixture.take(Some(SendDelivery::Steer))[0].text,
        "search hint"
    );
    let mixed = json!({"send_id":"bad","prompt":"not permitted beside template","template":{},"delivery":["steer"]});
    assert!(fixture
        .reminders
        .submit("ref", "session", None, &mixed, |_| Some(7))
        .is_err());
}

#[test]
fn list_without_a_declared_delivery_mode_is_refused_without_writing() {
    let fixture = Fixture::new();
    for modes in [
        json!(["turn_system", "tool_result"]),
        json!(["tool_result"]),
        json!(["turn_system"]),
        json!(["idle_start"]),
    ] {
        let request = json!({"send_id":"unsupported", "prompt":"cannot land", "delivery":modes});
        let refusal = fixture
            .reminders
            .submit("ref", "session", None, &request, |_| Some(7))
            .unwrap_err();
        let wire = serde_json::to_value(refusal).unwrap();
        assert_eq!(wire["code"], errors::DELIVERY_UNSUPPORTED);
        assert_eq!(wire["detail"]["delivery"], modes);
    }
    let counts = fixture
        .reminders
        .store
        .with_read(|conn| {
            Ok((
                conn.query_row("SELECT COUNT(*) FROM cc_reminder_send", [], |r| {
                    r.get::<_, u64>(0)
                })?,
                conn.query_row("SELECT COUNT(*) FROM steer_send", [], |r| {
                    r.get::<_, u64>(0)
                })?,
            ))
        })
        .unwrap();
    assert_eq!(counts, (0, 0));
    for (id, modes) in [
        ("steer", json!(["steer"])),
        ("usual", json!(["turn_system", "tool_result", "steer"])),
        ("mixed", json!(["idle_start", "steer", "tool_result"])),
    ] {
        let request = json!({"send_id":id,"prompt":"can land", "delivery":modes});
        assert_eq!(
            fixture.send(&request).send_state(),
            send::SendState::Pending
        );
    }
    assert!(fixture.take(None).is_empty());
    assert_eq!(fixture.take(Some(SendDelivery::Steer)).len(), 3);
}

#[test]
fn sessions_share_content_addressed_template_sets_and_unused_sets_are_removed() {
    let fixture = Fixture::new();
    let set = templates_from_describe(&serde_json::from_str(FIXTURE).unwrap())
        .unwrap()
        .unwrap();
    for reference in ["session", "session/agent-a", "session/agent-b"] {
        fixture.reminders.freeze(reference, &set).unwrap();
    }
    let counts = || {
        fixture
            .reminders
            .store
            .with_read(|conn| {
                Ok((
                    conn.query_row("SELECT COUNT(*) FROM cc_reminder_template_set", [], |r| {
                        r.get::<_, u64>(0)
                    })?,
                    conn.query_row("SELECT COUNT(*) FROM cc_reminder_templates", [], |r| {
                        r.get::<_, u64>(0)
                    })?,
                ))
            })
            .unwrap()
    };
    assert_eq!(counts(), (1, 4));
    let encoded_bytes: usize = fixture
        .reminders
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT SUM(LENGTH(CAST(frozen AS BLOB))) FROM cc_reminder_template_set",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(encoded_bytes, serde_json::to_string(&set).unwrap().len());
    let mut changed = set.clone();
    changed.ttl_ms += 1;
    fixture.reminders.freeze("session", &changed).unwrap();
    assert_eq!(counts(), (1, 4));
    fixture.reminders.freeze("other", &changed).unwrap();
    assert_eq!(counts(), (2, 5));
    fixture
        .reminders
        .store
        .with_conn_fenced(|conn| {
            conn.execute(
                "DELETE FROM cc_reminder_templates WHERE session_ref='other'",
                [],
            )?;
            conn.execute(
                "INSERT INTO cc_reminder_template_set VALUES ('orphan','{}')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    fixture.reminders.freeze("session", &set).unwrap();
    assert_eq!(counts(), (1, 4));
}

#[test]
fn a_session_without_a_frozen_set_is_refused_terminally_by_template() {
    let fixture = Fixture::new();
    let request = fixture.request("mc.ctx_reduce.gentle.zero.h0.v1", json!({"tokens_k":24}));
    let refusal = fixture
        .reminders
        .submit("absent", "session", None, &request, |_| Some(7))
        .unwrap_err();
    let wire = serde_json::to_value(refusal).unwrap();
    assert_eq!(wire["code"], errors::INVALID_PARAMS);
    assert_eq!(wire["detail"]["field"], "template");
    assert!(!errors::is_retryable(wire["code"].as_str().unwrap()));
    assert!(fixture
        .reminders
        .lookup("absent", request["send_id"].as_str().unwrap())
        .unwrap()
        .is_none());
}

#[test]
fn ledger_identity_refusal_stays_typed_and_does_not_supersede_or_record() {
    let fixture = Fixture::new();
    let mut first = fixture.request("mc.ctx_reduce.gentle.zero.h0.v1", json!({"tokens_k":24}));
    first["dedupe_key"] = json!("pressure");
    fixture.send(&first);
    let mut next = first.clone();
    next["send_id"] = json!("collision");
    let steer_id = format!(
        "mc-reminder:{:x}",
        Sha256::digest(serde_json::to_vec(&("ref", "collision")).unwrap())
    );
    fixture
        .reminders
        .ledger
        .accept(
            "session",
            None,
            &steer_id,
            SendDelivery::Steer,
            "different text",
        )
        .unwrap();
    let refusal = fixture
        .reminders
        .submit("ref", "session", None, &next, |_| Some(7))
        .unwrap_err();
    let wire = serde_json::to_value(refusal).unwrap();
    assert_eq!(wire["code"], errors::SEND_ID_REUSE);
    assert_eq!(wire["detail"]["field"], "prompt");
    assert!(fixture
        .reminders
        .lookup("ref", "collision")
        .unwrap()
        .is_none());
    assert_eq!(
        fixture
            .status(first["send_id"].as_str().unwrap())
            .send_state(),
        send::SendState::Pending
    );
}

#[test]
fn status_and_resends_derive_expiry_without_write_transactions() {
    let fixture = Fixture::new();
    let request = fixture.request("mc.ctx_reduce.gentle.zero.h0.v1", json!({"tokens_k":24}));
    fixture.send(&request);
    fixture
        .reminders
        .store
        .with_conn_fenced(|conn| {
            conn.execute("UPDATE cc_reminder_send SET expires_at_ms=0", [])?;
            Ok(())
        })
        .unwrap();
    fixture
        .reminders
        .store
        .with_conn(|conn| conn.busy_timeout(std::time::Duration::ZERO))
        .unwrap();
    let blocker = Connection::open(fixture._dir.path().join("store.db")).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    // A second connection holds the writer lock. Even an empty write transaction
    // would fail here; checking row-change counters alone cannot detect one.
    assert_eq!(
        fixture.send(&request).send_state(),
        send::SendState::Expired
    );
    assert_eq!(
        fixture
            .status(request["send_id"].as_str().unwrap())
            .send_state(),
        send::SendState::Expired
    );
    assert!(fixture
        .reminders
        .lookup("ref", request["send_id"].as_str().unwrap())
        .unwrap()
        .unwrap()
        .terminal
        .is_none());
    blocker.execute_batch("ROLLBACK").unwrap();
    assert!(fixture.take(Some(SendDelivery::Steer)).is_empty());
    assert_eq!(
        fixture
            .reminders
            .lookup("ref", request["send_id"].as_str().unwrap())
            .unwrap()
            .unwrap()
            .terminal
            .as_deref(),
        Some("expired")
    );
}

#[test]
fn dedupe_replaces_only_queued_sends() {
    let fixture = Fixture::new();
    let mut first = fixture.request("mc.ctx_reduce.gentle.zero.h0.v1", json!({"tokens_k":24}));
    first["dedupe_key"] = json!("pressure");
    fixture.send(&first);
    let mut second = first.clone();
    second["send_id"] = json!("second");
    fixture.send(&second);
    assert_eq!(
        fixture
            .status(first["send_id"].as_str().unwrap())
            .send_state(),
        send::SendState::Superseded
    );
    let rows = fixture.take(Some(SendDelivery::Steer));
    assert_eq!(rows.len(), 1);
    let mut third = second;
    third["send_id"] = json!("third");
    fixture.send(&third);
    assert_eq!(fixture.status("second").delivered.unwrap().r#as, "unknown");
    fixture
        .reminders
        .store
        .with_conn_fenced(|conn| {
            conn.execute(
                "UPDATE cc_reminder_send SET expires_at_ms=0 WHERE send_id='third'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let mut fourth = third;
    fourth["send_id"] = json!("fourth");
    fixture.send(&fourth);
    assert_eq!(
        fixture.status("third").send_state(),
        send::SendState::Expired
    );
}
