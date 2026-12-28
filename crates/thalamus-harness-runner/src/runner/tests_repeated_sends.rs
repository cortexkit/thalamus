//! A caller that got no answer repeats its send after the chat has moved to another computer.
use super::*;
use crate::runner::host::{HeldClassification, CLAUDE_CODE, OPENCODE2, PI};
use crate::runner::stand_in::{binding_as, fixture_for, StandInSession};
use crate::runner::store::truncate::{CutOutcome, LineCut};
use crate::runner::test_providers::{attach_to_runner, Mc};
use crate::runner_snapshot::{self, Source};
use cortexkit_role_llm_runner::delivery_order::{template_digest, PlanSender, Template};
use std::sync::atomic::Ordering;

const HARNESSES: [&str; 3] = [OPENCODE2, CLAUDE_CODE, PI];
const APP_ID: &str = "typed-1";

fn on(harness: &str, module: &str) -> Binding {
    let mut binding = binding_as(module);
    binding.identity = BindIdentity::new(harness, "s1");
    binding
}

fn typed(text: &str, send_id: &str, app_id: Option<&str>) -> Value {
    let mut params = send(text, send_id);
    if let Some(id) = app_id {
        params["client_message_id"] = json!(id);
    }
    params
}

/// A chat whose sends have all landed and been answered.
struct Chat {
    f: Fixture,
    owner: Binding,
    key: String,
}

impl Chat {
    async fn with(harness: &'static str, sends: &[Value]) -> Self {
        Self::on_fixture(fixture_for(harness), harness, sends).await
    }

    async fn on_fixture(f: Fixture, harness: &str, sends: &[Value]) -> Self {
        let owner = on(harness, "prefrontal-core");
        let key = owner.session_ref().unwrap();
        let chat = Self { f, owner, key };
        for params in sends {
            chat.send(params.clone()).await.unwrap();
            chat.answered().await;
        }
        chat
    }

    async fn send(&self, params: Value) -> Result<Value, Refusal> {
        self.f.call(&self.owner, "session.send", params).await
    }

    async fn answered(&self) {
        self.f.handover_finished(&self.key).await;
        self.f.observe(&self.key).await;
        self.f.host.answer(&self.f.host.only(), "Done.");
        self.f.observe(&self.key).await;
    }

    fn record(&self) -> SessionRecord {
        self.f.runner.session(&self.key).unwrap().unwrap()
    }

    /// The host's messages that a person or a module sent.
    fn prompts(&self) -> Vec<(String, String)> {
        let text = |row: &Value| row["text"].as_str().unwrap_or_default().to_owned();
        self.f.host.session(|session| {
            let sent = session.rows.iter().filter(|row| row["type"] == "user");
            sent.map(|row| (row["id"].as_str().unwrap().to_owned(), text(row)))
                .collect()
        })
    }

    fn cut(&self) -> Vec<u8> {
        self.f
            .runner
            .store
            .write(&self.key, |tx| {
                // The stand-in host doesn't resolve output references after a turn.
                for (mid, _) in tx.owed_output_refs()? {
                    tx.finish_output_ref_request(&mid)?;
                }
                Ok(())
            })
            .unwrap();
        let source = Source {
            agent_id: "agent".into(),
            harness: self.owner.harness().into(),
            host_version: "1".into(),
        };
        self.f
            .runner
            .move_snapshot_with_source_for_test(&self.key, Some(source))
    }

    /// This chat on another computer, whose host has its messages. `staged` can change the
    /// arrived rows before the session starts there.
    fn moved_to(&self, f: Fixture, staged: impl FnOnce(&mut Value)) -> Chat {
        let mut state: Value = serde_json::from_slice(&self.cut()).unwrap();
        staged(&mut state);
        // The session is already running there.
        let record = self.record();
        let host = record.host.as_ref().unwrap().id.0.clone();
        let rows = self.f.host.session(|session| session.rows.clone());
        let native = self.f.host.session(|session| session.native.clone());
        let arrived = StandInSession {
            native,
            rows,
            ..StandInSession::default()
        };
        let there = &f.host;
        let sessions = there.sessions.lock();
        sessions.unwrap().insert(host.clone(), arrived);
        let keys = there.keys.lock();
        keys.unwrap().insert(record.key.clone(), host);
        let references = there.references.lock();
        references
            .unwrap()
            .insert(record.key.clone(), self.key.clone());
        f.runner
            .store
            .write(&self.key, |tx| {
                runner_snapshot::apply(tx.tx, state.to_string().as_bytes()).unwrap();
                tx.put_session(&record, 1_000_000)?;
                assert!(runner_snapshot::take_pending(tx.tx, &self.key).unwrap());
                Ok(())
            })
            .unwrap();
        Chat {
            f,
            owner: self.owner.clone(),
            key: self.key.clone(),
        }
    }

    fn moved(&self) -> Chat {
        let hosts = self.f.runner.hosts.keys().next().unwrap();
        let harness = HARNESSES.into_iter().find(|name| name == hosts).unwrap();
        self.moved_to(fixture_for(harness), |_| {})
    }

    /// The sends and runs on record, the deliveries, and what the host was asked to do.
    fn work(&self) -> (i64, i64, i64, usize, usize) {
        let count = |table: &str| -> i64 {
            let sql = format!("SELECT count(*) FROM {table}");
            self.f
                .store
                .with_read(|conn| conn.query_row(&sql, [], |row| row.get(0)))
                .unwrap()
        };
        (
            count("harness_runner_send"),
            count("harness_runner_run"),
            count("harness_delivery"),
            self.f.host.launches.lock().unwrap().len(),
            self.f.host.observations.load(Ordering::SeqCst),
        )
    }

    /// `params` are answered with message `mid`, and nothing else happens.
    async fn assert_delivered(&self, params: Value, mid: &str, case: &str) {
        let before = self.work();
        let answer = self.send(params).await.unwrap();
        let told = json!({"state": "finished", "delivered": {"as": "step", "ref": mid}});
        assert_eq!(answer, told, "{case}");
        self.f.handover_finished(&self.key).await;
        assert_eq!(self.work(), before, "{case}: it starts nothing");
    }

    async fn assert_refused(&self, params: Value, field: &str, case: &str) {
        let before = self.work();
        let refused = self.send(params).await.unwrap_err();
        assert_eq!(refused.code, "send_id_reuse", "{case}: {refused:?}");
        assert_eq!(refused.detail, Some(json!({ "field": field })), "{case}");
        assert_eq!(self.work(), before, "{case}");
    }

    /// `params`, sent by `sender`, reach the host as one more message.
    async fn assert_new_turn(&self, sender: &Binding, params: Value, case: &str) {
        let before = self.prompts();
        let answer = self.f.call(sender, "session.send", params).await.unwrap();
        assert!(answer["run_id"].is_string(), "{case}: {answer}");
        self.f.handover_finished(&self.key).await;
        self.f.observe(&self.key).await;
        assert_eq!(self.prompts().len(), before.len() + 1, "{case}");
    }
}

#[tokio::test]
async fn a_send_repeated_on_another_computer_is_answered_with_its_message() {
    let sends = [
        typed("Look at the build", "app-send", Some(APP_ID)),
        typed("A notice", "notice-send", None),
    ];
    let first = Chat::with(OPENCODE2, &sends).await;
    let sent = first.prompts();
    assert_eq!(sent.len(), 2);
    let there = first.moved();
    // An app's id names the message under whatever `send_id`.
    let again = typed("Look at the build", "again", Some(APP_ID));
    there.assert_delivered(again, &sent[0].0, "app id").await;
    // The session has the same name there, so a caller's `send_id` is the same.
    for (params, (mid, _)) in sends.iter().zip(&sent) {
        there.assert_delivered(params.clone(), mid, "send_id").await;
    }
    // Only the text counts, not what else the app asks for.
    let mut steer = typed("Look at the build", "again", Some(APP_ID));
    steer["delivery"] = json!("steer");
    there
        .assert_delivered(steer, &sent[0].0, "as a steer")
        .await;
    // It was delivered, also when the chat's folder isn't there.
    there.f.runner.look_for_folders(|_| true);
    let again = typed("Look at the build", "once more", Some(APP_ID));
    there.assert_delivered(again, &sent[0].0, "no folder").await;
}

/// The words are compared as the first runner handed them to its host, which is what the
/// receipt has. Hosts treat a number in signs and a leading slash in their own ways, but only
/// after that.
#[tokio::test]
async fn a_repeated_text_compares_equal_on_every_harness() {
    for harness in HARNESSES {
        for text in [
            "Look at the build",
            "As \u{a7}12\u{a7} says, stop",
            "/review it",
        ] {
            let case = format!("{harness}: {text}");
            let params = typed(text, "one", Some(APP_ID));
            let first = Chat::with(harness, std::slice::from_ref(&params)).await;
            let mid = first.prompts()[0].0.clone();
            let mut facts = Vec::new();
            let store = &first.f.runner.store;
            store
                .read(&first.key, |tx| {
                    let moved = std::iter::once(mid.as_str());
                    let add = |_: &str, value: String, _| {
                        facts.push(value);
                        Ok(())
                    };
                    runner_snapshot::display::visit_moved(tx.tx, &first.key, moved, add)
                })
                .unwrap();
            assert_eq!(facts.len(), 1, "{case}");

            let there = Chat::with(harness, &[typed("Hello", "hello", None)]).await;
            let lineage = there.record().lineage;
            let store = &there.f.runner.store;
            store
                .write(&there.key, |tx| {
                    let display = "INSERT INTO harness_runner_imported_display
                         VALUES (?1,'message','moved',?2)";
                    let facts = format!("[{}]", facts[0]);
                    tx.tx.execute(display, [&there.key, &facts])?;
                    tx.tx.execute(
                        "INSERT INTO harness_runner_entry VALUES (?1,?2,90,'moved',1,'user',NULL,
                         'host','d','d',NULL,NULL,NULL,1,1,NULL)",
                        [&there.key, &lineage],
                    )?;
                    let index = "INSERT INTO harness_runner_message_index VALUES (?1,'moved',90,1)";
                    tx.tx.execute(index, [&there.key])?;
                    store::client_messages::fill(tx.tx, &there.key, &lineage, true)
                })
                .unwrap();
            there.assert_delivered(params.clone(), "moved", &case).await;
            let other = typed(&format!("{text} "), "one", Some(APP_ID));
            there
                .assert_refused(other, "client_message_id", &case)
                .await;
        }
    }
}

#[tokio::test]
async fn another_text_under_a_moved_id_is_refused() {
    let first = Chat::with(
        OPENCODE2,
        &[typed("One", "one", Some(APP_ID)), typed("Two", "two", None)],
    )
    .await;
    let there = first.moved();
    let other = typed("Something else", "again", Some(APP_ID));
    there
        .assert_refused(other, "client_message_id", "the app's id")
        .await;
    let other = typed("Something else", "two", None);
    there
        .assert_refused(other, "prompt", "the same send_id")
        .await;
}

#[tokio::test]
async fn a_send_that_no_id_names_starts_a_turn() {
    let first = Chat::with(OPENCODE2, &[typed("Same", "one", Some(APP_ID))]).await;
    let there = first.moved();
    there
        .assert_new_turn(&there.owner, typed("Same", "again", None), "no id")
        .await;

    // Another module's message under the same ids is that module's.
    let there = first.moved();
    let mut record = there.record();
    record.senders =
        serde_json::from_value(json!([PlanSender::new("aft").with_idle_start()])).unwrap();
    let store = &there.f.runner.store;
    store
        .write(&there.key, |tx| tx.put_session(&record, 1_000_000))
        .unwrap();
    let mut params = typed("Same", "one", Some(APP_ID));
    params["delivery"] = json!(["idle_start"]);
    params.as_object_mut().unwrap().remove("model");
    let other = on(OPENCODE2, "aft");
    let answer = there.f.call(&other, "session.send", params).await.unwrap();
    assert!(answer["delivered"]["as"] != "step", "{answer}");
    assert_eq!(there.work().0, 1, "it is a send of its own");
}

/// Prefrontal goes by two names, and a chat can be older than the change from one to the other.
#[tokio::test]
async fn a_message_is_its_senders_under_both_of_prefrontals_names() {
    let first = Chat::with(OPENCODE2, &[typed("Same", "one", Some(APP_ID))]).await;
    let mid = first.prompts()[0].0.clone();
    let mut there = first.moved();
    there.owner = on(OPENCODE2, "prefrontal");
    for (send_id, app_id) in [("one", None), ("again", Some(APP_ID))] {
        let params = typed("Same", send_id, app_id);
        there.assert_delivered(params, &mid, send_id).await;
    }
}

/// A person who undid a message sends its words again: that is a new message.
#[tokio::test]
async fn an_undone_message_can_be_sent_again() {
    for (send_id, app_id) in [("one", None), ("again", Some(APP_ID))] {
        let first = Chat::with(OPENCODE2, &[typed("Same", "one", Some(APP_ID))]).await;
        let there = first.moved();
        let lineage = there.record().lineage;
        let outcome = there
            .f
            .runner
            .store
            .write(&there.key, |tx| {
                let end = tx.entry_catalog(&lineage)?.end;
                let keep_end = tx.entry_catalog(&lineage)?.first_ordinal;
                let cut = LineCut {
                    lineage: lineage.clone(),
                    end,
                    keep_end,
                };
                tx.cut_current_line(&cut, 2)
            })
            .unwrap();
        assert!(matches!(outcome, CutOutcome::Cut(ids) if !ids.is_empty()));
        let sessions = &there.f.host.sessions;
        for session in sessions.lock().unwrap().values_mut() {
            session.rows.clear();
        }
        let params = typed("Same", send_id, app_id);
        there.assert_new_turn(&there.owner, params, send_id).await;
    }
}

/// Nobody knows the whole text of a message that an earlier move split into several.
#[tokio::test]
async fn a_message_without_a_known_text_is_answered_without_a_comparison() {
    let first = Chat::with(OPENCODE2, &[typed("Whole", "one", Some(APP_ID))]).await;
    let mid = first.prompts()[0].0.clone();
    let there = first.moved_to(fixture_for(OPENCODE2), |state| {
        for row in state["tables"]["harness_runner_imported_display"]["rows"]
            .as_array_mut()
            .unwrap()
        {
            if row[0] == "message" {
                let mut facts: Value = serde_json::from_str(row[2].as_str().unwrap()).unwrap();
                assert!(facts[0]["text_sha256"].is_string());
                facts[0]["text_sha256"] = Value::Null;
                row[2] = json!(facts.to_string());
            }
        }
    });
    let params = typed("Other words", "again", Some(APP_ID));
    there.assert_delivered(params, &mid, "split").await;
}

/// A hook changed the text on its way to the host, so an honest repeat has another digest. The
/// runner can't tell it from another text, and doesn't ask the hook again.
#[tokio::test]
async fn a_hooked_text_is_answered_without_a_comparison() {
    let hooked = |f: &Fixture| {
        let mc = Arc::new(Mc::default());
        let subscription = json!({"hook": "pre_user", "ops": ["prepend"],
            "on_unavailable": "refuse", "budget_ms": 1500});
        *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": [subscription.clone()]}));
        *mc.hook_answer.lock().unwrap() = Some(json!({"answer": "ops",
            "ops": [{"op": "prepend", "block": 0, "text": "HOOKED: "}]}));
        attach_to_runner(&f.runner, &f.store, &mc);
        let mut plan = worker_plan();
        plan["step_transform_items"] = json!([{"provider": "magic-context", "params": {},
            "subscriptions": [subscription]}]);
        (mc, plan)
    };
    let f = fixture_for(OPENCODE2);
    let (_, plan) = hooked(&f);
    let mut params = typed("Same", "one", Some(APP_ID));
    params["plan"] = plan;
    params.as_object_mut().unwrap().remove("model");
    let first = Chat::on_fixture(f, OPENCODE2, &[params]).await;
    let sent = first.prompts();
    assert_eq!(sent[0].1, "HOOKED: Same");
    let f = fixture_for(OPENCODE2);
    let (mc, _) = hooked(&f);
    let there = first.moved_to(f, |_| {});
    let mut params = typed("Same", "again", Some(APP_ID));
    params.as_object_mut().unwrap().remove("model");
    there.assert_delivered(params, &sent[0].0, "hooked").await;
    assert!(mc.calls_to("transform.hook").is_empty());
}

/// A template's text is known without the host unless it shows a part's number.
#[tokio::test]
async fn a_repeated_template_is_compared_where_its_text_is_known() {
    let template: Template = serde_json::from_value(json!({"id": "note", "text": "Note {n}",
        "slots": {"n": {"type": "integer", "min": 1, "max": 9}}}))
    .unwrap();
    let digest = template_digest(&template);
    let used = |n: u64, send_id: &str| {
        json!({"send_id": send_id, "delivery": ["idle_start"], "client_message_id": APP_ID,
            "template": {"id": "note", "digest": digest, "slots": {"n": n}}})
    };
    let first = Chat::with(OPENCODE2, &[typed("Hello", "one", None)]).await;
    let mut record = first.record();
    let sender = PlanSender::new("prefrontal-core").with_templates(vec![template]);
    record.senders = serde_json::from_value(json!([sender])).unwrap();
    let store = &first.f.runner.store;
    store
        .write(&first.key, |tx| tx.put_session(&record, 1_000_000))
        .unwrap();
    first.send(used(4, "two")).await.unwrap();
    first.answered().await;
    let sent = first.prompts();
    assert_eq!(sent[1].1, "Note 4");
    let there = first.moved();
    there
        .assert_delivered(used(4, "again"), &sent[1].0, "the same")
        .await;
    there
        .assert_refused(used(5, "again"), "client_message_id", "another number")
        .await;
    there
        .assert_refused(used(5, "again"), "client_message_id", "and again")
        .await;
}

/// The answer needs only the store, so a chat whose host is still recovering gives it too.
#[tokio::test]
async fn a_recovering_chat_answers_a_repeated_send() {
    let first = Chat::with(OPENCODE2, &[typed("Same", "one", Some(APP_ID))]).await;
    let mid = first.prompts()[0].0.clone();
    let there = first.moved();
    there.f.host.held.store(true, Ordering::SeqCst);
    *there.f.host.held_classification.lock().unwrap() = HeldClassification::NotClassified;
    for (send_id, app_id) in [("one", None), ("again", Some(APP_ID))] {
        let params = typed("Same", send_id, app_id);
        there.assert_delivered(params, &mid, send_id).await;
    }
    let refused = there.send(typed("New", "new", None)).await.unwrap_err();
    assert_eq!(refused.detail, Some(json!({"reason": "recovering"})));
}

/// `send_status` answers for the sends on record here, and a repeated message isn't one.
#[tokio::test]
async fn send_status_knows_only_the_sends_on_record() {
    let first = Chat::with(OPENCODE2, &[typed("Same", "one", Some(APP_ID))]).await;
    let there = first.moved();
    there
        .send(typed("Same", "one", Some(APP_ID)))
        .await
        .unwrap();
    let status = json!({"send_id": "one"});
    let refused = there
        .f
        .call(&there.owner, "session.send_status", status)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "unknown_send");
}

/// A chat that comes back to a computer it was on takes the place of the old copy, whose list of
/// sends goes with it.
#[tokio::test]
async fn a_chat_that_returns_answers_for_the_messages_it_brings_back() {
    let first = Chat::with(OPENCODE2, &[typed("Same", "one", Some(APP_ID))]).await;
    let mid = first.prompts()[0].0.clone();
    let there = first.moved();
    let state = there.cut();
    first.f.runner.set_follows_folder(true);
    first
        .f
        .call(&first.owner, "session.head", json!({}))
        .await
        .unwrap();
    let path = || {
        first.f.store.with_read(|db| db.query_row(
        "SELECT json_extract(record,'$.live_folder.workdir') FROM harness_runner_session WHERE session_ref=?1",
        [&first.key], |row| row.get::<_,Option<String>>(0))).unwrap()
    };
    assert!(path().is_some());
    let store = &first.f.runner.store;
    store
        .write(&first.key, |tx| {
            runner_snapshot::reopen(tx.tx, &state).unwrap();
            Ok(())
        })
        .unwrap();
    assert_eq!(path(), None, "returning does not renew the earlier folder");
    for (send_id, app_id) in [("one", None), ("again", Some(APP_ID))] {
        let params = typed("Same", send_id, app_id);
        first.assert_delivered(params, &mid, send_id).await;
    }
}

/// A send that rode on a tool result wrote no message. Its record moves with the chat, and the
/// repeat is answered from that as on the computer it came from.
#[tokio::test]
async fn a_send_that_rode_on_a_result_keeps_its_answer() {
    let first = Chat::with(OPENCODE2, &[typed("Work", "one", None)]).await;
    let reply = first.f.host.session(|session| {
        let last = session.rows.last().unwrap();
        last["id"].as_str().unwrap().to_owned()
    });
    let key = json!(["prefrontal-core", "ride"]).to_string();
    let call_key = format!("{reply}/call");
    let params = json!({"prompt": "A note.", "send_id": "ride",
        "delivery": ["tool_result", "idle_start"], "client_message_id": "ride-1"});
    let mut record: SendRecord = serde_json::from_value(json!({
        "send_id": key, "sender": "prefrontal-core", "lineage": first.record().lineage,
        "fields": crate::runner::send::field_digests(params.as_object().unwrap()).unwrap(),
        "delivery": "tool_result", "run_id": "run", "delivery_id": "ride", "state": "accepted",
        "client_message_id": "ride-1",
        "delivered": {"as": "step", "ref": call_key, "call_key": call_key},
        "first": false, "accepted_at": 1,
        "ordered": {"modes": ["tool_result", "idle_start"], "sender": "prefrontal-core",
            "dedupe_key": null, "expires_at_ms": null, "landed_as": "tool_result"}
    }))
    .unwrap();
    record.ordered.as_mut().unwrap().tool_result = serde_json::from_value(json!({
        "mid": reply, "part": 0, "call_key": call_key, "rendered": "A note.",
        "entry_mid": "ride-entry", "entry": "{}", "at": 5}))
    .unwrap();
    let store = &first.f.runner.store;
    store
        .write(&first.key, |tx| tx.put_send(&key, &record))
        .unwrap();
    let here = first.send(params.clone()).await.unwrap();
    assert_eq!(here["delivered"]["call_key"], json!(call_key), "{here}");
    let there = first.moved();
    assert_eq!(there.send(params).await.unwrap(), here);
}
