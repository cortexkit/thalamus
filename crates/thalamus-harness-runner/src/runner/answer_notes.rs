//! The `tool_result` delivery mode on a host whose agent keeps what the module's own tool
//! server answers, and sends it in every later model request by itself (Antigravity).
//!
//! The tool server adds the waiting sends' texts to the end of a plan tool's answer. The
//! agent then stores them as part of the result, so nothing has to add them again
//! (`request_rides` does that on the other hosts). Between the answer and that store the
//! answer can be lost: the turn is stopped, or the agent or the module ends. So a send goes
//! through two records here:
//!
//! 1. Before the answer goes out, the send is marked as given to that call
//!    ([`OrderedSend::in_answer`](super::delivery::OrderedSend::in_answer)). It isn't
//!    delivered yet, and no other boundary takes it.
//! 2. **The agent's stored result decides.** When it ends in the text, the send has landed on
//!    that call. When the call's step is over without the text, no model request ever carried
//!    it, and the send waits again.
//!
//! Both follow from the stores alone, so a restart at any moment ends in the same place: the
//! mark says which call to look at, and the agent's step says what became of it.
//!
//! The landing is the record the other hosts keep, with one difference in its use: the text
//! is already in the stored result, so readers of that result are given it without the text
//! ([`crate::neutral::antigravity::without_notes`]).
use super::request_rides::{entry, waiting_for_a_result, RequestCarrier};
use super::tool_result::{entry_mid, ride_forms, Landing, SEPARATOR};
use super::*;
use crate::neutral::antigravity::without_notes;
use cortexkit_role_llm_runner::{
    delivery_order::{Boundary, Mode},
    send::delivered_as,
};
use std::collections::BTreeSet;

/// The tool call whose answer was given a send's text ([`OrderedSend::in_answer`]).
///
/// [`OrderedSend::in_answer`]: super::delivery::OrderedSend::in_answer
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InAnswer {
    /// The reply that made the call, and the call's place in it.
    pub mid: String,
    pub part: u32,
    /// `<reply id>/<the model's call id>`.
    pub call_key: String,
    /// The message the agent stores the call's result as.
    pub result: String,
    /// The bytes added to the answer.
    pub rendered: String,
    /// The text's place among those added to this answer.
    pub place: usize,
    /// The run whose turn made the call.
    pub run: Option<String>,
}

/// What a call's answer carries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AnswerNotes {
    /// The bytes to put at the end of the answer's text.
    pub text: String,
    /// The waiting sends that didn't fit into this answer.
    pub left: Vec<String>,
}

fn in_answer(send: &SendRecord) -> Option<&InAnswer> {
    send.ordered.as_ref()?.in_answer.as_ref()
}

/// Whether `send` was given to a tool call whose stored result hasn't been seen yet.
pub(super) fn is_in_answer(send: &SendRecord) -> bool {
    in_answer(send).is_some()
}

impl Runner {
    fn waiting_notes(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        sends: &[SendRecord],
    ) -> Result<Vec<usize>, Error> {
        let boundary = Boundary::default()
            .with_tool_result()
            .with_run_in_progress();
        Ok(waiting_for_a_result(
            &session.lineage,
            sends,
            false,
            &self.delivery_describe(&session.harness),
            boundary,
            self.now(),
            self.waiting_join_terms(session_ref, &session.lineage, sends)?,
        )
        .into_iter()
        .filter(|(_, mode)| *mode == Mode::ToolResult)
        .map(|(index, _)| index)
        .collect())
    }

    /// What the answer to the call `carrier` names carries: the sends given to it before (the
    /// agent asks again after a lost connection), then every send waiting for a tool result,
    /// in order, for as long as `fits` takes the text so far with the send's. Recorded before
    /// it is answered here. `fits` is `None` for an answer that can take no text.
    pub async fn notes_for_answer(
        &self,
        session_ref: &str,
        carrier: &RequestCarrier,
        fits: Option<&(dyn Fn(&str) -> bool + Sync)>,
    ) -> Result<AnswerNotes, Error> {
        // Most calls find no send at all, and take no lock for it.
        if self
            .store
            .read(session_ref, |tx| tx.live_sends::<SendRecord>())?
            .is_empty()
        {
            return Ok(AnswerNotes::default());
        }
        let _guard = self.lock(session_ref).await;
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(AnswerNotes::default());
        };
        let mut sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.live_sends())?;
        let mut before: Vec<&InAnswer> = sends
            .iter()
            .filter_map(in_answer)
            .filter(|given| given.call_key == carrier.call_key)
            .collect();
        before.sort_by_key(|given| given.place);
        let mut place = before.last().map_or(0, |given| given.place + 1);
        let mut notes = AnswerNotes {
            text: before.iter().map(|given| given.rendered.as_str()).collect(),
            left: Vec::new(),
        };
        if session.expired_at.is_some() || self.keeps_waiting_sends(session_ref)? {
            return Ok(notes);
        }
        let waiting = self.waiting_notes(session_ref, &session, &sends)?;
        if waiting.is_empty() {
            return Ok(notes);
        }
        let runs: Vec<super::read::RunMeta> = self.store.read(session_ref, |tx| tx.live_runs())?;
        let Some(run) = runs.iter().rev().find(|run| {
            run.lineage == session.lineage && matches!(run.state.as_str(), "active" | "pending")
        }) else {
            return Ok(notes);
        };
        let mut given = Vec::new();
        for index in waiting {
            let send = &mut sends[index];
            if !super::temperature::Terms::of(run).admit(send) {
                continue;
            }
            let (Some(text), Some(ordered)) = (&send.prompt, &mut send.ordered) else {
                continue;
            };
            let rendered = format!("{SEPARATOR}{text}");
            let with = format!("{}{rendered}", notes.text);
            if !fits.is_some_and(|fits| fits(&with)) {
                notes.left.push(send.send_id.clone());
                continue;
            }
            notes.text = with;
            ordered.landed_as = Some(Mode::ToolResult);
            ordered.in_answer = Some(InAnswer {
                mid: carrier.mid.clone(),
                part: carrier.part,
                call_key: carrier.call_key.clone(),
                result: carrier.result.0.clone(),
                rendered,
                place,
                run: Some(run.run_id.clone()),
            });
            // Chosen, so no other boundary takes it. The text stays with the send: it waits
            // again if the agent never stores this answer.
            send.delivery = Mode::ToolResult.as_str().into();
            place += 1;
            given.push(index);
        }
        if !given.is_empty() {
            self.store.write(session_ref, |tx| {
                for index in given {
                    tx.put_send(&sends[index].send_id, &sends[index])?;
                }
                Ok(())
            })?;
        }
        Ok(notes)
    }

    /// The calls whose answers were given sends that are still undecided: each call's key and
    /// the message its result is stored as.
    pub fn answers_with_notes(&self, session_ref: &str) -> Result<BTreeMap<String, String>, Error> {
        let sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.live_sends())?;
        Ok(sends
            .iter()
            .filter_map(in_answer)
            .map(|given| (given.call_key.clone(), given.result.clone()))
            .collect())
    }

    /// Decide the sends given to the answer of call `call_key` by the text the agent stored
    /// as its result, `None` when the call is over without one. The ones it ends in have
    /// landed; the others wait again. Answers how many bytes of `stored` are theirs.
    pub async fn settle_answer(
        &self,
        session_ref: &str,
        call_key: &str,
        stored: Option<&str>,
    ) -> Result<usize, Error> {
        let _guard = self.lock(session_ref).await;
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(0);
        };
        let now = self.now();
        let mut sends: Vec<(InAnswer, SendRecord)> = self
            .store
            .read(session_ref, |tx| tx.live_sends::<SendRecord>())?
            .into_iter()
            .filter_map(|send| Some((in_answer(&send)?.clone(), send)))
            .filter(|(given, _)| given.call_key == call_key)
            .collect();
        if sends.is_empty() {
            return Ok(0);
        }
        sends.sort_by_key(|(given, _)| given.place);
        let texts: Vec<&str> = sends
            .iter()
            .map(|(given, _)| given.rendered.as_str())
            .collect();
        let (rest, held) = without_notes(stored.unwrap_or_default(), &texts);
        let bytes = stored.map_or(0, str::len) - rest.len();
        let held: BTreeSet<usize> = held.into_iter().collect();
        let (landed, lost): (Vec<_>, Vec<_>) = sends
            .into_iter()
            .enumerate()
            .partition(|(at, _)| held.contains(at));
        if !lost.is_empty() {
            tracing::info!(target: "runner", session = %session_ref, %call_key, sends = lost.len(),
                "a tool call ended without storing the notes its answer was given; they wait again");
        }
        let served = match landed.first() {
            None => None,
            Some((_, (given, _))) => {
                let keys = super::call_identity::CallKeys::of(&session);
                let id = given
                    .call_key
                    .strip_prefix(&format!("{}/", given.mid))
                    .unwrap_or(&given.call_key);
                Some(
                    self.store
                        .snapshot(session_ref, |tx| keys.step_call(tx, &given.mid, id))?,
                )
            }
        };
        let run = landed.first().and_then(|(_, (given, _))| given.run.clone());
        // The message the agent stores this call's result as.
        let result = landed.first().map(|(_, (given, _))| given.result.clone());
        let mut notices = Vec::new();
        let mut landed: Vec<SendRecord> = landed
            .into_iter()
            .zip(served.iter().cycle())
            .map(|((_, (given, mut send)), served)| {
                let text = send.prompt.take().unwrap_or_default();
                let entry_mid = entry_mid(&send.send_id);
                let mut delivered = Delivered::new(delivered_as::STEP).with_call_key(&served.key);
                if let Some(carrier) = &served.carrier {
                    delivered = delivered.with_call_carrier(carrier);
                }
                send.delivered = Some(delivered);
                let ordered = send.ordered.as_mut().expect("only an ordered send rides");
                let landing = Landing {
                    entry: entry(
                        &session.harness,
                        &entry_mid,
                        &given.call_key,
                        &text,
                        now,
                        Mode::ToolResult,
                    )
                    .to_string(),
                    mid: given.mid,
                    part: given.part,
                    call_key: given.call_key,
                    rendered: given.rendered,
                    entry_mid,
                    at: now,
                    forms: Some(ride_forms(&ordered.modes)),
                };
                ordered.in_answer = None;
                ordered.tool_result = Some(landing.clone());
                let fact = super::notices::fact(&send, &landing, 0, served);
                notices.push(super::notices::delivered_event(&fact, &given.result));
                send
            })
            .collect();
        self.store.write(session_ref, |tx| {
            if let Some(result) = &result {
                tx.name_stored_result(&session.lineage, result, &mut landed)?;
                tx.put_ride_sends(run.as_deref(), &mut landed)?;
            }
            for (_, (_, mut send)) in lost {
                if let Some(ordered) = &mut send.ordered {
                    ordered.in_answer = None;
                    ordered.landed_as = None;
                }
                send.delivery.clear();
                tx.put_send(&send.send_id, &send)?;
            }
            for (send, notice) in landed.iter().zip(notices) {
                tx.event(super::notices::receipt_event(send));
                tx.event(notice);
            }
            Ok(())
        })?;
        // A send that waits again may start a run of its own now.
        self.wake.notify_one();
        Ok(bytes)
    }

    /// A model request goes out whose tool results carried none of the waiting sends: from now
    /// on each takes the next mode of its list. With `only`, just the ones named. Answers
    /// whether there were any.
    pub async fn pass_notes(
        &self,
        session_ref: &str,
        only: Option<&BTreeSet<String>>,
    ) -> Result<bool, Error> {
        let _guard = self.lock(session_ref).await;
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(false);
        };
        let mut sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.live_sends())?;
        let mut passed: Vec<usize> = self.waiting_notes(session_ref, &session, &sends)?;
        passed.retain(|index| only.is_none_or(|only| only.contains(&sends[*index].send_id)));
        if passed.is_empty() {
            return Ok(false);
        }
        self.store.write(session_ref, |tx| {
            for index in passed {
                let send = &mut sends[index];
                if let Some(ordered) = &mut send.ordered {
                    ordered.tool_result_passed = true;
                }
                tx.put_send(&send.send_id, send)?;
            }
            Ok(())
        })?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::stand_in::{binding_as, fixture_for, Fixture};

    const CALL: &str = "step-1/call/1";

    fn as_module(module: &str) -> Binding {
        let mut binding = binding_as(module);
        binding.identity = BindIdentity::new(host::ANTIGRAVITY, "s1");
        binding
    }

    /// A chat with a run going, whose plan names `aft` and the person's app as senders.
    async fn running() -> (Fixture, String) {
        let f = fixture_for(host::ANTIGRAVITY);
        let owner = as_module("prefrontal-core");
        let mut plan = super::super::tests::worker_plan();
        plan["senders"] =
            json!([{"module": "aft"}, {"module": "app", "person": true, "idle_start": true}]);
        f.call(
            &owner,
            "session.send",
            json!({"prompt": "go", "send_id": "start", "plan": plan,
                "model": {"provider": "google", "model": "gemini"}}),
        )
        .await
        .unwrap();
        let reference = owner.session_ref().unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        (f, reference)
    }

    async fn note(f: &Fixture, id: &str, text: &str) -> Value {
        let send = json!({"send_id": id, "prompt": text, "delivery": ["tool_result"]});
        f.call(&as_module("aft"), "session.send", send)
            .await
            .unwrap()
    }

    async fn status(f: &Fixture, id: &str) -> Value {
        f.call(
            &as_module("aft"),
            "session.send_status",
            json!({"send_id": id}),
        )
        .await
        .unwrap()
    }

    fn call(key: &str) -> RequestCarrier {
        RequestCarrier {
            mid: "step-1".into(),
            part: 1,
            call_key: key.into(),
            result: ("step-2".into(), 0),
        }
    }

    async fn answer(f: &Fixture, reference: &str, key: &str) -> AnswerNotes {
        f.runner
            .notes_for_answer(reference, &call(key), Some(&|_| true))
            .await
            .unwrap()
    }

    /// A backup can be taken while a note's words wait in an answer, and the chat be removed
    /// afterwards: the restored copy then goes from that state straight to its removal.
    #[tokio::test]
    async fn a_removed_chat_keeps_none_of_the_words_of_a_send() {
        const WORDS: &str = "words of a person";
        const SCHEMA: &str = "what the answer is about";
        const PARAMETER: &str = "a hook's parameter";
        let (f, reference) = running().await;
        note(&f, "note", WORDS).await;
        assert!(answer(&f, &reference, CALL).await.text.contains(WORDS));
        let mut structured = super::super::tests::send("answer as JSON", "structured");
        structured["model"] = json!({"provider": "google", "model": "gemini"});
        structured["structured_output"] = json!({"mode": "submit_tool", "schema":
            {"type": "object", "description": SCHEMA}});
        f.call(&as_module("prefrontal-core"), "session.send", structured)
            .await
            .unwrap();
        let sends = || {
            let sends = f.runner.store.read(&reference, |tx| tx.sends::<Value>());
            serde_json::to_string(&sends.unwrap()).unwrap()
        };
        let stored = f.runner.store.read(&reference, |tx| tx.sends::<Value>());
        let stored = stored.unwrap();
        let waiting = stored
            .iter()
            .find(|send| !send["ordered"]["in_answer"].is_null());
        let rendered = &waiting.unwrap()["ordered"]["in_answer"]["rendered"];
        assert!(rendered.to_string().contains(WORDS), "{stored:?}");
        assert!(sends().contains(SCHEMA), "{stored:?}");

        let mut session = f.runner.session(&reference).unwrap().unwrap();
        session.launch.submit = Some(json!({"schema": {"description": SCHEMA}}));
        session.turn_end_word = Some(PARAMETER.into());
        session.step_items = serde_json::from_value(json!([{"provider": "hooks",
            "params": {"text": PARAMETER}, "subscriptions": []}]))
        .unwrap();
        let now = f.runner.now();
        f.runner.retire(&reference, &mut session, now).unwrap();
        let stored = f.runner.store.read(&reference, |tx| tx.session::<Value>());
        let stored = stored.unwrap().unwrap().to_string();
        for words in [WORDS, SCHEMA, PARAMETER] {
            assert!(!stored.contains(words), "{words}: {stored}");
        }
        assert!(!sends().contains(WORDS), "{}", sends());
        assert!(!sends().contains(SCHEMA), "{}", sends());
        assert!(sends().contains("structured"), "its ids stay");
    }

    #[tokio::test]
    async fn a_note_is_delivered_once_the_agent_stored_the_answer_that_carries_it() {
        let (f, reference) = running().await;
        note(&f, "first", "one").await;
        note(&f, "second", "two").await;
        let given = answer(&f, &reference, CALL).await;
        assert_eq!(given.text, "\n\none\n\ntwo");
        assert_eq!(status(&f, "first").await["state"], "pending");
        assert!(status(&f, "first").await.get("delivered").is_none());
        // No other answer takes them, and the same call answered again carries them again.
        assert_eq!(
            answer(&f, &reference, "step-1/other").await,
            AnswerNotes::default()
        );
        f.observe(&reference).await;
        note(&f, "third", "three").await;
        assert_eq!(
            answer(&f, &reference, CALL).await.text,
            "\n\none\n\ntwo\n\nthree"
        );

        // The agent kept the first of the two answers.
        let stored = "the tool's words\n\none\n\ntwo";
        let bytes = f
            .runner
            .settle_answer(&reference, CALL, Some(stored))
            .await
            .unwrap();
        assert_eq!(bytes, "\n\none\n\ntwo".len());
        for id in ["first", "second"] {
            let landed = status(&f, id).await;
            assert_eq!(landed["delivered"]["as"], "step", "{landed}");
            assert_eq!(landed["delivered"]["call_key"], CALL, "{landed}");
            // The runner hasn't taken in the message that holds the result yet.
            assert!(landed["delivered"].get("ref").is_none(), "{landed}");
            assert!(landed["run_id"].is_string(), "{landed}");
        }
        assert_eq!(status(&f, "third").await["state"], "pending");
        assert_eq!(
            answer(&f, &reference, "step-1/other").await.text,
            "\n\nthree"
        );
        // Settled for good.
        f.runner
            .settle_answer(&reference, CALL, None)
            .await
            .unwrap();
        assert!(status(&f, "first").await["delivered"].is_object());
    }

    #[tokio::test]
    async fn a_note_whose_answer_was_never_stored_waits_again() {
        let (mut f, reference) = running().await;
        let sent = note(&f, "note", "words").await;
        assert_eq!(answer(&f, &reference, CALL).await.text, "\n\nwords");
        // The module starts again: its own record still says which call to look at.
        f.restart();
        assert_eq!(
            f.runner.answers_with_notes(&reference).unwrap(),
            [(CALL.to_owned(), "step-2".to_owned())].into()
        );
        let withdraw = json!({"submission_id": sent["submission_id"]});
        let withdrawn = f
            .call(&as_module("aft"), "session.retract", withdraw.clone())
            .await
            .unwrap();
        assert_eq!(withdrawn, "already_started", "the agent may have it");
        f.runner
            .settle_answer(&reference, CALL, Some("another answer"))
            .await
            .unwrap();
        assert!(f.runner.answers_with_notes(&reference).unwrap().is_empty());
        assert_eq!(status(&f, "note").await["state"], "pending");
        assert_eq!(
            answer(&f, &reference, "step-3/next").await.text,
            "\n\nwords"
        );
        f.runner
            .settle_answer(&reference, "step-3/next", None)
            .await
            .unwrap();
        let withdrawn = f
            .call(&as_module("aft"), "session.retract", withdraw)
            .await
            .unwrap();
        assert_eq!(withdrawn, "retracted");
    }

    #[tokio::test]
    async fn a_note_without_room_stays_and_takes_the_next_mode_of_its_list() {
        let (f, reference) = running().await;
        note(&f, "long", "a long note").await;
        note(&f, "short", "short").await;
        let given = f
            .runner
            .notes_for_answer(&reference, &call(CALL), Some(&|notes| notes.len() < 10))
            .await
            .unwrap();
        assert_eq!(given.text, "\n\nshort");
        let long = json!(["aft", "long"]).to_string();
        assert_eq!(given.left, std::slice::from_ref(&long));
        // An answer that takes no text leaves every note.
        let none = f
            .runner
            .notes_for_answer(&reference, &call("step-1/picture"), None)
            .await
            .unwrap();
        assert_eq!((none.text.as_str(), none.left.len()), ("", 1));

        let sends = || -> Vec<SendRecord> {
            f.runner
                .store
                .read(&reference, |tx| tx.live_sends())
                .unwrap()
        };
        let passed = || {
            sends()
                .iter()
                .find(|send| send.send_id == long)
                .unwrap()
                .ordered
                .as_ref()
                .unwrap()
                .tool_result_passed
        };
        let named = |id: &str| Some(BTreeSet::from([json!(["aft", id]).to_string()]));
        // A note already in an answer isn't passed over.
        assert!(!f
            .runner
            .pass_notes(&reference, named("short").as_ref())
            .await
            .unwrap());
        assert!(!passed());
        assert!(f
            .runner
            .pass_notes(&reference, named("long").as_ref())
            .await
            .unwrap());
        assert!(passed());
        // A later result with room still takes it.
        assert_eq!(
            answer(&f, &reference, "step-3/next").await.text,
            "\n\na long note"
        );
    }

    /// The person's messages, from their app or the session's owner, name no `tool_result`,
    /// and nothing puts them in one.
    #[tokio::test]
    async fn a_persons_message_never_goes_into_a_tool_result() {
        let (f, reference) = running().await;
        for (sender, id, delivery) in [
            ("app", "steer", json!("steer")),
            ("app", "listed", json!(["steer"])),
            ("prefrontal-core", "queue", json!("queue")),
            ("prefrontal-core", "idle", json!(["idle_start"])),
        ] {
            let send = json!({"send_id": id, "prompt": "my words", "delivery": delivery});
            f.call(&as_module(sender), "session.send", send)
                .await
                .unwrap_or_else(|refusal| panic!("{id}: {refusal:?}"));
        }
        assert_eq!(answer(&f, &reference, CALL).await, AnswerNotes::default());
        // The mode has no string form, and words that must be kept can't ride.
        for send in [
            json!({"send_id": "string", "prompt": "my words", "delivery": "tool_result"}),
            json!({"send_id": "kept", "prompt": "my words", "delivery": ["tool_result"],
                "notice": true, "keep": true}),
        ] {
            let refused = f
                .call(&as_module("prefrontal-core"), "session.send", send)
                .await
                .unwrap_err();
            assert_eq!(
                refused.detail,
                Some(json!({"field": "delivery"})),
                "{refused:?}"
            );
        }
        assert_eq!(answer(&f, &reference, CALL).await, AnswerNotes::default());
    }

    #[test]
    fn a_result_is_due_after_a_reply_that_calls_a_plan_tool() {
        let reply = |parts: Value| {
            let body = json!({"id": "step-1", "stepDigest": "d", "kind": "model", "role": "model",
                "status": 3, "createdAt": 1, "finishedAt": 2, "parts": parts});
            let raw = serde_json::value::to_raw_value(&body).unwrap();
            super::super::tool_result::due(&super::super::read::parse_indexed(vec![(
                "step-1".into(),
                raw,
            )]))
        };
        let call = |name: &str| json!({"functionCall": {"id": "a", "name": name, "args": {}}});
        assert!(reply(json!([
            call("manage_task"),
            call("mcp_thalamus_echo")
        ])));
        assert!(!reply(json!([call("manage_task")])));
        assert!(!reply(json!([{"text": "done"}])));
    }
}
