//! Messages to a chat on a model that no turn can run on: its provider has no sign-in left, or
//! the model is gone.
use super::host::ModelUnavailable::{self, NotSignedIn, Unknown};
use super::*;
use cortexkit_role_llm_runner::send::REASON_START_REFUSED;
use std::sync::atomic::Ordering::SeqCst;

const PROVIDER: &str = "anthropic";
const MODEL: &str = "claude-opus-5";

type Rig = stand_in::Fixture;

/// Say why no turn can run on `model` of `provider` now, or that one can again.
fn set(rig: &Rig, provider: &str, model: &str, why: Option<ModelUnavailable>) {
    let mut models = rig.host.unavailable_models.lock().unwrap();
    let model = (provider.to_owned(), model.to_owned());
    match why {
        Some(why) => models.insert(model, why),
        None => models.remove(&model),
    };
}

fn reference() -> String {
    stand_in::owner().session_ref().unwrap()
}

async fn ask(rig: &Rig, method: &str, params: Value) -> Result<Value, Refusal> {
    rig.call(&stand_in::owner(), method, params).await
}

async fn say(rig: &Rig, params: Value) -> Result<Value, Refusal> {
    ask(rig, "session.send", params).await
}

/// A message that names no model.
fn plain(id: &str) -> Value {
    json!({"prompt": id, "send_id": id})
}

fn on(id: &str, provider: &str, model: &str) -> Value {
    json!({"prompt": id, "send_id": id, "model": {"provider": provider, "model": model}})
}

/// A chat with one answered message.
async fn answered() -> Rig {
    let rig = stand_in::fixture();
    running(&rig).await;
    finish(&rig).await;
    rig
}

/// Start the chat's first turn. Answers its run.
async fn running(rig: &Rig) -> Value {
    let first = say(rig, tests::send("first", "first")).await.unwrap();
    rig.handover_finished(&reference()).await;
    rig.observe(&reference()).await;
    first
}

async fn finish(rig: &Rig) {
    rig.host.answer(&rig.host.only(), "done");
    for _ in 0..3 {
        rig.observe(&reference()).await;
    }
}

/// How many messages of the chat are stored, accepted ones and those in its history.
fn stored(rig: &Rig) -> (usize, usize) {
    let sends = rig
        .runner
        .store
        .read(&reference(), |tx| tx.sends::<SendRecord>());
    let history = rig.runner.stored_mids(&reference()).unwrap();
    (sends.unwrap().len(), history.len())
}

fn refusal(why: ModelUnavailable, provider: &str, model: &str) -> Refusal {
    use super::causes::{RunnerCause, Thing};
    let provider_thing = Thing::new(provider).ok();
    let cause = match &why {
        NotSignedIn => RunnerCause::NoSignIn {
            provider: provider_thing.unwrap(),
        },
        ModelUnavailable::SignInEnded { .. } => RunnerCause::SignInEnded {
            provider: provider_thing,
        },
        Unknown => RunnerCause::ModelMissing {
            provider: provider_thing,
            model: Thing::new(model).unwrap(),
        },
    };
    let (code, words) = match why {
        NotSignedIn | ModelUnavailable::SignInEnded { .. } => (
            "provider_not_signed_in",
            format!("There is no active key or sign-in for {provider}. Add one, or choose another model."),
        ),
        Unknown => (
            "model_unknown",
            format!("The model {model} from {provider} isn't available here. Choose another model."),
        ),
    };
    let detail = json!({"provider": provider, "model": model});
    Refusal::new(code, &words, Some(detail))
        .with_cause(cause, Some(cortexkit_causes::Started::NO.into()))
}

fn plan_refusal() -> (&'static str, Option<Value>) {
    let detail = json!({"field": "plan.model", "reason": "unsupported_model"});
    ("invalid_params", Some(detail))
}

fn code_and_detail(refusal: &Refusal) -> (&str, Option<Value>) {
    (&refusal.code, refusal.detail.clone())
}

#[tokio::test]
async fn a_message_stays_with_its_sender_until_a_turn_can_run_on_its_model() {
    let second = [plain("second"), on("second", PROVIDER, MODEL)];
    for (why, second) in [NotSignedIn, Unknown]
        .into_iter()
        .flat_map(|why| second.clone().map(move |second| (why.clone(), second)))
    {
        let rig = answered().await;
        let before = stored(&rig);
        set(&rig, PROVIDER, MODEL, Some(why.clone()));
        let refused = say(&rig, second.clone()).await.unwrap_err();
        assert_eq!(refused, refusal(why, PROVIDER, MODEL), "{second}");
        assert_eq!(stored(&rig), before);

        // An answer that got lost is asked for again, and is still the first message's.
        let again = say(&rig, tests::send("first", "first")).await.unwrap();
        assert!(again["run_id"].is_string(), "{again}");

        // Another model isn't judged by this one.
        let other = say(&rig, on("other", "openai", "gpt-example")).await;
        assert!(other.unwrap()["run_id"].is_string());
        rig.handover_finished(&reference()).await;
        rig.observe(&reference()).await;
        finish(&rig).await;

        // The same message goes out once a turn can run: nothing of the refusal was kept.
        set(&rig, PROVIDER, MODEL, None);
        assert!(say(&rig, second).await.unwrap()["run_id"].is_string());
        rig.handover_finished(&reference()).await;
        assert_eq!(stored(&rig).0, before.0 + 2);
    }
}

#[tokio::test]
async fn a_chats_first_message_is_judged_by_the_model_it_names() {
    for why in [NotSignedIn, Unknown] {
        let rig = stand_in::fixture();
        set(&rig, PROVIDER, MODEL, Some(why.clone()));
        let refused = say(&rig, tests::send("first", "first")).await.unwrap_err();
        assert_eq!(refused, refusal(why, PROVIDER, MODEL));
        assert!(rig.runner.session(&reference()).unwrap().is_none());
        assert!(rig.host.launches.lock().unwrap().is_empty());
        set(&rig, PROVIDER, MODEL, None);
        running(&rig).await;
    }
}

/// The turn runs on a model of its own, so what the person adds to it still goes out. A message
/// that waits for the next turn, ends this one or may find no place in it doesn't.
#[tokio::test]
async fn only_a_message_that_joins_the_running_turn_passes_without_the_model() {
    let rig = stand_in::fixture();
    let first = running(&rig).await;
    set(&rig, PROVIDER, MODEL, Some(NotSignedIn));
    let before = stored(&rig);
    let may_ride = json!(["tool_result", "idle_start"]);
    for delivery in [json!("queue"), json!("interrupt"), may_ride] {
        let mut later = plain("later");
        later["delivery"] = delivery.clone();
        let refused = say(&rig, later).await.unwrap_err();
        assert_eq!(refused.code, "provider_not_signed_in", "{delivery}");
    }
    assert_eq!(stored(&rig), before);
    assert!(rig
        .host
        .session(|session| session.busy && session.interrupts == 0));
    let mut joins = plain("second");
    joins["delivery"] = json!("steer");
    assert_eq!(say(&rig, joins).await.unwrap()["run_id"], first["run_id"]);
}

/// Queue `second` on the chat's model and `third` on another one behind a running turn.
async fn two_waiting(rig: &Rig) {
    running(rig).await;
    for mut waits in [plain("second"), on("third", "openai", "gpt-example")] {
        waits["delivery"] = json!("queue");
        say(rig, waits).await.unwrap();
    }
}

/// The run that the message `id` started, and how the message reads.
fn run_of(rig: &Rig, id: &str) -> (Option<RunRecord>, SendRecord) {
    let sends = rig
        .runner
        .store
        .read(&reference(), |tx| tx.sends::<SendRecord>())
        .unwrap();
    let send = sends
        .into_iter()
        .find(|send| send.send_id.contains(id))
        .unwrap();
    let run = rig
        .runner
        .store
        .read(&reference(), |tx| tx.run::<RunRecord>(&send.run_id));
    (run.unwrap(), send)
}

fn in_program(rig: &Rig, words: &str) -> bool {
    rig.host.session(|session| {
        session
            .rows
            .iter()
            .any(|row| row.to_string().contains(words))
    })
}

#[tokio::test]
async fn a_waiting_message_ends_undelivered_with_the_cause_and_the_next_one_goes_on() {
    for (why, asks) in [(NotSignedIn, false), (Unknown, false), (NotSignedIn, true)] {
        let rig = stand_in::fixture();
        two_waiting(&rig).await;
        rig.host.asks_for_unavailable.store(asks, SeqCst);
        set(&rig, PROVIDER, MODEL, Some(why.clone()));
        finish(&rig).await;

        let (run, send) = run_of(&rig, "second");
        let run = run.unwrap();
        assert_eq!(run.state, "error");
        let expected = json!(refusal(why, PROVIDER, MODEL));
        assert_eq!(
            run.error,
            Some(json!({"class": "permanent", "message": expected["message"],
                "provider_code": expected["code"], "provider": PROVIDER, "detail": expected["detail"]}))
        );
        assert_eq!(send.delivered.unwrap().r#as, "not_sent");
        let told = ask(&rig, "session.send_status", json!({"send_id": "second"})).await;
        let told = told.unwrap();
        assert_eq!(told["state"], "not_delivered", "{told}");
        assert_eq!(told["reason"], REASON_START_REFUSED);
        assert_eq!(told["run_id"], json!(run.run_id));
        assert!(!in_program(&rig, "second"));

        let (run, _) = run_of(&rig, "third");
        assert_ne!(run.unwrap().state, "error");
        assert!(in_program(&rig, "third"));
    }
}

#[tokio::test]
async fn a_plan_that_is_admitted_is_judged_first_and_keeps_its_own_refusal() {
    let mut plan = tests::worker_plan();
    plan["model"] = json!({"provider": "openai", "model": "gone"});
    for why in [NotSignedIn, Unknown] {
        // The plan of a first message that names a model of its own, which is gone, too.
        let rig = stand_in::fixture();
        set(&rig, "openai", "gone", Some(why.clone()));
        set(&rig, PROVIDER, MODEL, Some(why.clone()));
        let mut first = tests::send("first", "first");
        first["plan"] = plan.clone();
        let refused = say(&rig, first.clone()).await.unwrap_err();
        assert_eq!(code_and_detail(&refused), plan_refusal());
        first["plan"]["model"] = json!({"provider": "openai", "model": "gpt-example"});
        let refused = say(&rig, first).await.unwrap_err();
        assert_eq!(refused, refusal(why, PROVIDER, MODEL));

        // A head's start.
        let start = json!({"send_id": "start", "plan": plan,
            "model": {"provider": "openai", "model": "gone"}});
        let refused = ask(&rig, "harness.host_start", start).await.unwrap_err();
        assert_eq!(code_and_detail(&refused), plan_refusal());
        assert!(rig.runner.session(&reference()).unwrap().is_none());

        // A plan change of a chat that runs on another model.
        set(&rig, PROVIDER, MODEL, None);
        let mut first = tests::send("first", "first");
        first["plan"] = tests::worker_plan();
        say(&rig, first).await.unwrap();
        rig.handover_finished(&reference()).await;
        let change = json!({"plan": plan, "policy": "immediately", "generation": 1});
        let refused = ask(&rig, "session.refresh", change).await.unwrap_err();
        assert_eq!(code_and_detail(&refused), plan_refusal());
    }
}

/// A program that isn't running can't say which models it has. A missing sign-in is named all
/// the same, because asking again wouldn't help. A model that the published list lacks stays
/// open: the chat's own program may know it, so the chat's start asks it. That a message comes
/// back later wouldn't help, because no program runs until the chat starts.
#[tokio::test]
async fn a_missing_sign_in_is_named_while_the_program_cannot_be_asked() {
    let ended = ModelUnavailable::SignInEnded { on: None };
    for (why, named) in [
        (None, false),
        (Some(Unknown), false),
        (Some(NotSignedIn), true),
        (Some(ended), true),
    ] {
        let rig = stand_in::fixture();
        rig.host.cold_models.store(true, SeqCst);
        set(&rig, "openai", "gone", why);
        let mut first = plain("first");
        first["plan"] = tests::worker_plan();
        first["plan"]["model"] = json!({"provider": "openai", "model": "gone"});
        if named {
            let refused = say(&rig, first).await.unwrap_err();
            assert_eq!(code_and_detail(&refused), plan_refusal());
            assert!(rig.runner.session(&reference()).unwrap().is_none());
            continue;
        }
        // Only the ordinary speed needs nothing from the program's own list.
        let mut fast = first.clone();
        fast["plan"]["model"]["service_tier"] = json!("fast");
        let refused = say(&rig, fast).await.unwrap_err();
        assert_eq!(refused.code, errors::TRANSIENT, "{refused:?}");
        assert!(rig.host.launches.lock().unwrap().is_empty());

        let refusal = json!({"ok": false, "error": "unsupported_model"});
        *rig.host.refuse.lock().unwrap() = Some(refusal);
        let refused = say(&rig, first.clone()).await.unwrap_err();
        assert_eq!(code_and_detail(&refused), plan_refusal());
        assert!(rig.runner.session(&reference()).unwrap().is_none());
        assert!(say(&rig, first).await.unwrap()["run_id"].is_string());
    }
}

/// A chat whose program has stopped takes a message and a choice on a model that only that
/// program may know.
#[tokio::test]
async fn a_stopped_chat_takes_a_model_that_only_its_own_program_may_know() {
    let rig = answered().await;
    rig.host.cold_models.store(true, SeqCst);
    let reference = reference();
    rig.clock.fetch_add(10 * 60_000, SeqCst);
    let mut guard = Some(rig.runner.lock(&reference).await);
    rig.runner
        .park_if_idle(&reference, &mut guard)
        .await
        .unwrap();
    drop(guard);
    assert!(rig.runner.session(&reference).unwrap().unwrap().parked);
    let plan = |model: &str| {
        let mut plan = tests::worker_plan();
        plan["model"] = json!({"provider": "openai", "model": model});
        plan
    };
    let change = json!({"plan": plan("chosen"), "policy": "immediately", "generation": 1});
    ask(&rig, "session.refresh", change).await.unwrap();
    let later = say(&rig, on("later", "openai", "own")).await.unwrap();
    assert!(later["run_id"].is_string(), "{later}");
}

/// The host has no such provider or model, by its own list or at the launch.
#[tokio::test]
async fn a_model_the_host_does_not_have_is_unknown_when_the_message_named_it() {
    let named = || on("later", "elsewhere", "gone");
    let expected = refusal(Unknown, "elsewhere", "gone");
    let started = answered().await;
    for rig in [&stand_in::fixture(), &started] {
        let unserved = &rig.host.unserved_providers;
        unserved.lock().unwrap().insert("elsewhere".into());
        assert_eq!(say(rig, named()).await.unwrap_err(), expected);
    }

    let rig = stand_in::fixture();
    let refuse = || {
        *rig.host.refuse.lock().unwrap() = Some(json!({"ok": false, "error": "unsupported_model"}))
    };
    refuse();
    assert_eq!(say(&rig, named()).await.unwrap_err(), expected);
    refuse();
    let mut planned = plain("later");
    planned["plan"] = tests::worker_plan();
    planned["plan"]["model"] = json!({"provider": "elsewhere", "model": "gone"});
    let refused = say(&rig, planned).await.unwrap_err();
    assert_eq!(code_and_detail(&refused), plan_refusal());
}

/// The person picked another model in the program itself, which the runner learns only as it
/// takes the next message in.
#[tokio::test]
async fn the_model_picked_in_the_program_is_the_one_that_is_judged() {
    let rig = answered().await;
    *rig.host.reported_model.lock().unwrap() = Some(thalamus_harness::ledger::RunModel {
        provider: "openai".into(),
        model: "picked".into(),
        variant: None,
    });
    set(&rig, PROVIDER, MODEL, Some(NotSignedIn));
    set(&rig, "openai", "picked", Some(NotSignedIn));
    let refused = say(&rig, plain("second")).await.unwrap_err();
    assert_eq!(refused, refusal(NotSignedIn, "openai", "picked"));
    set(&rig, "openai", "picked", None);
    assert!(say(&rig, plain("second")).await.unwrap()["run_id"].is_string());
}

#[tokio::test]
async fn a_model_is_unknown_only_when_a_list_that_has_its_provider_lacks_it() {
    use super::serves::{all_models, explicit_models};
    let harness = host::OPENCODE2;
    let some = |provider: &str, models: &[&str]| {
        let models = models.iter().map(|model| (*model).to_owned()).collect();
        explicit_models(provider.into(), models)
    };
    let all = all_models(PROVIDER);
    let excepting = all.clone().with_except(vec![MODEL.into()]);
    let rig = answered().await;
    for (list, unknown) in [
        (None, false),
        (Some(vec![]), false),
        (Some(vec![some("openai", &["other"])]), false),
        (Some(vec![some(PROVIDER, &["other", MODEL])]), false),
        (Some(vec![all]), false),
        (Some(vec![some(PROVIDER, &["other"])]), true),
        (Some(vec![excepting]), true),
    ] {
        rig.runner.serves.replace(harness, list.clone());
        let lacks = rig.runner.serves.lacks(harness, PROVIDER, MODEL);
        assert_eq!(lacks, unknown, "{list:?}");
    }
    let refused = say(&rig, plain("second")).await.unwrap_err();
    assert_eq!(refused, refusal(Unknown, PROVIDER, MODEL));

    // The list has the fleet's names; a program can have its own.
    let list = vec![some("google", &["gemini-example"])];
    rig.runner.serves.replace(harness, Some(list));
    let lacks = |model| rig.runner.serves.lacks(harness, "google-platform", model);
    assert!(!lacks("gemini-example") && lacks("gemini-gone"));
}

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../thalamus-harness-module/test-vectors/thalamus-model-unavailable-v1.1"
);

/// The bodies that readers of the two codes see, compared with the published set, or written
/// into the folder that `THALAMUS_MODEL_UNAVAILABLE_SAMPLES` names.
#[tokio::test]
async fn the_published_samples_are_what_the_runner_answers() {
    crate::runner::causes::without_causes_for_test(record_model_unavailability()).await;
}

async fn record_model_unavailability() {
    const AT: (&str, &str) = ("example-provider", "big-model");
    let mut samples = BTreeMap::new();
    let mut add = |name: &str, body: Value| {
        let text = serde_json::to_string_pretty(&body).unwrap() + "\n";
        samples.insert(format!("{name}.json"), text);
    };
    for (why, name) in [
        (NotSignedIn, "provider-not-signed-in"),
        (Unknown, "model-unknown"),
    ] {
        let rig = stand_in::fixture();
        set(&rig, AT.0, AT.1, Some(why.clone()));
        let refused = say(&rig, on("first", AT.0, AT.1)).await.unwrap_err();
        add(&format!("send-{name}"), json!(refused));

        running(&rig).await;
        set(&rig, AT.0, AT.1, None);
        let mut waits = on("second", AT.0, AT.1);
        waits["delivery"] = json!("queue");
        say(&rig, waits).await.unwrap();
        set(&rig, AT.0, AT.1, Some(why));
        finish(&rig).await;
        let (run, _) = run_of(&rig, "second");
        let status = ask(&rig, "run.status", json!({"run_id": run.unwrap().run_id}));
        let status = status.await.unwrap();
        assert_eq!(status["error"]["provider_code"], refused.code.as_str());
        let _: cortexkit_role_llm_runner::run::RunStatus =
            serde_json::from_value(status.clone()).unwrap();
        add(&format!("run-status-{name}"), status);
        let sent = ask(&rig, "session.send_status", json!({"send_id": "second"}));
        let sent = sent.await.unwrap();
        assert_eq!(sent["reason"], REASON_START_REFUSED, "{sent}");
        add(&format!("send-status-{name}"), sent);
    }
    let rig = stand_in::fixture();
    set(&rig, AT.0, AT.1, Some(NotSignedIn));
    let mut planned = plain("first");
    planned["plan"] = tests::worker_plan();
    planned["plan"]["model"] = json!({"provider": AT.0, "model": AT.1});
    let refused = say(&rig, planned).await.unwrap_err();
    add("plan-unsupported-model", json!(refused));

    tests::check_samples(VECTORS, "THALAMUS_MODEL_UNAVAILABLE_SAMPLES", samples);
}
