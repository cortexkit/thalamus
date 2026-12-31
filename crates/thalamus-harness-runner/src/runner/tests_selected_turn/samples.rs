//! What an app sends and reads when a message that no model took goes again on the model that the
//! person chose. Compared with the published set, or written into the folder that
//! `THALAMUS_SELECTED_TURN_SAMPLES` names.
use super::*;
use std::collections::BTreeMap;

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../thalamus-harness-module/test-vectors/thalamus-selected-turn-v1"
);

#[derive(Default)]
struct Recorder {
    samples: BTreeMap<String, String>,
    runs: Vec<String>,
}

fn is_run_id(text: &str) -> bool {
    let digits = text.strip_prefix("run_");
    digits.is_some_and(|id| id.len() == 24 && id.bytes().all(|digit| digit.is_ascii_hexdigit()))
}

impl Recorder {
    /// Run ids are random: name them in the order in which they are first seen.
    fn name_runs(&mut self, value: &mut Value) {
        match value {
            Value::String(text) if is_run_id(text) => {
                let at = self.runs.iter().position(|run| run == text);
                let at = at.unwrap_or_else(|| {
                    self.runs.push(text.clone());
                    self.runs.len() - 1
                });
                *text = format!("run_{:024}", at + 1);
            }
            Value::Array(items) => items.iter_mut().for_each(|item| self.name_runs(item)),
            Value::Object(members) => members.values_mut().for_each(|item| self.name_runs(item)),
            _ => {}
        }
    }

    async fn call(&mut self, f: &Fixture, name: &str, method: &str, params: Value) -> Value {
        let mut sample = json!({"request": {"method": method, "params": params}});
        match f.call(&owner(), method, params).await {
            Ok(reply) => sample["reply"] = reply,
            Err(refusal) => sample["error"] = json!(refusal),
        }
        self.name_runs(&mut sample);
        let text = serde_json::to_string_pretty(&sample).unwrap() + "\n";
        assert!(self.samples.insert(format!("{name}.json"), text).is_none());
        sample
    }

    /// How the chat and the message `send_id` stand now.
    async fn look(&mut self, f: &Fixture, name: &str, send_id: &str) {
        let sent = json!({"send_id": send_id});
        self.call(
            f,
            &format!("{name}.send-status"),
            "session.send_status",
            sent,
        )
        .await;
        self.call(f, &format!("{name}.head"), "session.head", json!({}))
            .await;
        let page = json!({"limit": 20, "form": "display"});
        self.call(f, &format!("{name}.history"), "session.history", page)
            .await;
    }
}

#[tokio::test]
async fn the_published_samples_are_what_a_retry_on_another_model_looks_like() {
    let mut record = Recorder::default();
    let f = fixture();
    f.runner.set_selected_turn(true);
    record
        .call(&f, "01-describe", "role.describe", json!({}))
        .await;
    predecessor(&f).await;
    record.look(&f, "02-held", "old").await;

    // Another turn runs, so the message waits for its own.
    busy(&f).await;
    let request = retry("next", "old", "chosen");
    let taken = record
        .call(&f, "03-retry", "session.send", request.clone())
        .await;
    let again = record
        .call(
            &f,
            "04-retry-from-another-device",
            "session.send",
            request.clone(),
        )
        .await;
    assert_eq!(taken["reply"], again["reply"]);
    let promote = json!({"send_id": "next", "request_id": "promote"});
    record
        .call(&f, "05-send-now", "session.promote", promote)
        .await;
    record.look(&f, "06-waiting", "next").await;
    f.host.answer(&f.host.only(), "finished");
    f.observe(&reference()).await;
    record.look(&f, "07-running", "next").await;
    f.host.answer(&f.host.only(), "Here is the answer.");
    f.observe(&reference()).await;
    record.look(&f, "08-answered", "next").await;
    record
        .call(
            &f,
            "09-retry-after-the-answer",
            "session.send",
            request.clone(),
        )
        .await;

    // What is refused stores nothing.
    let mut other_words = request.clone();
    other_words["prompt"] = json!("Other words");
    let mut no_model = retry("third", "old", "chosen");
    no_model.as_object_mut().unwrap().remove("model");
    for (name, request) in [
        ("other-content", other_words),
        ("not-the-chosen-model", retry("third", "old", "another")),
        ("unknown-message", retry("third", "gone", "chosen")),
        ("message-that-arrived", retry("third", "busy", "chosen")),
        ("no-model", no_model),
    ] {
        let refused = record
            .call(&f, &format!("10-refused-{name}"), "session.send", request)
            .await;
        assert!(refused["error"].is_object(), "{name}: {refused}");
    }

    // The person chooses yet another model while the message waits.
    let f = fixture();
    f.runner.set_selected_turn(true);
    predecessor(&f).await;
    busy(&f).await;
    let request = retry("next", "old", "chosen");
    f.call(&owner(), "session.send", request).await.unwrap();
    select(&f, "more-recent", 3).await;
    f.host.answer(&f.host.only(), "finished");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    record.look(&f, "11-choice-changed", "next").await;

    // Later versions declare more. What the published one lists must stay in it.
    let name = "01-describe.json";
    if std::env::var_os("THALAMUS_SELECTED_TURN_SAMPLES").is_none() {
        let published = std::fs::read_to_string(format!("{VECTORS}/{name}")).unwrap();
        let listed = |sample: &str| -> Vec<Value> {
            let sample: Value = serde_json::from_str(sample).unwrap();
            sample["reply"]["capabilities"].as_array().unwrap().clone()
        };
        let now = listed(&record.samples[name]);
        let missing: Vec<_> = listed(&published)
            .into_iter()
            .filter(|capability| !now.contains(capability))
            .collect();
        assert!(missing.is_empty(), "{missing:?}");
        record.samples.insert(name.into(), published);
    }
    super::super::check_samples(VECTORS, "THALAMUS_SELECTED_TURN_SAMPLES", record.samples);
}
