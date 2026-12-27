//! Reader samples from the hosts' terminal media refusal tests.

use std::{fs, io, path::Path};

use serde_json::{json, Value};

use crate::runner::{export::scrub_sample, subscribe::Subscription, Binding, Runner};

const RECORD_DIR: &str = "THALAMUS_RECORD_RUN_MEDIA_LIMIT_DIR";

pub async fn check(
    runner: &Runner,
    binding: &Binding,
    subscription: &mut Subscription,
    run: &str,
    status: Value,
    scratch: &[&Path],
) {
    let request = json!({"method": "run.result", "params": {"run_id": run}}).to_string();
    let reply = Box::pin(runner.dispatch(binding, request.as_bytes()))
        .await
        .unwrap();
    let result: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(result["run_id"], run);
    assert_eq!(result["state"], "error");
    assert_eq!(result["error"], status["error"]);

    let (status, result, event) = crate::runner::causes::without_causes_for_test(async {
        let value = |method| async move {
            let request = json!({"method":method,"params":{"run_id":run}}).to_string();
            let reply = Box::pin(runner.dispatch(binding, request.as_bytes()))
                .await
                .unwrap();
            serde_json::from_str::<Value>(&reply).unwrap()
        };
        let event = runner
            .poll(subscription)
            .unwrap()
            .into_iter()
            .map(|mut frame| frame["event"].take())
            .find(|event| event["type"] == "run_finished" && event["run_id"] == run)
            .expect("the refused run sends a session event when it ends");
        (value("run.status").await, value("run.result").await, event)
    })
    .await;
    assert_eq!(event["reason"], "error");

    let host = binding.harness();
    let number = match host {
        "opencode2" => 1,
        "pi" => 2,
        "claude-code" => 3,
        _ => panic!("no sample run id for {host}"),
    };
    let stable_run = format!("run_{number:032x}");
    let manifest = Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ));
    let repo = fs::canonicalize(manifest.join("../..")).unwrap();
    let fixtures = manifest.join("test-vectors/run-media-limit-v2");
    let recording = std::env::var_os(RECORD_DIR).map(|dir| repo.join(dir));
    if let Some(dir) = &recording {
        fs::create_dir_all(dir).unwrap();
    }
    for (kind, mut body) in [
        ("run-status", status),
        ("run-result", result),
        ("run-finished", event),
    ] {
        if body["run_id"] == run {
            body["run_id"] = json!(stable_run);
        }
        let bytes = (serde_json::to_string_pretty(&body).unwrap() + "\n").into_bytes();
        let actual = String::from_utf8(scrub_sample(bytes, &repo, scratch)).unwrap();
        let name = format!("{host}-{kind}.json");
        // Read first so recording to the fixture directory still compares with
        // the previous bytes, not the file just written by this test.
        let expected = fs::read_to_string(fixtures.join(&name));
        if let Some(dir) = &recording {
            fs::write(dir.join(&name), &actual).unwrap();
        }
        match expected {
            Ok(expected) => assert_eq!(actual, expected, "reader sample {name} differs"),
            Err(error) if recording.is_some() && error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => panic!("could not read reader sample {name}: {error}"),
        }
    }
}
