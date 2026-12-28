//! Per-op tests of the `llm-runner/v1` surface, and the bindings and plans the runner's
//! other test files share. Tests that run sessions drive them on the OpenCode 2 stand-in
//! host in `stand_in`, or on a host the test builds for what it checks.
use crate as hm;
#[cfg(test)]
#[path = "tests_admission.rs"]
mod admission;
#[cfg(test)]
#[path = "tests_antigravity_readers.rs"]
mod antigravity_readers;
#[cfg(test)]
#[path = "tests_compaction.rs"]
mod compaction_notices;
#[cfg(test)]
#[path = "tests_036.rs"]
mod contract_036;
#[cfg(test)]
#[path = "tests_dispatched_reads.rs"]
mod dispatched_reads;
#[cfg(test)]
#[path = "tests_event_log.rs"]
mod event_log;
#[path = "../../../thalamus-harness-module/tests/support/runner_fakes.rs"]
pub mod fakes;
#[cfg(test)]
#[path = "tests_host_start.rs"]
mod host_start_tests;
#[cfg(test)]
#[path = "tests_no_surface.rs"]
mod no_surface;
#[cfg(test)]
#[path = "tests_page_cost.rs"]
mod page_cost;
#[cfg(test)]
#[path = "tests_pending_endings.rs"]
mod pending_endings;
#[cfg(test)]
#[path = "fixtures/pi/contract_tests.rs"]
mod pi_fixtures;
#[cfg(test)]
#[path = "tests_plan_notes.rs"]
mod plan_notes_tests;
#[cfg(test)]
#[path = "tests_prefrontal_aliases.rs"]
mod prefrontal_aliases;
#[cfg(test)]
#[path = "tests_projections.rs"]
mod projections;
#[cfg(test)]
#[path = "tests_read_wake.rs"]
mod read_wake;
#[cfg(test)]
#[path = "tests_repeated_sends.rs"]
mod repeated_sends;
#[cfg(test)]
#[path = "tests_run_reads.rs"]
mod run_reads;

#[cfg(test)]
#[path = "tests_plan_wait.rs"]
mod plan_wait;
#[path = "tests_retract.rs"]
mod retract_tests;
#[cfg(test)]
#[path = "tests_rollback_floor.rs"]
mod rollback_floor;
#[cfg(test)]
#[path = "tests_selected_turn.rs"]
mod selected_turn;
#[cfg(test)]
#[path = "tests_send_answers_early.rs"]
mod send_answers_early;
#[cfg(test)]
#[path = "tests_send_host_reads.rs"]
mod send_host_reads;
#[path = "tests_send_model_required.rs"]
mod send_model_required;
#[cfg(test)]
#[path = "tests_send_not_delivered_vectors.rs"]
mod send_not_delivered_vectors;
#[cfg(test)]
#[path = "tests_send_pre_user.rs"]
mod send_pre_user;
#[cfg(test)]
#[path = "tests_send_unknown_vectors.rs"]
mod send_unknown_vectors;
#[cfg(test)]
#[path = "tests_session_change.rs"]
mod session_change;
#[cfg(test)]
#[path = "tests_session_class.rs"]
mod session_class_tests;
#[cfg(test)]
#[path = "tests_signed_floor.rs"]
mod signed_floor_runner;
#[cfg(test)]
#[path = "tests_statement_seq.rs"]
mod statement_seq_runner;
#[cfg(test)]
#[path = "tests_subscribe.rs"]
mod subscribe;
#[cfg(test)]
#[path = "tests_turn_receipt.rs"]
mod turn_receipt;
#[cfg(test)]
#[path = "tests_undo.rs"]
mod undo;
#[cfg(test)]
#[path = "tests_user_commands.rs"]
mod user_commands;
#[cfg(test)]
#[path = "tests_window_events.rs"]
mod window_events;
use super::*;

pub use super::stand_in::{fixture, owner, Fixture};

pub fn send(prompt: &str, send_id: &str) -> Value {
    json!({"prompt": prompt, "send_id": send_id, "model": {"provider": "anthropic", "model": "claude-opus-5"}})
}

/// Write a reader sample only when the recording job names its output directory. Ordinary
/// test runs have no filesystem side effects outside their own fixtures.
pub fn record_host_parity_sample(name: &str, body: &Value) {
    let Some(directory) = std::env::var_os("THALAMUS_HOST_PARITY_WAVE1_SAMPLES") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    std::fs::create_dir_all(&directory).unwrap();
    let mut encoded = serde_json::to_vec_pretty(body).unwrap();
    encoded.push(b'\n');
    std::fs::write(directory.join(name), encoded).unwrap();
}

/// `text` with the same word for every chat's incarnation, which is random.
fn without_incarnations(text: &str) -> String {
    let mut parts = text.split("inc_");
    let mut said = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let random = part.len() >= 32 && part.bytes().take(32).all(|b| b.is_ascii_hexdigit());
        said += "inc_";
        said += if random { &part[32..] } else { part };
    }
    said
}

/// Compare `samples` with the published set in the folder `published`, its README and its sums
/// included, or write them into the folder that the environment variable `record` names.
pub fn check_samples(published: &str, record: &str, mut samples: BTreeMap<String, String>) {
    use sha2::{Digest, Sha256};
    use std::path::Path;

    for (name, text) in &samples {
        assert!(private(text).is_none(), "personal data in {name}");
    }
    if let Some(folder) = std::env::var_os(record) {
        let folder = Path::new(&folder);
        std::fs::create_dir_all(folder).unwrap();
        for (name, text) in samples {
            std::fs::write(folder.join(name), text).unwrap();
        }
        return;
    }
    let read = |name: &str| std::fs::read_to_string(Path::new(published).join(name)).unwrap();
    samples.insert("README.md".into(), read("README.md"));
    let mut sums = String::new();
    for (name, text) in &samples {
        let kept = read(name);
        assert_eq!(
            without_incarnations(&kept),
            without_incarnations(text),
            "{name}: publish a new version of the set"
        );
        sums += &format!("{:x}  {name}\n", Sha256::digest(kept));
    }
    assert_eq!(read("SHA256SUMS"), sums);
}

pub fn record_runner_entry_sample(name: &str, body: &Value) {
    let Some(directory) = std::env::var_os("THALAMUS_RUNNER_ENTRY_SAMPLES") else {
        return;
    };
    let text = serde_json::to_string_pretty(body).unwrap() + "\n";
    assert!(private(&text).is_none(), "personal data in {name}");
    let directory = std::path::PathBuf::from(directory);
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join(name), text).unwrap();
}

#[test]
fn describe_declares_exactly_the_served_groups_and_the_delete_extension() {
    let value = describe();
    let decoded: cortexkit_role_llm_runner::describe::RoleDescribe =
        serde_json::from_value(value.clone()).unwrap();
    cortexkit_role_llm_runner::describe::check_describe(&value)
        .expect("describe fails the consumer check");
    let expected: Vec<_> = GROUPS
        .iter()
        .copied()
        .chain([
            groups::SERVES,
            cortexkit_role_agent_data::PROVIDES,
            groups::HARNESS_MOVE,
            groups::ORDERED_HOOK_PHASES,
            groups::CAUSES,
        ])
        .collect();
    assert_eq!(decoded.capabilities, expected);
    assert_eq!(
        decoded.delivery_order_modes,
        Some(vec![
            "tool_result".into(),
            "steer".into(),
            "idle_start".into()
        ])
    );
    // llm-runner 0.8 removed the `tags` group, and this build calls no compaction
    // provider, so it declares neither (a plan naming one is refused at admission).
    assert!(!decoded.declares("compaction") && !decoded.declares("tags"));
    assert!(!decoded.declares("structured_output"));
    assert!(decoded.declares("session_change"));
    assert!(decoded.declares("call_identity"));
    // Step hints are published only for the harnesses whose own describe declares them
    // (OpenCode 2 and Pi, `step_events::publishes`); this fallback list serves no host
    // that publishes them, so it declares neither the group nor its policy.
    assert!(!decoded.declares("step_events"));
    assert_eq!(decoded.step_events, None);
    for absent in ["input_token_cap", "model_view", "dispatch_attribution"] {
        assert!(!decoded.declares(absent), "{absent} declared");
    }

    assert_eq!(
        decoded.session_capabilities_from.as_deref(),
        Some("admission")
    );
    assert_eq!(decoded.steer_receipt(), "confirm");
    assert_eq!(value["extensions"], json!(["harness.host_start"]));
    assert_eq!(
        value["step_hooks"],
        json!(["pre_user", "pre_tool", "post_tool"])
    );
    // Every op listed is one this module answers, and every op a declared group needs
    // is listed.
    for (group, ops) in cortexkit_role_llm_runner::capabilities::GROUPS {
        // A runner that lists only same-runner `within` moves serves none of the package
        // ops (llm-runner §9.29.1).
        let package_ops = *group != groups::HARNESS_MOVE
            || decoded
                .harness_move
                .as_ref()
                .is_some_and(cortexkit_role_llm_runner::harness_move::HarnessMove::requires_ops);
        if decoded.declares(group) && package_ops {
            for op in *ops {
                assert!(OPS.contains(op), "{group} needs {op}");
            }
        }
    }
}

#[path = "tests_output_refs.rs"]
pub mod output_references;

pub fn worker_plan() -> Value {
    let text = std::fs::read_to_string(concat!(
        concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
        "/tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    serde_json::from_str(&text).unwrap()
}

pub(super) fn program_plan(direct: bool, codemode: bool) -> Value {
    let mut plan = worker_plan();
    plan["tool_items"][0]["params"]["tools"] = json!(["bash", "edit", "read", "codemode"]);
    let mut names = vec!["edit", "read"];
    if direct {
        names.insert(0, "bash");
    }
    if codemode {
        names.push("codemode");
    }
    plan["tool_items"][0]["params"]["direct"] = json!(names);
    let tools = plan["composition"]["providers"][0]["tools"]
        .as_array_mut()
        .unwrap();
    tools.retain(|tool| names.contains(&tool["name"].as_str().unwrap()));
    if codemode {
        tools.insert(
            usize::from(direct),
            json!({"name": "codemode", "capabilities": []}),
        );
    }
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// Wait up to `seconds` for `run_id` to reach a terminal state, reading it the way a
/// consumer does.
pub async fn settle(runner: &Runner, binding: &Binding, run_id: &Value, seconds: u64) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(seconds);
    loop {
        let body = json!({"method": "run.status", "params": {"run_id": run_id}}).to_string();
        let status: Value =
            serde_json::from_str(&runner.dispatch(binding, body.as_bytes()).await.unwrap())
                .unwrap();
        if !matches!(status["state"].as_str(), Some("active" | "paused")) {
            return status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run {run_id} did not end: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// A completed run never names its prompt as the answer. If the host ended the turn
/// without storing the last step's reply, the run-sealing write records an empty assistant
/// entry and both result and read name that entry.
#[tokio::test]
async fn a_completed_run_without_a_host_reply_records_an_empty_final_assistant() {
    let f = fixture();
    let binding = owner();
    let sent = f
        .call(&binding, "session.send", send("hello", "final-without-row"))
        .await
        .unwrap();
    let reference = binding.session_ref().unwrap();
    let run_id = sent["run_id"].as_str().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.stop_turn(&f.host.only());
    f.observe(&reference).await;
    f.runner
        .store
        .write(&reference, |tx| {
            let mut run: RunRecord = tx.run_state(run_id)?.unwrap();
            assert_eq!(run.state, "active");
            run.state = "completed".into();
            run.ended_at = Some(2_000);
            tx.put_run_state(run_id, &run)
        })
        .unwrap();

    let result = f
        .call(&binding, "run.result", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed");
    assert_eq!(result["final_message"]["text"], "");
    assert_eq!(result["usage"]["steps"], 0);
    assert_eq!(result["usage"]["unreported_steps"], 0);
    let head = f.call(&binding, "session.head", json!({})).await.unwrap();
    assert!(head["usage"].is_null(), "{head}");
    record_host_parity_sample("opencode2-run-result-empty.json", &result);
    let read = f
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":1,"limit":10}),
        )
        .await
        .unwrap();
    let final_entry = read["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(final_entry["role"], "assistant", "{read}");
    assert_eq!(final_entry["message"]["content"], json!([]));
    assert!(final_entry.get("runner_entry").is_none());
    assert_eq!(result["final_message"]["mid"], final_entry["mid"]);
    assert_eq!(result["final_message"]["ordinal"], final_entry["ordinal"]);
    assert_ne!(result["final_message"]["mid"], read["messages"][0]["mid"]);
    assert!(
        result["final_message"]["mid"]
            .as_str()
            .unwrap()
            .starts_with("thalamus-final-"),
        "a new seal records the answer instead of using the legacy fallback: {result}"
    );
    let opted_in = f
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":final_entry["ordinal"],"limit":1,"include_display_facts":true}),
        )
        .await
        .unwrap();
    let opted_in = &opted_in["messages"][0];
    assert_eq!(
        opted_in["runner_entry"],
        json!({"code":"host_stored_no_reply"})
    );
    assert_eq!(opted_in["message"], final_entry["message"]);
    let history = f
        .call(
            &binding,
            "session.history",
            json!({"from_mid":final_entry["mid"],"limit":1,"form":"display"}),
        )
        .await
        .unwrap();
    let display = &history["messages"][0];
    assert_eq!(display["row"]["runner_entry"], opted_in["runner_entry"]);
    assert_eq!(display["row"]["text"], "");
    record_runner_entry_sample("opencode2-read-entry.json", opted_in);
    record_runner_entry_sample("opencode2-display-entry.json", display);

    // Compaction and request rendering read the native host transcript. The runner-only
    // answer therefore cannot become a compaction entry or Setup's newest cursor.
    let session = f.runner.session(&reference).unwrap().unwrap();
    let native = f.host.only();
    let rows: Vec<std::sync::Arc<Value>> = {
        let sessions = f.host.sessions.lock().unwrap();
        sessions
            .get(&native)
            .unwrap()
            .rows
            .iter()
            .cloned()
            .map(std::sync::Arc::new)
            .collect()
    };
    let entries = crate::neutral::opencode2::entries(&rows, 1, &Default::default()).unwrap();
    assert!(!entries
        .iter()
        .any(|entry| entry.mid == result["final_message"]["mid"]));
    assert_eq!(
        entries.last().map(|entry| entry.mid.as_str()),
        read["messages"][0]["mid"].as_str()
    );
    f.runner
        .store
        .snapshot(&reference, |tx| {
            assert_eq!(
                tx.entry_catalog(&session.lineage)?.last_assistant_ordinal,
                None
            );
            assert!(tx.newest_assistant_index(&session.lineage)?.is_none());
            Ok(())
        })
        .unwrap();
}

/// An empty host reply is still the run's last model step: its message is present with
/// empty text rather than replaced by an earlier entry.
#[tokio::test]
async fn a_completed_runs_empty_host_reply_is_its_final_message() {
    let f = fixture();
    let binding = owner();
    let sent = f
        .call(&binding, "session.send", send("hello", "empty-host-reply"))
        .await
        .unwrap();
    let reference = binding.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.reply(&f.host.only(), json!([]));
    f.observe(&reference).await;
    let result = f
        .call(&binding, "run.result", json!({"run_id":sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "");
    let read = f
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":1,"limit":10}),
        )
        .await
        .unwrap();
    let final_entry = read["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(final_entry["role"], "assistant");
    assert_eq!(result["final_message"]["mid"], final_entry["mid"]);
}

/// A normal OpenCode 2 result is recorded beside the empty-reply contract sample.
#[tokio::test]
async fn a_completed_run_names_the_host_answer_text() {
    let f = fixture();
    let binding = owner();
    let sent = f
        .call(
            &binding,
            "session.send",
            send("hello", "ordinary-host-reply"),
        )
        .await
        .unwrap();
    let reference = binding.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "answer from the last step");
    let result = f
        .call(&binding, "run.result", json!({"run_id":sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "answer from the last step");
    record_host_parity_sample("opencode2-run-result.json", &result);
}

/// Reads do not rewrite a run sealed before empty answers were recorded. Its historical
/// OpenCode 2 fallback remains in place so an already-decodable stored result stays valid.
#[tokio::test]
async fn a_legacy_completed_run_keeps_its_historical_answer() {
    let f = fixture();
    let binding = owner();
    let sent = f
        .call(&binding, "session.send", send("hello", "legacy-final"))
        .await
        .unwrap();
    let reference = binding.session_ref().unwrap();
    let run_id = sent["run_id"].as_str().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.stop_turn(&f.host.only());
    f.observe(&reference).await;
    f.runner
        .store
        .write(&reference, |tx| {
            let mut run: RunRecord = tx.run_state(run_id)?.unwrap();
            run.state = "completed".into();
            run.ended_at = Some(2_000);
            // Store the old terminal record directly, without the new seal's entry write.
            tx.put_run(run_id, &run)
        })
        .unwrap();
    let result = f
        .call(&binding, "run.result", json!({"run_id":run_id}))
        .await
        .unwrap();
    let read = f
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":1,"limit":10}),
        )
        .await
        .unwrap();
    assert_eq!(read["messages"].as_array().unwrap().len(), 1);
    assert_eq!(result["final_message"]["mid"], read["messages"][0]["mid"]);
    assert_eq!(result["final_message"]["text"], "");
}

/// What in `text` a published sample must never hold, if anything: a home or temporary
/// folder of the machine that recorded it, as a path or as Claude Code names a project's
/// folder after its path (each `/` made `-`), or an email address.
pub fn private(text: &str) -> Option<String> {
    for folder in ["/Users/", "/home/", "/var/folders"] {
        let named = folder.replace('/', "-");
        for found in [folder, named.as_str()] {
            if text.contains(found) {
                return Some(found.to_owned());
            }
        }
    }
    email(text)
}

/// The first email address in `text`: address characters, `@`, then a domain of at least
/// two labels whose last is letters only.
pub fn email(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let local = |b: u8| b.is_ascii_alphanumeric() || b"._%+-".contains(&b);
    let domain = |b: u8| b.is_ascii_alphanumeric() || b".-".contains(&b);
    for (at, _) in text.match_indices('@') {
        let start = bytes[..at]
            .iter()
            .rposition(|b| !local(*b))
            .map_or(0, |found| found + 1);
        let end = bytes[at + 1..]
            .iter()
            .position(|b| !domain(*b))
            .map_or(bytes.len(), |found| at + 1 + found);
        let host = text[at + 1..end].trim_end_matches(['.', '-']);
        let last = host.rsplit('.').next().unwrap_or_default();
        if start < at
            && host.contains('.')
            && last.len() >= 2
            && last.bytes().all(|b| b.is_ascii_alphabetic())
        {
            return Some(text[start..at + 1 + host.len()].to_owned());
        }
    }
    None
}
