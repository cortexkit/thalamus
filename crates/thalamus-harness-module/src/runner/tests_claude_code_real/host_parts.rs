//! Host facts on a real Claude Code session (`runner::host_parts`): a stopped turn
//! leaves Claude Code's interrupt marker in the stopped prompt's message, which the next
//! request sends merged with the prompt, and a person's prompt of the same text follows.
use super::*;
use crate::sqlite_integer::{read_u64, sql_i64};

/// Count body reads made by the runner, not the host's own journal follower. Delegating
/// facts unchanged keeps tool-result and host-part reads faithful to the real file.
struct BodyReads {
    inner: Arc<dyn super::super::store::harness_content::HarnessContent>,
    mids: std::sync::Mutex<Vec<String>>,
}

impl super::super::store::harness_content::HarnessContent for BodyReads {
    fn profile(&self) -> &'static str {
        self.inner.profile()
    }
    fn messages(&self, mids: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        self.mids
            .lock()
            .unwrap()
            .extend(mids.iter().map(|mid| (*mid).to_owned()));
        self.inner.messages(mids)
    }
    fn entry_facts(
        &self,
        mids: &[&str],
    ) -> Result<std::collections::HashMap<String, crate::bridge::shim_v4::StepFacts>, String> {
        self.inner.entry_facts(mids)
    }
    fn call_results(
        &self,
        mid: &str,
        calls: &[&str],
    ) -> Result<std::collections::HashMap<String, Value>, String> {
        self.inner.call_results(mid, calls)
    }
    fn host_parts(
        &self,
        mids: &[&str],
    ) -> Result<
        std::collections::HashMap<String, Vec<cortexkit_role_llm_runner::read::HostPart>>,
        String,
    > {
        self.inner.host_parts(mids)
    }
}

/// `(message id, part, host_code)` for each opted-in read entry's `host_parts` fact, or
/// each display row part marked `host`.
fn facts(page: &Value, display: bool) -> Vec<(String, String, Option<String>)> {
    let mut found = Vec::new();
    for entry in entries(page) {
        let mid = entry["mid"].as_str().unwrap().to_owned();
        let marked: Vec<Value> = if display {
            entry["row"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|part| part.get("host").is_some() || part.get("host_code").is_some())
                .cloned()
                .collect()
        } else {
            entry["host_parts"].as_array().cloned().unwrap_or_default()
        };
        for part in marked {
            if display {
                assert_eq!(part["host"], true, "{part}");
            }
            found.push((
                mid.clone(),
                part["part"].as_str().unwrap().to_owned(),
                part["host_code"].as_str().map(str::to_owned),
            ));
        }
    }
    found
}

/// Every read a host fact could appear on: `(session.read with display facts, the same
/// read in descriptors mode, raw session.history, display session.history)`.
async fn reads(rig: &Rig, binding: &super::super::Binding) -> (Value, Value, Value, Value) {
    (
        rig.call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true}),
        )
        .await,
        rig.call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true,
                "media": "descriptors"}),
        )
        .await,
        rig.call(binding, "session.history", json!({"limit": 50}))
            .await,
        rig.call(
            binding,
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await,
    )
}

/// After a stop, the stopped prompt's message as Claude Code sends it holds its interrupt
/// marker. With the switch on, the opted-in read (inline and descriptors) and the display
/// rows mark exactly that block, with code `interrupted`, and nothing in the person's
/// later prompt of the marker's own text; raw history carries no facts. With the switch
/// off (as shipped), nothing is marked and every reply is as before.
///
/// The turn before the stop gives the session entries that the merge keeps. The next
/// request merges the stopped prompt with its interruption marker; the cut happens
/// during that next turn and removes the stopped history, not the new tool turn.
/// Restarting makes the next turn use a new CLI process with `--resume`. Choosing a
/// tool turn also exercises its call/result request cycle, rather than only a text
/// answer; neither step is needed merely to trigger the interruption merge. The runner
/// keeps the earlier entries on the same line without reading their bodies from the host.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_marks_interrupt_parts_and_rewrites_history_in_place_during_a_resumed_tool_turn_without_kept_body_reads(
) {
    let mut rig = Rig::start("real-claude-code-host-parts").await;
    let binding = rig.binding("cc-host-parts");
    // A chat that keeps Claude Code's sentence about a stop, as older versions did.
    crate::runner::KEEPS_STOPPED_REPLIES
        .lock()
        .unwrap()
        .insert(binding.session_ref().unwrap());
    let first = rig.turn(&binding, json!({"prompt":"[[script:plain]] before the stop", "send_id":"cc-before", "model":model(), "plan":plan()})).await;
    assert_eq!(first["state"], "completed", "{first}");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-hold]] start long", "send_id": "cc-1", "model": model(), "plan": plan()}),
        )
        .await;
    rig.wait_for_request("start long").await;
    rig.wait_started(&binding, "cc-1").await;
    let cancelled = rig
        .call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    assert_eq!(cancelled, "ack");
    let status = settle(&rig.runner, &binding, &run, 120).await;
    rig.release("release-hold");
    assert_eq!(status["state"], "cancelled", "{status}");
    let reference = binding.session_ref().unwrap();
    rig.restart().await;
    follow_again(&rig, &reference).await;
    let before_merge = rig.runner.session(&reference).unwrap().unwrap();
    let prefix_before = rig
        .runner
        .store
        .snapshot(&reference, |tx| {
            Ok(tx.full_entry_index(&before_merge.lineage)?.entries)
        })
        .unwrap();
    let cuts_before = super::super::lineage::REWRITE_STEPS
        .lock()
        .unwrap()
        .get(&(reference.clone(), super::super::lineage::RewriteStep::Moved))
        .copied()
        .unwrap_or(0);
    rig.runner.forget_cached_bodies(&reference);
    let body_reads = Arc::new(BodyReads {
        inner: rig
            .runner
            .store
            .snapshot(&reference, |tx| tx.content_reader())
            .unwrap(),
        mids: Default::default(),
    });
    rig.runner
        .store
        .install_test_reader(&reference, body_reads.clone());
    let next = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-echo]] after the stop", "send_id": "cc-2", "model": model()}),
        )
        .await;
    assert_eq!(next["state"], "completed", "{next}");
    let after_merge = rig.runner.session(&reference).unwrap().unwrap();
    assert_eq!(after_merge.lineage, before_merge.lineage);
    assert!(after_merge.history_version > before_merge.history_version);
    let cuts = super::super::lineage::REWRITE_STEPS
        .lock()
        .unwrap()
        .get(&(reference.clone(), super::super::lineage::RewriteStep::Moved))
        .copied()
        .unwrap_or(0)
        - cuts_before;
    assert_eq!(
        cuts,
        after_merge.history_version - before_merge.history_version
    );
    let keep_end: u64 = rig.store.with_conn(|conn| conn.query_row(
        "SELECT MIN(changed_from) FROM harness_runner_history_rewrite WHERE session_ref=?1 AND history_version>?2",
        rusqlite::params![reference, sql_i64(before_merge.history_version)?], |r| read_u64(r, 0),
    )).unwrap();
    let kept: Vec<_> = prefix_before
        .iter()
        .filter(|entry| entry.ordinal < keep_end)
        .collect();
    assert!(!kept.is_empty(), "the merge must leave a nonempty prefix");
    let prefix_after = rig
        .runner
        .store
        .snapshot(&reference, |tx| {
            Ok(tx.full_entry_index(&after_merge.lineage)?.entries)
        })
        .unwrap();
    assert_eq!(
        kept,
        prefix_after
            .iter()
            .filter(|entry| entry.ordinal < keep_end)
            .collect::<Vec<_>>()
    );
    let read_mids = body_reads.mids.lock().unwrap().clone();
    assert!(
        kept.iter().all(|entry| !read_mids.contains(&entry.mid)),
        "kept bodies read: {read_mids:?}"
    );
    eprintln!("resumed tool turn after an interrupt: cuts={cuts}, keep_end={keep_end}; the stopped prompt's interruption marker is merged into its body");
    rig.runner
        .store
        .install_test_reader(&reference, body_reads.inner.clone());
    let typed = rig
        .turn(
            &binding,
            json!({"prompt": "[Request interrupted by user]", "send_id": "cc-3", "model": model()}),
        )
        .await;
    assert_eq!(typed["state"], "completed", "{typed}");

    assert!(rig.runner.host_parts_on(), "on as shipped");
    rig.runner.set_host_parts(false);
    let off = reads(&rig, &binding).await;
    assert_eq!(facts(&off.0, false), []);
    assert_eq!(facts(&off.1, false), []);
    assert_eq!(facts(&off.3, true), []);
    assert!(!off.2.to_string().contains("host_parts"));

    rig.runner.set_host_parts(true);
    let on = reads(&rig, &binding).await;
    let read = entries(&on.0);
    let stopped = read
        .iter()
        .find(|entry| entry["message"].to_string().contains("start long"))
        .unwrap_or_else(|| panic!("no stopped prompt: {}", on.0));
    let content = stopped["message"]["content"].as_array().unwrap();
    // Claude Code merges the next prompt into the stopped prompt's message, so the marker
    // carries the line feed its merge adds (`[Request interrupted by user]\n`); a request
    // that sends the marker last sends it bare.
    let at = content
        .iter()
        .position(|block| {
            block["text"]
                .as_str()
                .is_some_and(|text| text.trim_end_matches('\n') == "[Request interrupted by user]")
        })
        .unwrap_or_else(|| panic!("the stopped prompt holds no marker: {stopped}"));
    let marker = content[at]["text"].as_str().unwrap();
    assert!(
        [
            "[Request interrupted by user]",
            "[Request interrupted by user]\n"
        ]
        .contains(&marker),
        "{stopped}"
    );
    // Claude Code joins the next message to the stopped one, or puts an answer of its own
    // between them. A message that holds the words of both sends names each of them.
    let sent = |entry: &Value| entry["send_id"].as_str().map(str::to_owned);
    assert_eq!(sent(stopped).as_deref(), Some("cc-1"), "{stopped}");
    let next = read
        .iter()
        .find(|entry| entry["message"].to_string().contains("after the stop"))
        .unwrap_or_else(|| panic!("no next message: {}", on.0));
    if next["mid"] == stopped["mid"] {
        let senders: Vec<_> = stopped["joined_sends"]
            .as_array()
            .unwrap_or_else(|| panic!("the joined message names one sender: {stopped}"))
            .iter()
            .map(|send| send["send_id"].as_str().unwrap())
            .collect();
        assert_eq!(senders, ["cc-1", "cc-2"], "{stopped}");
    } else {
        assert_eq!(sent(next).as_deref(), Some("cc-2"), "{next}");
    }
    let person = read
        .iter()
        .find(|entry| entry["message"]["content"] == "[Request interrupted by user]")
        .unwrap_or_else(|| panic!("no message is the person's own marker text: {}", on.0));
    let marked = vec![(
        stopped["mid"].as_str().unwrap().to_owned(),
        at.to_string(),
        Some("interrupted".to_owned()),
    )];
    assert_eq!(facts(&on.0, false), marked, "inline read");
    assert_eq!(facts(&on.1, false), marked, "descriptors read");
    assert_eq!(facts(&on.3, true), marked, "display rows");
    assert_ne!(person["mid"], stopped["mid"]);
    assert_eq!(on.2, off.2, "raw history carries no host facts");
    // Without the facts every reply is what it was with the switch off.
    let mut stripped = on.0.clone();
    for entry in stripped["messages"].as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("host_parts");
    }
    assert_eq!(stripped, off.0);

    rig.runner.set_host_parts(false);
    let again = reads(&rig, &binding).await;
    assert_eq!((again.0, again.3), (off.0, off.3), "off again");
}

/// Kit case `run_result_completed_no_text_is_empty`, as far as Claude Code 2.1.318 allows
/// it: an answer of reasoning alone. Claude Code leaves that answer out of its next request
/// and asks the model again with words of its own
/// ([`crate::claude_code::journal::host_parts::NO_VISIBLE_OUTPUT`]), merged into the
/// prompt's message; the model's answer to them is the run's final message. Every read
/// that carries host facts marks those words as host text, code `no_visible_output`, so
/// they never read as the person's; the prompt's own text is not marked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_marks_its_ask_for_visible_output_as_host_text() {
    use crate::claude_code::journal::host_parts::{NO_VISIBLE_OUTPUT, NO_VISIBLE_OUTPUT_CODE};
    let rig = Rig::start("real-claude-code-visible-output").await;
    let routed = rig.route_through_gateway().await;
    routed.answer([
        reasoned_reply("msg_reasoning_only", Some("only thinking"), None, None),
        text_reply("Shown now."),
        text_reply("Not asked for."),
    ]);
    let binding = rig.binding("cc-visible-output");
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "think, say nothing", "send_id": "cc-1", "model": model(),
                "plan": plan()}),
        )
        .await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    // Claude Code asked again: the answer of reasoning alone is left out, and its words
    // follow the prompt's text in the prompt's message.
    let sent = received(&routed);
    assert_eq!(sent.len(), 2, "{sent:?}");
    let messages = sent[1]["messages"].as_array().unwrap();
    assert!(
        messages
            .iter()
            .all(|message| message["role"] != "assistant"),
        "{messages:?}"
    );
    let texts: Vec<&str> = messages[0]["content"]
        .as_array()
        .unwrap()
        .iter()
        .map(|block| block["text"].as_str().unwrap())
        .collect();
    let reminder = match real_claude_version() {
        "2.1.330" => NO_VISIBLE_OUTPUT.to_owned(),
        "2.1.331" | "2.1.332" | "2.1.335" | "2.1.336" | "2.1.337" | "2.1.341" | "2.1.346"
        | "2.1.347" | "2.1.348" | "2.1.349" | "2.1.350" | "2.1.351" | "2.1.352" | "2.1.353"
        | "2.1.354" | "2.1.355" | "2.1.356" | "2.1.357" | "2.1.358" => {
            format!("<system-reminder>\n{NO_VISIBLE_OUTPUT}\n</system-reminder>")
        }
        version => panic!("no visible-output wire expectation for {version}"),
    };
    assert_eq!(
        texts,
        ["think, say nothing\n", reminder.as_str()],
        "{messages:?}"
    );
    let result = rig
        .call(&binding, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(result["final_message"]["text"], "Shown now.", "{result}");
    let on = reads(&rig, &binding).await;
    let asked = entries(&on.0)
        .into_iter()
        .find(|entry| entry["message"].to_string().contains("think, say nothing"))
        .unwrap_or_else(|| panic!("no prompt: {}", on.0));
    let marked = vec![(
        asked["mid"].as_str().unwrap().to_owned(),
        "1".to_owned(),
        Some(NO_VISIBLE_OUTPUT_CODE.to_owned()),
    )];
    assert_eq!(facts(&on.0, false), marked, "inline read");
    assert_eq!(facts(&on.1, false), marked, "descriptors read");
    assert_eq!(facts(&on.3, true), marked, "display rows");
}
