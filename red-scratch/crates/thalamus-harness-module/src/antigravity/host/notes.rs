//! Notes of the plan's services that go to the agent with a tool's result (the runner's
//! `tool_result` delivery).
//!
//! The agent stores what the module's tool server answers and sends it in every later model
//! request. So the tool server puts a waiting note at the end of a plan tool's answer
//! ([`AntigravityHost::add_notes`]), and it repeats by itself. The agent's stored tool step
//! then says whether the note got there: before the runner indexes that step, the note lands
//! on it ([`AntigravityHost::settle_result`]). A call that ended without storing its answer
//! gives its notes back ([`AntigravityHost::release_notes`]). `runner::answer_notes` keeps the
//! records behind both.
//!
//! A note that no answer could take goes the next way its sender listed
//! ([`AntigravityHost::pass_notes`]).

use super::*;
use crate::antigravity::gateway::history::is_results;
use crate::neutral::antigravity::result_text;
use crate::runner::request_rides::RequestCarrier;
use std::collections::BTreeSet;

/// The most bytes of text the agent keeps of a result, the text parts joined with newlines:
/// it shortens a longer one, and the end, where the notes are, goes first.
pub(super) const KEPT_OK_BYTES: usize = 10_240;
pub(super) const KEPT_ERROR_BYTES: usize = 49_115;

/// How long a model request waits for a note to take the next way of its sender's list.
const PASS_WAIT: Duration = Duration::from_secs(2);

/// The notes of an open session.
pub(super) struct Notes {
    /// Whether an answer may hold a note whose stored result hasn't been read. It starts true:
    /// only the runner's store knows what an earlier module instance answered.
    open: AtomicBool,
    /// The sends the answers since the last model request had no room for.
    left: Mutex<BTreeSet<String>>,
}

impl Default for Notes {
    fn default() -> Self {
        Self {
            open: AtomicBool::new(true),
            left: Mutex::default(),
        }
    }
}

/// The text of an MCP tool result as the agent joins it, or `None` when a note can't go at
/// its end: beside a picture the agent stores the text in a form of its own.
fn text_bytes(result: &Value) -> Option<usize> {
    let parts = result["content"].as_array().filter(|p| !p.is_empty())?;
    let texts = parts
        .iter()
        .map(|part| part["text"].as_str().map(str::len))
        .sum::<Option<usize>>()?;
    Some(texts + parts.len() - 1)
}

/// Put `notes` at the end of the last text of `result`, as the llm-runner contract's `rides`
/// helper does with their texts.
fn append(result: &mut Value, notes: &str) {
    if let Some(Value::String(text)) = result["content"]
        .as_array_mut()
        .and_then(|parts| parts.last_mut())
        .and_then(|part| part.get_mut("text"))
    {
        text.push_str(notes);
    }
}

impl AntigravityHost {
    /// `result`, the answer to the call `carrier` names, with the notes it can take. The tool's
    /// own text was cut to its limit before, so a note never costs the tool a word.
    pub(in crate::antigravity) async fn add_notes(
        &self,
        reference: &str,
        carrier: &RequestCarrier,
        mut result: Value,
    ) -> Value {
        let (Some(runner), Some(session)) = (self.runner(), self.open_session(reference)) else {
            return result;
        };
        let kept = if result["isError"] == true {
            KEPT_ERROR_BYTES
        } else {
            KEPT_OK_BYTES
        };
        let room = text_bytes(&result).map(|own| move |notes: &str| own + notes.len() <= kept);
        let fits = room
            .as_ref()
            .map(|room| room as &(dyn Fn(&str) -> bool + Sync));
        match runner.notes_for_answer(reference, carrier, fits).await {
            Ok(notes) => {
                if !notes.text.is_empty() {
                    // The step is read only after the answer has left, and the mark is set
                    // before that.
                    session.notes.open.store(true, Ordering::Release);
                    append(&mut result, &notes.text);
                }
                session.notes.left.lock().unwrap().extend(notes.left);
            }
            Err(error) => {
                tracing::warn!(target: "antigravity", session = %reference, call_key = %carrier.call_key, %error,
                    "a tool's answer goes out without the notes waiting for it");
            }
        }
        result
    }

    /// The finished tool step `row` is about to be indexed: land the notes it stores, so that
    /// no reader is given them as the tool's words. Answers how many of its bytes are notes.
    pub(super) async fn settle_result(
        &self,
        session: &Session,
        runner: &Runner,
        row: &Value,
    ) -> Result<usize, crate::Error> {
        if !session.notes.open.load(Ordering::Acquire) {
            return Ok(0);
        }
        for (call, result) in runner.answers_with_notes(&session.reference)? {
            if row["id"] == result.as_str() && is_result_of(row, &call) {
                return runner
                    .settle_answer(&session.reference, &call, result_text(row))
                    .await;
            }
        }
        Ok(0)
    }

    /// Give back the notes of calls that are over without a stored result: `over` says whether
    /// a step that isn't finished will stay so. A finished step is left to
    /// [`Self::settle_result`].
    pub(super) async fn release_notes(
        &self,
        session: &Session,
        runner: &Runner,
        over: impl Fn(i64) -> bool,
    ) -> Result<(), crate::Error> {
        // Taken before the store is read, so an answer given a note meanwhile sets it again.
        if !session.notes.open.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        let mut open = false;
        for (call, result) in runner.answers_with_notes(&session.reference)? {
            let names = session.journal.names();
            let idx = names.index(&result).ok_or("a tool result is no step")?;
            let row = session.journal.point(idx)?;
            // The agent uses a step's number again when it resumes without that step.
            let own = row.as_ref().is_none_or(|row| is_result_of(row, &call));
            let stored = row.filter(|row| own && history::written(row));
            if stored.is_none() && (!own || over(idx)) {
                runner
                    .settle_answer(&session.reference, &call, None)
                    .await?;
            } else {
                open = true;
            }
        }
        if open {
            session.notes.open.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// The model request with `contents` follows finished tool results. The notes these had no
    /// room for, or all when none of them was a plan tool's, now go the next way their senders
    /// listed. One that becomes a steer is with the host once this returns, so this very
    /// request waits for it.
    pub(super) async fn pass_notes(&self, session: &Session, contents: &[Value]) {
        let left = std::mem::take(&mut *session.notes.left.lock().unwrap());
        let Some(runner) = self.runner() else { return };
        let plan_tool = answered_by_a_plan_tool(contents);
        if plan_tool && left.is_empty() {
            return;
        }
        let only = plan_tool.then_some(&left);
        let passed = match runner.send_waits_for_a_result(&session.reference) {
            Ok(false) => return,
            Ok(true) => runner.pass_notes(&session.reference, only).await,
            Err(error) => Err(error),
        };
        match passed {
            Ok(true) => {
                let _ =
                    tokio::time::timeout(PASS_WAIT, runner.host_reported(&session.reference)).await;
            }
            Ok(false) => (),
            Err(error) => {
                tracing::warn!(target: "antigravity", session = %session.reference, %error,
                    "notes no tool result could carry stay queued");
            }
        }
    }
}

/// Whether a plan tool gave one of the results that `contents` ends in. Once its history is
/// long, the agent replaces it with a summary of its own (a checkpoint). A request right after
/// that shows the summary in place of the results, and counts as if a plan tool gave one.
fn answered_by_a_plan_tool(contents: &[Value]) -> bool {
    let Some(results) = contents.last().filter(|item| is_results(item)) else {
        return true;
    };
    results["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|part| part["functionResponse"]["name"].as_str())
        .any(tools::is_plan_tool)
}

/// Whether tool step `row` holds the result of the call `call_key`, `<reply id>/<call id>`.
fn is_result_of(row: &Value, call_key: &str) -> bool {
    row["kind"] == "tool"
        && call_key
            .split_once('/')
            .is_some_and(|(_, id)| row["toolCallId"] == id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(texts: &[&str]) -> Value {
        json!({"content": texts.iter().map(|text| json!({"type":"text","text":text})).collect::<Vec<_>>()})
    }

    #[test]
    fn a_note_goes_at_the_end_of_text_the_agent_keeps_whole() {
        let mut result = texts(&["one", "two"]);
        assert_eq!(text_bytes(&result), Some("one\ntwo".len()));
        append(&mut result, "\n\nnote");
        assert_eq!(result, texts(&["one", "two\n\nnote"]));
        assert_eq!(text_bytes(&texts(&[])), None);
        let mut picture = texts(&["one"]);
        picture["content"]
            .as_array_mut()
            .unwrap()
            .push(json!({"type":"image","mimeType":"image/png","data":"AA=="}));
        assert_eq!(text_bytes(&picture), None);
    }

    #[test]
    fn a_round_of_the_agents_own_tools_offers_no_place() {
        let round = |names: &[&str]| {
            let parts: Vec<_> = names
                .iter()
                .map(|name| json!({"functionResponse":{"name":name,"response":{"output":"x"}}}))
                .collect();
            [json!({"role":"user","parts":parts})]
        };
        assert!(!answered_by_a_plan_tool(&round(&["manage_task"])));
        assert!(answered_by_a_plan_tool(&round(&[
            "manage_task",
            "mcp_thalamus_echo"
        ])));
        let summary = [json!({"role":"user","parts":[{"text":"<CONTEXT_SUMMARY>\nx"}]})];
        assert!(answered_by_a_plan_tool(&summary));
    }

    #[test]
    fn a_step_number_used_again_is_another_calls_result() {
        let row = json!({"kind":"tool","toolCallId":"a/b"});
        assert!(is_result_of(&row, "step-3/a/b"));
        assert!(!is_result_of(&row, "step-3/a"));
        assert!(!is_result_of(
            &json!({"kind":"model","toolCallId":"a/b"}),
            "step-3/a/b"
        ));
    }
}
