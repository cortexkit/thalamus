//! Settling what a stop left in a Claude Code session file
//! ([`crate::claude_code::journal::stopped`]): the runner leaves the unfinished answer and
//! Claude Code's sentence about the stop out of the chat, and counts what the answer cost.
use super::*;
use crate::claude_code::journal::stopped;
use crate::runner::StoppedReply;

impl ClaudeCodeHost {
    /// Have the runner decide about the stop at the end of `session`'s file, once a pass took
    /// in everything before it. Answers whether it did, so that the pass goes on from there.
    /// A decision that can't be made now is made at a later pass; no run ends before.
    pub(super) async fn settle_stop(&self, session: &Arc<Session>) -> bool {
        let Some(runner) = self.runner() else {
            return false;
        };
        let _pass = session.syncing.lock().await;
        let due = {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::take(&mut state.stop_is_next)
        };
        if !due || session.closed.load(Ordering::SeqCst) {
            return false;
        }
        match self.settle_stop_inner(&runner, session).await {
            Ok(settled) => {
                session.mark(|_| {});
                settled
            }
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %session.reference, %error,
                    "a stopped answer couldn't be settled; the next pass tries again");
                session.mark(|_| {});
                session.retry_later();
                false
            }
        }
    }

    async fn settle_stop_inner(
        &self,
        runner: &Runner,
        session: &Session,
    ) -> Result<bool, crate::Error> {
        let (stop, reply) = {
            let journal = session.journal.lock().await;
            let Some(stop) = journal.undecided_stop()? else {
                return Ok(false);
            };
            let reply = match &stop.reply {
                Some(mid) => Some(unfinished_answer(runner, session, &journal, mid)?),
                None => unwritten_answer(runner, session, &journal)?,
            };
            (stop, reply)
        };
        let mut left_out = Vec::new();
        // The answer first: a module that stops between the two finds the marker undecided
        // and comes back here.
        if let Some((message, facts, read_at)) = reply {
            let lineage = runner
                .session(&session.reference)
                .map_err(|refusal| refusal.message)?
                .ok_or("the session isn't recorded")?
                .lineage;
            let mid = message.mid.clone();
            let reply = StoppedReply {
                lineage: &lineage,
                message,
                facts,
                run: None,
                ids: vec![mid.clone()],
            };
            if runner
                .drop_stopped_reply(&session.reference, reply, read_at)
                .await?
            {
                left_out.push(mid);
            }
        }
        // The marker last: a stop counts as decided once the chat's list has it.
        let later = stopped::also_in_a_new_process(&stop.marker);
        let mut quiet = true;
        for id in [&later, &stop.marker] {
            quiet &= runner.leave_out_stop_note(&session.reference, id).await?;
        }
        let mut journal = session.journal.lock().await;
        if quiet {
            left_out.extend([later, stop.marker]);
        } else {
            journal.keep_stop(stop.marker);
        }
        if !journal.leave_out(left_out) {
            tracing::warn!(target: "claude_code", session = %session.reference,
                "a stopped answer was settled after the model had it; it leaves the requests when the module next opens the chat");
        }
        Ok(true)
    }

    /// What goes at the messages of the request `sent` that hold a left-out marker, by their
    /// position ([`stopped::Cut`]). Claude Code writes the rows such a message is made of
    /// around the time it sends it, so the newest one is waited for.
    pub(super) async fn cuts_of_stops(
        &self,
        session_ref: &str,
        sent: &Value,
    ) -> Result<Vec<(usize, stopped::Cut)>, String> {
        let messages = sent["messages"].as_array().map_or(&[][..], Vec::as_slice);
        let marked: Vec<usize> = (0..messages.len())
            .filter(|at| stopped::holds_interrupt(&messages[*at]))
            .collect();
        let Some(newest) = marked.last().copied() else {
            return Ok(Vec::new());
        };
        let session = self
            .by_reference(session_ref)
            .ok_or("the session is no longer hosted")?;
        let hash = |at: usize| super::super::journal::message_hash(&messages[at]);
        let ends_the_request = messages[newest + 1..]
            .iter()
            .all(|message| message["role"] == "system");
        let deadline = Instant::now() + JOURNAL_WAIT;
        loop {
            if ends_the_request {
                self.sync(&session).await;
            }
            let mut journal = session
                .refreshed_journal()
                .await
                .map_err(|error| error.to_string())?;
            let mut cuts = Vec::with_capacity(marked.len());
            for &at in &marked {
                let before = at.checked_sub(1).map(hash);
                let cut = journal
                    .stop_cut(&hash(at), before.as_deref())
                    .map_err(|error| error.to_string())?;
                cuts.extend(cut.map(|cut| (at, cut)));
            }
            let found = cuts.last().is_some_and(|(at, _)| *at == newest);
            if found || !ends_the_request || !journal.stop_is_open() || Instant::now() >= deadline {
                return Ok(cuts);
            }
            drop(journal);
            tokio::time::sleep(KEY_POLL).await;
        }
    }
}

/// An answer as the runner would have stored it, what it cost, and where the hand-outs of
/// its calls stood when it was read.
type Answer = (
    crate::bridge::shim_v4::Message,
    Option<crate::bridge::shim_v4::StepFacts>,
    crate::runner::DispatchMark,
);

/// The newest request's answer, for a stop that came before its first part was complete.
/// Claude Code writes nothing of such an answer, but the provider bills it: what it reported
/// and what streamed is known from the gateway alone.
fn unwritten_answer(
    runner: &Runner,
    session: &Session,
    journal: &Journal,
) -> Result<Option<Answer>, crate::Error> {
    let newest = {
        let steps = session.observed_steps.lock();
        let steps = steps.unwrap_or_else(|p| p.into_inner());
        steps.back().cloned()
    };
    let Some(step) = newest.filter(|step| step.stopped_usage.is_some()) else {
        return Ok(None);
    };
    let Some(mid) = step.message else {
        return Ok(None);
    };
    if journal.leaves_out(&mid) || journal.response(&mid)?.is_some() {
        return Ok(None);
    }
    let facts = crate::bridge::shim_v4::StepFacts {
        mid: mid.clone(),
        provider: PROVIDER.into(),
        model: step.model,
        host_message_id: Some(mid.clone()),
        reply_marker: true,
        row_kind: Some(crate::bridge::shim_v4::RowKind::Normal),
        step_timing: Some(step.timing),
        stopped_gateway_usage: step.stopped_usage,
        ..Default::default()
    };
    let streamed: Vec<Value> = runner
        .live_parts(&session.reference, &mid)
        .into_iter()
        .filter_map(|part| {
            let text = &part["delta"];
            Some(match part["type"].as_str()? {
                "reasoning_delta" => json!({"type": "thinking", "thinking": text}),
                "text_delta" => json!({"type": "text", "text": text}),
                "tool_input_delta" => json!({"type": "tool_use", "id": part["tool_call_id"],
                    "name": part["tool_name"], "input": text}),
                _ => return None,
            })
        })
        .collect();
    let message = as_message(&mid, json!({"role": "assistant", "content": streamed}));
    Ok(Some((message, Some(facts), runner.dispatch_mark())))
}

fn as_message(mid: &str, body: Value) -> crate::bridge::shim_v4::Message {
    crate::bridge::shim_v4::Message {
        mid: mid.to_owned(),
        live: false,
        point_read: false,
        tag_rendered: None,
        digest: crate::runner::store::transcript::digest(&body),
        edit: None,
        tags: Vec::new(),
        message: body,
    }
}

/// Answer `mid` of `journal`.
fn unfinished_answer(
    runner: &Runner,
    session: &Session,
    journal: &Journal,
    mid: &str,
) -> Result<Answer, crate::Error> {
    let read_at = journal
        .unhanded_since()
        .unwrap_or_else(|| runner.dispatch_mark());
    let body = journal
        .bodies(&[mid])?
        .remove(mid)
        .ok_or_else(|| format!("message {mid} isn't in the session file"))?;
    let facts = journal
        .response(mid)?
        .map(|response| step_facts(mid, &response, &session.reasoning, &session.observed_steps));
    Ok((as_message(mid, body), facts, read_at))
}
