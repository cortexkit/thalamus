//! Structured executes on a host that records a reply before it runs its tools.
use super::*;
use crate::runner::{RunRecord, Runner, SessionRecord};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct AcceptedSubmit {
    pub key: String,
    pub mid: String,
    pub position: usize,
    pub value: Value,
    /// A host-generated, empty abort directly following the reply's tool results.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub omit_abort: Option<String>,
}

/// Evidence read from the source journal, not stored in the runner.
pub(crate) struct JournalSubmit {
    pub mid: String,
    pub position: usize,
    pub input: Value,
    pub skipped: Vec<SkippedSibling>,
    pub tool_error: Option<String>,
    pub omit_abort: Option<String>,
}

impl Runner {
    pub(in crate::runner) async fn read_journal_submits(
        &self,
        reference: &str,
        session: &SessionRecord,
        run: &RunRecord,
        guard: &mut Option<crate::runner::session_lock::SessionGuard>,
    ) -> Result<Vec<JournalSubmit>, crate::Error> {
        let (Some(start), Ok(host)) = (run.start_message.as_deref(), self.host_for(session)) else {
            return Ok(Vec::new());
        };
        let evidence = self
            .session_io(
                reference,
                guard,
                host.journal_submit_attempts(session.content.as_ref(), start),
            )
            .await?;
        let attempts = match evidence {
            Ok(attempts) => attempts,
            Err(error) => {
                tracing::warn!(target: "runner", session = %reference, run = %run.run_id, %error,
                    "the journal could not be read for the run's structured result");
                return Ok(Vec::new());
            }
        };
        self.store.snapshot(reference, |tx| {
            let mut assigned = Vec::new();
            for attempt in attempts {
                if tx
                    .entry_index_by_mid(&run.lineage, &attempt.mid)?
                    .is_some_and(|entry| entry.run_id.as_deref() == Some(&run.run_id))
                {
                    assigned.push(attempt);
                }
            }
            Ok(assigned)
        })
    }

    pub(crate) fn owns_submit_reply(
        &self,
        reference: &str,
        run: &RunRecord,
        mid: &str,
    ) -> Result<bool, &'static str> {
        self.store
            .snapshot(reference, |tx| {
                Ok(tx
                    .entry_index_by_mid(&run.lineage, mid)?
                    .is_some_and(|entry| entry.run_id.as_deref() == Some(&run.run_id)))
            })
            .map_err(|_| "shim_unavailable")
    }

    /// Prefer the reply's assigned run to the live run for retries. An unmatched
    /// request still has to cross the live run's gate; it cannot pick another lane
    /// just by naming a missing row.
    pub(crate) fn journal_submit_run(
        &self,
        reference: &str,
        mid: Option<&str>,
    ) -> Result<Option<RunRecord>, &'static str> {
        let owned = self
            .store
            .snapshot(reference, |tx| {
                let owner =
                    if let (Some(mid), Some(session)) = (mid, tx.session::<SessionRecord>()?) {
                        tx.entry_index_by_mid(&session.lineage, mid)?
                            .and_then(|entry| entry.run_id)
                    } else {
                        None
                    };
                match owner {
                    Some(owner) => tx.run_state::<RunRecord>(&owner),
                    None => Ok(None),
                }
            })
            .map_err(|_| "shim_unavailable")?;
        Ok(match owned {
            Some(run) => Some(run),
            None => self
                .structured_run(reference)
                .map_err(|_| "shim_unavailable")?,
        }
        .filter(|run| {
            run.structured_request
                .as_ref()
                .is_some_and(|request| request.journal_submit_tool.is_some())
        }))
    }

    pub(crate) async fn accept_journal_submit(
        &self,
        reference: &str,
        owner: &str,
        key: &str,
        mid: &str,
        position: usize,
        args: &Value,
    ) -> Result<Value, &'static str> {
        let _guard = self.lock(reference).await;
        let answer = self
            .store
            .write(reference, |tx| {
                let Some(mut run) = tx.run_state::<RunRecord>(owner)? else {
                    return Ok(None);
                };
                if let Some(answer) = run.journal_submit_answer(key, args) {
                    return Ok(Some(answer));
                }
                let Some(frozen) = run
                    .structured_request
                    .as_ref()
                    .filter(|request| request.journal_submit_tool.is_some())
                else {
                    return Ok(None);
                };
                let Some(entry) = tx.entry_index_by_mid(&run.lineage, mid)? else {
                    return Ok(None);
                };
                if run.state != "active" || entry.run_id.as_deref() != Some(owner) {
                    return Ok(None);
                }
                let result = frozen.result(Produced::Submit(args.clone()), Vec::new());
                if result.validation != validation::PASSED {
                    // Give the model the same bounded diagnostics so it can try again.
                    // A refusal still doesn't decide the run's result; the journal does.
                    return Ok(Some(json!({
                        "accepted": false,
                        "reason": "invalid_submit",
                        "errors": result.errors,
                        "errors_truncated": result.errors_truncated,
                    })));
                }
                run.accepted_submits.push(AcceptedSubmit {
                    key: key.to_owned(),
                    mid: mid.to_owned(),
                    position,
                    value: args.clone(),
                    omit_abort: None,
                });
                tx.put_run_state(owner, &run)?;
                Ok(Some(
                    json!({"result":{"outcome":"completed","result":result},"run_over":true}),
                ))
            })
            .map_err(|_| "store_busy")?;
        Ok(answer.unwrap_or_else(|| json!({"accepted":false,"reason":"unmatched_call_key"})))
    }
}

impl RunRecord {
    /// Pi sees the whole reply before any call. A valid counted submit can take
    /// precedence over a step limit even while the submit itself is still pending.
    pub(crate) fn journal_submit_is_valid(&self, args: &Value) -> bool {
        self.structured_request.as_ref().is_some_and(|request| {
            request
                .result(Produced::Submit(args.clone()), Vec::new())
                .validation
                == validation::PASSED
        })
    }

    pub(in crate::runner) fn has_journal_submits(&self) -> bool {
        self.structured_request
            .as_ref()
            .is_some_and(|frozen| frozen.journal_submit_tool.is_some())
    }

    pub(crate) fn journal_submit_answer(&self, key: &str, args: &Value) -> Option<Value> {
        let accepted = self
            .accepted_submits
            .iter()
            .find(|accepted| accepted.key == key)?;
        if &accepted.value != args {
            return Some(json!({"accepted": false, "reason": "call_key_conflict"}));
        }
        let result = self
            .structured_request
            .as_ref()?
            .result(Produced::Submit(accepted.value.clone()), Vec::new());
        Some(json!({"result":{"outcome":"completed","result":result},"run_over":true}))
    }

    /// Called at run end, when every observed attempt is final. The journal orders
    /// attempts, but can never prove a pass: only a committed execute can do that.
    pub(in crate::runner) fn finish_journal_submits(&mut self, attempts: Vec<JournalSubmit>) {
        let Some(frozen) = self.structured_request.as_ref() else {
            return;
        };
        let mut last_accepted = None;
        for attempt in &attempts {
            if let Some(accepted) = self.accepted_submits.iter_mut().find(|accepted| {
                accepted.mid == attempt.mid && accepted.position == attempt.position
            }) {
                accepted.omit_abort.clone_from(&attempt.omit_abort);
                last_accepted = Some((accepted.value.clone(), attempt.skipped.clone()));
            }
        }
        let result = if let Some((value, skipped)) = last_accepted.or_else(|| {
            self.accepted_submits
                .last()
                .map(|accepted| (accepted.value.clone(), Vec::new()))
        }) {
            frozen.result(Produced::Submit(value), skipped)
        } else if let Some(failed) = attempts.into_iter().last() {
            frozen.result(
                Produced::UnacceptedSubmit(
                    failed.input,
                    failed
                        .tool_error
                        .as_deref()
                        .unwrap_or("submit_not_executed"),
                ),
                failed.skipped,
            )
        } else {
            frozen.result(Produced::Nothing, Vec::new())
        };
        self.structured_output =
            Some(serde_json::to_value(result).expect("structured result is JSON"));
        if self.state == "interrupted"
            && self
                .accepted_submits
                .iter()
                .any(|accepted| accepted.omit_abort.is_some())
        {
            self.state = "completed".into();
            self.reason = None;
            self.error = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run() -> RunRecord {
        let request = StructuredOutput::new(Mode::SubmitTool, json!({"type":"object"}));
        serde_json::from_value(json!({
            "run_id":"run", "lineage":"lineage", "send_id":"send", "state":"active",
            "structured_request": Frozen::new_for_journal(&request, true).unwrap()
        }))
        .unwrap()
    }

    fn attempt(mid: &str, error: Option<String>) -> JournalSubmit {
        JournalSubmit {
            mid: mid.into(),
            position: 0,
            input: json!({}),
            skipped: Vec::new(),
            tool_error: error,
            omit_abort: None,
        }
    }

    fn accepted(mid: &str) -> AcceptedSubmit {
        AcceptedSubmit {
            key: format!("session/{mid}/submit"),
            mid: mid.into(),
            position: 0,
            value: json!({"answer":mid}),
            omit_abort: None,
        }
    }

    #[test]
    fn journal_rows_cannot_prove_a_pass_and_failure_reason_is_bounded() {
        let mut run = run();
        run.finish_journal_submits(vec![attempt("valid-arguments", None)]);
        let result = run.structured_output.as_ref().unwrap();
        assert_eq!(result["validation"], "failed");
        assert_eq!(result["errors"], json!(["submit_not_executed"]));
        run.finish_journal_submits(vec![
            attempt("first", Some("not last".into())),
            attempt("last", Some("é".repeat(500))),
        ]);
        let result = run.structured_output.as_ref().unwrap();
        assert_eq!(result["validation"], "failed");
        assert!(result["errors"][0].as_str().unwrap().starts_with('é'));
        assert!(result["errors"][0].as_str().unwrap().len() <= 256);
        assert_eq!(result["errors_truncated"], true);
    }

    #[test]
    fn journal_order_picks_the_last_acceptance_not_the_last_failure_or_arrival() {
        let mut run = run();
        run.accepted_submits = vec![accepted("last-accepted"), accepted("first-accepted")];
        run.finish_journal_submits(vec![
            attempt("first-accepted", None),
            attempt("last-accepted", None),
            attempt("failed", Some("too late".into())),
        ]);
        assert_eq!(
            run.structured_output.unwrap()["value"],
            json!({"answer":"last-accepted"})
        );
    }

    #[test]
    fn journal_acceptance_record_is_additive_for_older_readers() {
        #[derive(Deserialize)]
        struct EarlierRun {
            run_id: String,
            structured_request: EarlierRequest,
        }
        #[derive(Deserialize)]
        struct EarlierRequest {
            mode: Mode,
            schema_jcs: String,
        }
        let mut run = run();
        let without = serde_json::to_value(&run).unwrap();
        assert!(without.get("accepted_submits").is_none());
        run.accepted_submits.push(accepted("reply"));
        let new = serde_json::to_value(&run).unwrap();
        let old: EarlierRun = serde_json::from_value(new).unwrap();
        assert_eq!(old.run_id, "run");
        assert_eq!(old.structured_request.mode, Mode::SubmitTool);
        assert_eq!(old.structured_request.schema_jcs, r#"{"type":"object"}"#);
        let reloaded: RunRecord = serde_json::from_value(without).unwrap();
        assert!(reloaded.accepted_submits.is_empty());
    }
}
