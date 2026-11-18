use super::*;
use crate::runner::{RunRecord, Runner, SessionRecord};

pub(crate) const SKIPPED: &str = "skipped_after_submit";

pub(crate) struct Submission {
    key: String,
    reply: Value,
}

impl Runner {
    pub(in crate::runner) fn describe_structured_output(
        &self,
        binding: &crate::runner::Binding,
        mut description: Value,
    ) -> Value {
        if self.structured_enabled(binding.harness()) {
            let groups = description["capabilities"]
                .as_array_mut()
                .expect("description has capabilities");
            for group in [
                cortexkit_role_llm_runner::capabilities::STRUCTURED_OUTPUT,
                cortexkit_role_llm_runner::capabilities::SUBMIT_STREAMED_SIBLINGS,
            ] {
                if !groups.iter().any(|value| value == group) {
                    groups.push(json!(group));
                }
            }
        }
        description
    }

    pub(in crate::runner) fn forget_committed_submissions(&self, reference: &str) {
        let mut submitted = self.submitted.lock().unwrap_or_else(|p| p.into_inner());
        submitted.retain(|(session, run), _| {
            session != reference
                || self
                    .store
                    .snapshot(reference, |tx| {
                        Ok(tx
                            .run_state::<RunRecord>(run)?
                            .is_some_and(|run| !run.terminal()))
                    })
                    .unwrap_or(true)
        });
    }

    /// Dispatch catches up and wakes the host before send intake. Structured-output
    /// refusals must precede both, while retries still name send_id_reuse first.
    pub(in crate::runner) fn structured_preflight(
        &self,
        binding: &crate::runner::Binding,
        object: &Map<String, Value>,
    ) -> Result<(), Refusal> {
        if !self.structured_enabled(binding.harness()) && !object.contains_key(FIELD) {
            return Ok(());
        }
        let reference = binding.session_ref()?;
        let session = self.session(&reference)?;
        if let Some(id) = object.get("send_id").and_then(Value::as_str) {
            if let Some(existing) = self.existing_send(binding, session.as_ref(), id)? {
                if object.contains_key(FIELD) || existing.fields.contains_key(FIELD) {
                    if let Some(field) = crate::runner::send::reused_field(
                        &existing.fields,
                        &crate::runner::send::field_digests(object)?,
                    ) {
                        return Err(Refusal::new(
                            "send_id_reuse",
                            "send_id was used for a different send",
                            Some(json!({"field":field})),
                        ));
                    }
                    return Ok(());
                }
            }
        }
        self.structured_admit(binding.harness(), object, session.as_ref())?;
        let steer = object.get("delivery").and_then(Value::as_str) == Some("steer")
            || object
                .get("delivery_order")
                .and_then(Value::as_array)
                .is_some_and(|modes| {
                    modes
                        .iter()
                        .any(|mode| mode == "steer" || mode["mode"] == "steer")
                });
        if steer {
            if let Some(run) = self.structured_run(&reference)? {
                check_follow(object, run.structured_request.as_ref())?;
            }
        }
        Ok(())
    }

    pub(crate) fn structured_enabled(&self, harness: &str) -> bool {
        harness == crate::opencode2::HARNESS
            && self
                .structured_output_enabled
                .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn enable_structured_output(&self) {
        self.structured_output_enabled
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub(in crate::runner) fn structured_admit(
        &self,
        harness: &str,
        object: &Map<String, Value>,
        session: Option<&SessionRecord>,
    ) -> Result<Option<Frozen>, Refusal> {
        let Some(request) = parse(object)? else {
            return Ok(None);
        };
        let tools = session
            .map(|s| {
                if s.launch.no_tools {
                    vec![]
                } else {
                    s.registrations
                        .iter()
                        .flat_map(|r| r.names.clone())
                        .collect()
                }
            })
            .unwrap_or_default();
        request
            .check(self.structured_enabled(harness), &tools)
            .map_err(Refusal::invalid)?;
        admit(&request, &tools)?;
        Frozen::new(&request).map(Some)
    }

    pub(in crate::runner) fn structured_run(
        &self,
        reference: &str,
    ) -> Result<Option<RunRecord>, Refusal> {
        Ok(self.store.snapshot(reference, |tx| {
            let runs = tx.live_runs::<RunRecord>()?;
            Ok(runs
                .iter()
                .rev()
                .find(|r| r.state == "active")
                .or_else(|| runs.iter().find(|r| r.state == "pending"))
                .cloned())
        })?)
    }

    /// Add the run's tool or instructions to the same surface as plan tools. Both
    /// loader registration and each model request read this surface.
    pub(in crate::runner) fn structured_surface(
        &self,
        reference: &str,
        mut surface: Value,
    ) -> Result<Value, Refusal> {
        let Some(run) = self.structured_run(reference)? else {
            return Ok(surface);
        };
        let Some(frozen) = run.structured_request else {
            return Ok(surface);
        };
        let request = frozen.request();
        if let Some(tool) = submit_tool(&request) {
            let tools = surface["tools"].as_array_mut().expect("surface has tools");
            tools.retain(|tool| tool["name"] != SUBMIT_RESULT_TOOL);
            tools.push(tool);
        } else {
            let instructions = format!(
                "Return only a JSON value matching this JSON Schema: {}",
                frozen.schema_jcs
            );
            let system = surface["system_text"].as_str().unwrap_or_default();
            surface["system_text"] = json!(if system.is_empty() {
                instructions
            } else {
                format!("{system}\n\n{instructions}")
            });
        }
        Ok(surface)
    }

    /// Return provisional submit/skip answers before provider dispatch. Nothing here
    /// writes the store: the finished stored assistant row is the durable authority.
    pub(crate) async fn structured_tool_call(
        &self,
        reference: &str,
        value: &Value,
    ) -> Result<Option<Value>, &'static str> {
        let _guard = self.lock(reference).await;
        let run = self
            .store
            .snapshot(reference, |tx| {
                // A retried call can belong to an already stored step, even after the
                // next run starts. Its message key identifies the original run.
                if let Some(mid) = value["call_key"]
                    .as_str()
                    .and_then(|key| key.rsplit_once('/').map(|(mid, _)| mid))
                {
                    if let Some(owner) = tx.run_of_call_message(mid)? {
                        if let Some(run) = tx.run_state::<RunRecord>(&owner)? {
                            return Ok(Some(run));
                        }
                    }
                }
                let runs = tx.live_runs::<RunRecord>()?;
                if let Some(run) = runs
                    .iter()
                    .rev()
                    .find(|r| r.state == "active")
                    .or_else(|| runs.iter().find(|r| r.state == "pending"))
                {
                    return Ok(Some(run.clone()));
                }
                let Some(session) = tx.session::<SessionRecord>()? else {
                    return Ok(None);
                };
                Ok(tx
                    .newest_run_summary::<RunRecord>(&session.lineage, None)?
                    .map(|(_, run)| run))
            })
            .map_err(|_| "store_unavailable")?;
        let Some(run) = run else { return Ok(None) };
        let Some(frozen) = &run.structured_request else {
            return Ok(None);
        };
        if frozen.mode != Mode::SubmitTool {
            return Ok(None);
        }
        let tool = value["tool"].as_str().ok_or("invalid_request")?;
        let key = value["call_key"]
            .as_str()
            .or_else(|| value["call_id"].as_str())
            .ok_or("invalid_request")?;
        if run.terminal() {
            if run
                .structured_output
                .as_ref()
                .is_some_and(|r| r["validation"] != "absent")
            {
                let calls = self
                    .store
                    .read(reference, |tx| tx.run::<RunRecord>(&run.run_id))
                    .map_err(|_| "store_unavailable")?;
                let counted = calls
                    .as_ref()
                    .and_then(|r| r.calls.iter().find(|c| c.name == SUBMIT_RESULT_TOOL));
                if counted.is_some_and(|c| c.call_key.as_deref() == Some(key)) {
                    return Ok(Some(
                        json!({"result":{"outcome":"completed","result":run.structured_output},"run_over":true}),
                    ));
                }
                return Ok(Some(
                    json!({"accepted":false,"reason":SKIPPED,"run_over":true}),
                ));
            }
            return Ok(None);
        }
        let mut submitted = self.submitted.lock().unwrap_or_else(|p| p.into_inner());
        let run_key = (reference.to_owned(), run.run_id.clone());
        if let Some(counted) = submitted.get(&run_key) {
            return Ok(Some(if counted.key == key {
                counted.reply.clone()
            } else {
                json!({"accepted":false,"reason":SKIPPED,"run_over":true})
            }));
        }
        if tool != SUBMIT_RESULT_TOOL {
            return Ok(None);
        }
        let result = frozen.result(Produced::Submit(value["args"].clone()), vec![]);
        let reply = json!({"result":{"outcome":"completed","result":result},"run_over":true});
        submitted.insert(
            run_key,
            Submission {
                key: key.to_owned(),
                reply: reply.clone(),
            },
        );
        Ok(Some(reply))
    }
}

pub(super) fn skipped(call: &crate::runner::store::entry_codec::StoredCall) -> bool {
    call.state == crate::runner::store::entry_codec::CallState::NotExecuted
        && call
            .result
            .as_ref()
            .is_some_and(|v| v["message"] == SKIPPED)
}
