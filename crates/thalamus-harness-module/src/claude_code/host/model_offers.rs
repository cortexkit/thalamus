//! Another model in the middle of a turn. Claude Code's plugin reads the run's selection file
//! before each model request, so writing it offers the model for the next request and
//! touches none that is under way.
use super::*;
use crate::claude_code::gateway::{effort_of, EffortChange, Shape, StatedEffort, StepModel};
use crate::runner::model_change::{ModelRequest, Refused, RequestFailure};
use cortexkit_role_llm_runner::head_selection::PlanModel;
use hyper::HeaderMap;

fn unavailable(refusal: crate::runner::Refusal) -> String {
    refusal.message
}

/// Whether a request, as Claude Code `sent` it, is one for `selection`.
fn asks_for(sent: &Value, selection: &PlanModel) -> bool {
    sent["model"] == selection.model.as_str()
        && selection
            .variant
            .as_deref()
            .is_none_or(|effort| effort_of(sent).as_deref() == Some(effort))
}

/// Whether a request, as Claude Code `sent` it, is for the model of `selection` at another
/// effort. Claude Code keeps a turn's effort, whatever the selection file says since.
fn other_effort(sent: &Value, selection: &PlanModel) -> bool {
    sent["model"] == selection.model.as_str() && !asks_for(sent, selection)
}

/// The calls whose results are new in a request. Claude Code sends the same ones when it
/// repeats the request, and a run's first request has none.
fn request_name(sent: &Value) -> Option<String> {
    let newest = sent["messages"]
        .as_array()?
        .iter()
        .rfind(|message| message["role"] != "system")?;
    let calls: Vec<&str> = newest["content"]
        .as_array()?
        .iter()
        .filter_map(|block| block["tool_use_id"].as_str())
        .collect();
    (!calls.is_empty()).then(|| calls.join(" "))
}

impl ClaudeCodeHost {
    /// Make `selection` the model of the run's later requests.
    pub(super) fn switch_model(
        &self,
        reference: &str,
        run_id: &str,
        selection: &PlanModel,
    ) -> Result<(), crate::runner::Refusal> {
        let away = |why: &str| crate::runner::Refusal::new("host_unavailable", why, None);
        let running = self
            .runner()
            .ok_or_else(|| away("the runner isn't attached"))?
            .admitted_run(reference)
            .map_err(|_| away("the session's running turn couldn't be read"))?;
        if running.is_none_or(|run| run.run_id != run_id) {
            // A turn can finish before the host hears about an offer or its withdrawal.
            // The next turn writes its own selection. Retrying the old withdrawal would
            // keep every later offer waiting for a turn that can never be active again.
            return Ok(());
        }
        let session = self
            .by_reference(reference)
            .ok_or_else(|| away("the chat isn't open in Claude Code"))?;
        let written = {
            let mut current = session.selection.lock().unwrap_or_else(|p| p.into_inner());
            let Some(kept) = current.as_mut() else {
                // The turn's process hasn't started yet, and starts on the run's model.
                return Ok(());
            };
            kept.model.clone_from(&selection.model);
            kept.effort.clone_from(&selection.variant);
            kept.clone()
        };
        process::write_run_selection(&session.folder, &written.file())
            .map_err(|error| away(&format!("the picked model couldn't be written: {error}")))
    }

    /// Whether the run takes a request, as Claude Code `sent` it, that doesn't carry what the
    /// selection file says now: Claude Code built it before the last change of its model.
    pub(super) async fn has_model_of(
        &self,
        runner: &Runner,
        reference: &str,
        sent: &Value,
    ) -> Result<bool, crate::runner::Refusal> {
        let Some(models) = runner.run_models(reference)? else {
            return Ok(false);
        };
        Ok(self.offers.any(reference, &models.run_id).await
            && models.candidates().any(|one| asks_for(sent, one)))
    }

    /// [`super::super::gateway::GatewaySessions::step_model`].
    pub(super) async fn step_model_of(
        &self,
        reference: &str,
        sent: &Value,
        headers: &HeaderMap,
    ) -> Result<StepModel, String> {
        let Some((runner, session)) = self.runner().zip(self.by_reference(reference)) else {
            return Ok(StepModel::Own);
        };
        let models = runner
            .run_models(reference)
            .map_err(|error| error.to_string())?;
        let changing = match &models {
            Some(models) => {
                models.changing()
                    || self.offers.any(reference, &models.run_id).await
                    || models
                        .current
                        .as_ref()
                        .is_some_and(|own| other_effort(sent, own))
            }
            None => false,
        };
        let Some(models) = models.filter(|_| changing) else {
            session.keep_shape(sent, headers);
            return Ok(StepModel::Own);
        };
        // The runner takes the model from the session's newest message on.
        self.sync(&session).await;
        let step = request_name(sent).unwrap_or_else(|| models.run_id.clone());
        let named = models
            .offered
            .as_ref()
            .filter(|offered| other_effort(sent, offered))
            .or_else(|| {
                models
                    .candidates()
                    .find(|selection| asks_for(sent, selection))
            });
        let request = runner
            .begin_model_request(
                reference,
                &models.run_id,
                &step,
                named,
                crate::runner::model_change::AnswerSign::Host,
            )
            .await
            .map_err(unavailable)?;
        match request {
            ModelRequest::Unchanged => {
                session.keep_shape(sent, headers);
                Ok(StepModel::Own)
            }
            ModelRequest::Provisional => Ok(StepModel::Trial(
                named
                    .filter(|named| !asks_for(sent, named))
                    .and_then(|named| session.shape_for(named, sent, headers)),
            )),
            ModelRequest::Superseded => {
                let shape = models
                    .current
                    .as_ref()
                    .and_then(|current| session.shape_for(current, sent, headers));
                shape
                    .map(StepModel::Instead)
                    .ok_or_else(|| "the run has no model for the request".into())
            }
        }
    }

    /// [`super::super::gateway::GatewaySessions::trial_refused`].
    pub(super) async fn trial_refused_of(
        &self,
        reference: &str,
        failure: RequestFailure,
        sent: &Value,
        headers: &HeaderMap,
    ) -> Option<Shape> {
        let session = self.by_reference(reference)?;
        match self
            .runner()?
            .model_request_failed(reference, failure)
            .await
        {
            Ok(Refused::Back(selection)) => session.shape_for(&selection, sent, headers),
            Ok(Refused::Stays) => None,
            Err(refusal) => {
                tracing::warn!(target: "claude_code", session = %reference, code = %refusal.code,
                    "a picked model that refused couldn't be taken back");
                None
            }
        }
    }
}

/// The efforts that the gateway stated, in the session's folder. A module that starts anew
/// repeats them, or the provider reads the whole conversation again.
const EFFORTS_FILE: &str = "stated-efforts.json";
/// The calls of older statements are long behind the compaction view's cut.
const EFFORTS_KEPT: usize = 64;

impl Session {
    pub(super) fn stated_efforts(&self) -> Vec<StatedEffort> {
        let mut efforts = self.efforts.lock().unwrap_or_else(|p| p.into_inner());
        efforts.get_or_insert_with(|| self.read_efforts()).clone()
    }

    pub(super) fn effort_stated(&self, change: EffortChange) {
        let mut efforts = self.efforts.lock().unwrap_or_else(|p| p.into_inner());
        let kept = efforts.get_or_insert_with(|| self.read_efforts());
        let (after, stated) = match change {
            EffortChange::Add(stated) => (stated.after.clone(), Some(stated)),
            EffortChange::Remove(after) => (after, None),
        };
        kept.retain(|one| one.after != after);
        kept.extend(stated);
        let old = kept.len().saturating_sub(EFFORTS_KEPT);
        kept.drain(..old);
        let path = self.folder.join(EFFORTS_FILE);
        let written = self.folder.join(format!("{EFFORTS_FILE}.new"));
        if let Err(error) = process::write_private(&written, json!(kept).to_string().as_bytes())
            .and_then(|()| std::fs::rename(&written, &path))
        {
            tracing::warn!(target: "claude_code", session = %self.reference, %error,
                "a changed effort couldn't be kept in the chat's folder; after a restart its next request isn't read from the provider's cache");
        }
    }

    fn read_efforts(&self) -> Vec<StatedEffort> {
        std::fs::read(self.folder.join(EFFORTS_FILE))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default()
    }

    fn keep_shape(&self, sent: &Value, headers: &HeaderMap) {
        let shape = Shape::of(sent, headers);
        *self.shape.lock().unwrap_or_else(|p| p.into_inner()) = shape;
    }

    /// How a request goes out on `selection` that Claude Code `sent` for another model.
    fn shape_for(&self, selection: &PlanModel, sent: &Value, headers: &HeaderMap) -> Option<Shape> {
        let kept = self.shape.lock().unwrap_or_else(|p| p.into_inner()).clone();
        kept.filter(|shape| {
            shape.model == selection.model
                && (selection.variant.is_none() || shape.effort == selection.variant)
        })
        .or_else(|| {
            Shape::from_request(
                sent,
                headers,
                &selection.model,
                selection.variant.as_deref(),
            )
        })
    }
}
