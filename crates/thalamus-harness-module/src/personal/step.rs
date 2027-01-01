//! The answers about one model request of a chat in a person's own app.
//!
//! The app never waits for long and never stops because of us: every refusal here leaves the
//! request to the plugin, which goes on with the last view it has, or as the app built it.
use super::{
    intake,
    live::{blocking, Live, Store},
    scopes::unavailable,
    Apps,
};
use crate::{
    management::OpenModel,
    neutral::plan::HostPlan,
    opencode2::short_answer,
    runner::{step_asks::Asks, steps, Refusal, Runner},
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

/// What an answer needs for its way back to the app.
const WAY_BACK: Duration = Duration::from_millis(300);
/// The longest that any request waits, whatever its plugin says.
const LONGEST: Duration = Duration::from_secs(25);
/// How long a report's message is looked for. Nobody waits for it.
const REPORTED: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
struct Step {
    request: Option<String>,
    wait_ms: u64,
    at_ms: Option<u64>,
    provider: Option<String>,
    model: Option<String>,
    variant: Option<String>,
    newest: Option<String>,
    context: Option<u64>,
    output: Option<u64>,
    /// OpenCode compacts the chat by itself when it gets full.
    #[serde(default)]
    compacts: bool,
    /// The same in Pi, which says at how many tokens.
    compacts_at: Option<u64>,
    #[serde(default)]
    held: Value,
}

/// A chat for as long as one exchange about it.
#[derive(Clone)]
pub(super) struct Asked {
    pub(super) runner: Arc<Runner>,
    pub(super) db: Arc<cortexkit_store::SqliteStore>,
    pub(super) reference: String,
    pub(super) live: Arc<Live>,
}

/// The limits that Magic Context plans with, for a model of `context` and `output` tokens, so
/// that its summaries come before the app compacts the chat by itself at `compacts_at`.
fn before_the_app(
    context: u64,
    output: Option<u64>,
    compacts_at: Option<u64>,
) -> (u64, Option<u64>) {
    let (Some(limit), Some(at)) = (output, compacts_at.filter(|at| *at > 0)) else {
        return (context, output);
    };
    // The runner reserves the output, but at most half of the model's window.
    if context.saturating_sub(limit.min(context / 2)) <= at {
        return (context, output);
    }
    let output = limit.min(at);
    (at + output, Some(output))
}

fn late() -> Refusal {
    Refusal::new(
        "personal_step_late",
        "CortexKit needs longer than the app waits.",
        None,
    )
}

fn failed(what: &'static str) -> impl Fn(crate::Error) -> Refusal {
    move |error| {
        tracing::warn!(target: "personal", %error, "{what}");
        unavailable()
    }
}

impl Asked {
    pub(super) async fn answer(self, path: &str, body: Value) -> Result<Value, Refusal> {
        match path {
            "/own/step" => {
                let step: Step =
                    serde_json::from_value(body).map_err(|_| Refusal::invalid("body"))?;
                self.step(step).await
            }
            "/own/step/rendered" => Ok(self.rendered(&body)),
            "/own/step/render_failed" => self
                .runner
                .render_failed_answer(&self.reference, &body)
                .await
                .map_err(|_| unavailable()),
            "/own/rows" => self.rows(&body).await,
            "/own/marker" => self.marker(body["asked"] == true).await,
            _ => Err(Refusal::new(
                "invalid_request",
                "CortexKit does not know that operation.",
                None,
            )),
        }
    }

    /// The work goes on when the app stops waiting: what Magic Context prepared meanwhile then
    /// stands ready for the next request.
    async fn step(self, step: Step) -> Result<Value, Refusal> {
        let waits = Duration::from_millis(step.wait_ms)
            .min(LONGEST)
            .saturating_sub(WAY_BACK);
        let deadline = Instant::now() + waits;
        let work = tokio::spawn(async move {
            let _turn = self.live.turn.lock().await;
            Box::pin(self.plan(step, deadline)).await
        });
        match tokio::time::timeout_at(deadline, work).await {
            Ok(Ok(answer)) => answer,
            Ok(Err(error)) => Err(failed("a personal chat's request failed")(error.into())),
            Err(_) => Err(late()),
        }
    }

    async fn plan(&self, step: Step, deadline: Instant) -> Result<Value, Refusal> {
        let (runner, reference) = (&self.runner, self.reference.as_str());
        let there = intake::bring_in(
            runner,
            &self.db,
            reference,
            &self.live,
            step.newest.as_deref(),
            deadline,
        )
        .await
        .map_err(failed("a personal chat's messages couldn't be read"))?;
        if !there {
            return Err(late());
        }
        if let (Some(provider), Some(model)) = (step.provider.clone(), step.model.clone()) {
            let model = OpenModel {
                provider,
                id: model,
            };
            if let Some(context) = step.context.filter(|context| *context > 0) {
                let (context, output) = before_the_app(context, step.output, step.compacts_at);
                self.live.note_limits(&model, context, output);
            }
            runner
                .personal_model(reference, model, step.variant.clone())
                .await?;
        }
        let compacts = step.compacts || step.compacts_at.is_some();
        // Pi can't say at how many tokens it compacts for a model whose size it doesn't know.
        if compacts || step.context.is_some() {
            self.live.note_compacts(compacts);
        }
        let session = runner.session(reference)?.ok_or_else(unavailable)?;
        let guidance = session.launch.bootstrap.system.clone();
        let apps_own = |front: Vec<Value>| {
            let mut answer = json!({"history": "app", "guidance": guidance});
            if !front.is_empty() {
                answer["head"] = json!(front);
            }
            answer
        };
        if session.compaction.is_none() {
            return Ok(apps_own(Vec::new()));
        }
        let fork_checked = intake::fork::verify(runner, &self.db, reference, &self.live)
            .await
            .map_err(failed("a personal chat's fork could not be checked"))?;
        if self.live.side.load(std::sync::atomic::Ordering::Relaxed)
            && intake::fork::first_side_request(&self.db, &session.session, step.request.as_deref())
                .map_err(failed(
                    "a personal side thread's request could not be recorded",
                ))?
        {
            return Ok(apps_own(Vec::new()));
        }
        if !fork_checked {
            return Ok(apps_own(Vec::new()));
        }
        if let Some(front) = runner.personal_front(reference).await? {
            return Ok(apps_own(front));
        }
        let system = guidance.as_deref().unwrap_or_default();
        // Only what CortexKit adds to the request. The app's own part shows in the usage of its
        // replies.
        let tools = json!([]);
        let digest =
            crate::runner::store::transcript::digest(&json!({"system": system, "tools": tools}));
        let planned = runner
            .compaction_step(reference, &digest, Some((system, &tools)), step.at_ms, None)
            .await;
        let waits = runner.take_step_waits(reference);
        let planned = match planned {
            Ok(Some(planned)) => planned,
            Ok(None) => return Ok(apps_own(Vec::new())),
            // Nothing stands for the older messages yet, so the app's request is complete.
            Err(refusal) if !runner.personal_view(reference)? => {
                tracing::info!(target: "personal", session = %reference, code = %refusal.code,
                    reason = %refusal.message, "the app keeps the chat's history for now");
                // This request may have been the first to hear that the person wants it so.
                let front = runner.personal_front(reference).await?;
                return Ok(apps_own(front.unwrap_or_default()));
            }
            Err(refusal) if refusal.code == steps::RECOVERING => return Err(unavailable()),
            Err(refusal) => return Err(refusal),
        };
        let generation = session.baseline.applied_generation;
        let mut answer = json!({
            "history": "view",
            "guidance": guidance,
            "generation": generation,
            "view_version": planned.view_version,
            "render_epoch": planned.render_epoch,
        });
        self.join(&mut answer, &planned.plan, &step)?;
        runner.request_handed(reference, generation);
        let asks = Asks::of(planned.rode, false)
            .set_up(waits.setup_ms.is_some())
            .act(true);
        answer["asks"] = serde_json::to_value(asks).map_err(|_| unavailable())?;
        Ok(answer)
    }

    /// Puts into `answer` only the plan of the appended messages when the app still holds the
    /// request before this one, else the whole plan.
    fn join(&self, answer: &mut Value, plan: &HostPlan, step: &Step) -> Result<(), Refusal> {
        let held = short_answer::plan_and_notes(
            &self.runner,
            &self.reference,
            answer,
            Some(&step.held).filter(|held| held.is_object()),
            Some(plan),
            step.model.as_deref(),
            matches!(self.live.store, Store::OpenCode(_)),
        )
        .map_err(|_| unavailable())?;
        if let Some(held) = held {
            short_answer::answer(answer, held);
        }
        Ok(())
    }

    /// What the app writes instead of a summary of its own. `asked` says that the runner
    /// wanted it; Pi's plugin then takes only an answer for the marker that it was told of.
    async fn marker(&self, asked: bool) -> Result<Value, Refusal> {
        let wanted = asked.then(|| self.live.wanted_marker()).flatten();
        let marker = self.runner.personal_marker(&self.reference, asked).await?;
        Ok(marker.map_or_else(
            || json!({}),
            |mut marker| {
                // A fork copies the marker, and only the app's own id tells whose it is.
                marker["checkpoint"]["session"] = json!(self.live.store.chat_id());
                if let Some(wanted) = wanted {
                    marker["id"] = json!(wanted);
                }
                marker
            },
        ))
    }

    /// A request has gone. The answer names the marker that the app should write, if one is
    /// wanted, and the chat's messages are brought in behind it.
    fn rendered(self, body: &Value) -> Value {
        crate::logging::own_step(&self.reference, body);
        if body["asked"]["must"].is_null() && !body["request"].is_string() {
            self.runner.request_unasked(&self.reference, crate::now().0);
        }
        let marker = self.live.marker_to_name();
        self.look(body["newest"].as_str().map(str::to_owned));
        marker.map_or_else(|| json!({}), |marker| json!({"marker": marker}))
    }

    /// Brings in the chat's messages, without anybody waiting for it.
    pub(super) fn look(self, newest: Option<String>) {
        tokio::spawn(async move {
            let _turn = self.live.turn.lock().await;
            let deadline = Instant::now() + REPORTED;
            if let Err(error) = intake::bring_in(
                &self.runner,
                &self.db,
                &self.reference,
                &self.live,
                newest.as_deref(),
                deadline,
            )
            .await
            {
                tracing::warn!(target: "personal", session = %self.reference, %error,
                    "a personal chat's messages couldn't be read; the next request tries again");
            }
        });
    }

    /// The messages between the view's cut and OpenCode's marker, which it no longer hands to
    /// its plugin, exactly as it stored them. Pi's plugin has the whole chat.
    async fn rows(&self, body: &Value) -> Result<Value, Refusal> {
        let Store::OpenCode(chat) = &self.live.store else {
            return Err(Refusal::invalid("path"));
        };
        let marker = body["marker"]
            .as_str()
            .ok_or_else(|| Refusal::invalid("marker"))?;
        let page = body.get("page");
        let from = usize::try_from(body["page"]["from"].as_u64().unwrap_or(0))
            .map_err(|_| Refusal::invalid("from"))?;
        let set = body["page"]["set"].as_str().map(str::to_owned);
        let view = self.runner.personal_kept_view(&self.reference)?;
        let (cut, stamp) = view.clone();
        let marker = marker.to_owned();
        let found = blocking(chat, move |chat| {
            let key = json!([marker, stamp]).to_string();
            chat.kept_page(&marker, cut.as_deref(), &key, from, set.as_deref())
        })
        .await
        .map_err(|error| {
            failed("older messages of a personal chat couldn't be read")(error.into())
        })?;
        let Some(found) = found.filter(|_| {
            self.runner
                .personal_kept_view(&self.reference)
                .is_ok_and(|now| now == view)
        }) else {
            return if page.is_some() && (from > 0 || body["page"]["set"].is_string()) {
                Ok(json!({"refused": "rows_changed"}))
            } else {
                Err(unavailable())
            };
        };
        let mut answer = json!({"row_texts": found.texts});
        if page.is_some() {
            answer["set"] = json!(found.set);
            if let Some(next) = found.next {
                answer["next"] = json!(next);
            }
        } else if found.next.is_some() {
            return Err(unavailable());
        }
        Ok(answer)
    }
}

impl Apps {
    /// The chat `session` of the app, with its messages at hand.
    pub(super) fn asked(
        &self,
        session: &str,
        reference: String,
        open: impl FnOnce() -> Result<Live, crate::Error>,
    ) -> Result<Asked, Refusal> {
        let live = self
            .person
            .opened(session, open)
            .map_err(failed("a personal chat's store couldn't be opened"))?;
        Ok(Asked {
            runner: self.runner.clone(),
            db: self.db().clone(),
            reference,
            live,
        })
    }
}

#[cfg(test)]
mod tests;
