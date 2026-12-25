//! The tools and system text a run starts with.
//!
//! On the other hosts a run's first model request asks whether a waiting plan change applies
//! there. The agent reads its tool list when it takes the prompt, before it builds that
//! request, so here the question comes earlier: the runner foretells the request from what
//! it would render now, and decides by the same rules (`runner::plan_notes`).

use crate::runner::plan_notes::{Markers, RunStart};
use crate::runner::{Refusal, Runner};
use serde_json::Value;
use thalamus_harness::ledger::RunModel;

/// The surface the run about to start on `model` must use: with `install` when it holds a
/// change that goes in effect with this run, a plan change whose point the run's first
/// request reaches or a compatible new version of a tool. Asked once per run, before its
/// prompt goes to the agent.
pub(super) async fn surface(
    runner: &Runner,
    reference: &str,
    model: &RunModel,
) -> Result<Value, Refusal> {
    let route = format!("{}/{}", model.provider, model.model);
    // No note form: a request to Google has no place inside the chat for the plan owner's
    // words, so a waiting change is never told of there.
    let mut discover = runner
        .run_start_reconcile(reference, Some(&route), None, RunStart::Host)
        .await?;
    // Google finds a cached prefix by itself: the module places no cache markers.
    match runner
        .reconcile_on_predicted_render(reference, RunStart::Host, Markers::Lookback)
        .await
    {
        Ok(reached) => discover |= reached,
        // The change waits for another point.
        Err(refusal) => {
            tracing::debug!(target: "antigravity", session = %reference, code = %refusal.code,
                "a run's first request couldn't be foretold, so a waiting plan change stays waiting");
        }
    }
    if discover {
        if let Some(surface) = runner.discover_run_start_surface(reference).await? {
            return Ok(surface);
        }
    }
    runner.run_start_surface(reference).await
}

#[cfg(test)]
#[path = "run_start_tests.rs"]
mod tests;
