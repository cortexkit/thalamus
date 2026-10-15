//! Request-scoped Magic Context (MC) transport wait, excluding encoding and answer validation.

use serde::Serialize;
use std::{
    cell::RefCell,
    future::Future,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Default, Serialize)]
pub struct StepTiming {
    pub total_us: u64,
    pub gateway_local_us: u64,
    pub mc_wait_us: u64,
    pub setup_wait_us: u64,
    pub setup_count: u64,
    pub compaction_step_wait_us: u64,
    pub compaction_step_count: u64,
    pub transform_hook_wait_us: u64,
    pub transform_hook_count: u64,
    /// Declare, describe and frozen-view reads are MC waits too.
    pub other_mc_wait_us: u64,
    pub other_mc_count: u64,
    pub first_step_after_setup: bool,
    /// Cache-rebuild reason (for example `expired_cache`) sent on the last
    /// `compaction.step` request; absent when that request did not signal a rebuild.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix_rebuilding: Option<String>,
    /// Last `compaction.step` response's serialized `answer` value, such as `noop`
    /// or `compaction_message`, including answers that later fail validation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mc_step_answer: Option<String>,
}

#[derive(Default)]
struct Accumulator {
    active: bool,
    row: StepTiming,
    waits: [Duration; 4],
}

tokio::task_local! {
    static TIMING: RefCell<Accumulator>;
}

/// Scope exactly one plan future, including early refusals. Task-local state is
/// removed on completion or cancellation and is never shared by concurrent plans.
pub async fn capture<F: Future>(plan: F) -> (F::Output, Option<StepTiming>) {
    TIMING
        .scope(RefCell::new(Accumulator::default()), async {
            let start = Instant::now();
            let output = plan.await;
            let timing = TIMING.with(|state| {
                let mut state = state.borrow_mut();
                if !state.active {
                    return None;
                }
                let waits = state.waits.map(|d| d.as_micros() as u64);
                let row = &mut state.row;
                row.total_us = start.elapsed().as_micros() as u64;
                row.setup_wait_us = waits[0];
                row.compaction_step_wait_us = waits[1];
                row.transform_hook_wait_us = waits[2];
                row.other_mc_wait_us = waits[3];
                row.mc_wait_us = waits.iter().sum();
                row.gateway_local_us = row.total_us.saturating_sub(row.mc_wait_us);
                Some(row.clone())
            });
            (output, timing)
        })
        .await
}

pub fn activate() {
    let _ = TIMING.try_with(|s| s.borrow_mut().active = true);
}

/// Record only the actual status page sent to MC. A new page clears the previous
/// answer so a failed final page cannot be reported as having answered successfully.
pub fn step_sent(prefix_rebuilding: Option<&str>) {
    let _ = TIMING.try_with(|state| {
        let row = &mut state.borrow_mut().row;
        row.prefix_rebuilding = prefix_rebuilding.map(str::to_owned);
        row.mc_step_answer = None;
    });
}

pub fn step_answered(answer: &str) {
    let _ = TIMING.try_with(|state| {
        state.borrow_mut().row.mc_step_answer = Some(answer.to_owned());
    });
}

pub struct Wait {
    start: Instant,
    kind: usize,
}

pub fn wait(method: &str, first_step: bool) -> Wait {
    let kind = match method {
        "compaction.setup" => 0,
        "compaction.step" => 1,
        "transform.hook" => 2,
        _ => 3,
    };
    let _ = TIMING.try_with(|state| {
        let row = &mut state.borrow_mut().row;
        match kind {
            0 => row.setup_count += 1,
            1 => row.compaction_step_count += 1,
            2 => row.transform_hook_count += 1,
            _ => row.other_mc_count += 1,
        }
        row.first_step_after_setup |= first_step;
    });
    Wait {
        start: Instant::now(),
        kind,
    }
}

impl Drop for Wait {
    fn drop(&mut self) {
        let _ = TIMING.try_with(|s| s.borrow_mut().waits[self.kind] += self.start.elapsed());
    }
}
