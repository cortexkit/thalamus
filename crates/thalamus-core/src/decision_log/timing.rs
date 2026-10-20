//! Request-scoped Magic Context (MC) transport wait, excluding encoding and answer validation.

use serde::Serialize;
use std::{
    cell::RefCell,
    future::Future,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Default, Serialize)]
pub struct StepTiming {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view_version: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub apply_cause: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub est_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimate_basis: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub counted_request_bytes: Option<u64>,
    pub total_us: u64,
    pub gateway_local_us: u64,
    pub mc_wait_us: u64,
    pub setup_wait_us: u64,
    pub setup_count: u64,
    pub compaction_step_wait_us: u64,
    pub compaction_step_count: u64,
    pub transform_hook_wait_us: u64,
    pub transform_hook_count: u64,
    pub transform_hook_pre_user_wait_us: u64,
    pub transform_hook_pre_user_count: u64,
    pub transform_hook_post_assistant_wait_us: u64,
    pub transform_hook_post_assistant_count: u64,
    pub transform_hook_post_tool_wait_us: u64,
    pub transform_hook_post_tool_count: u64,
    /// Declare, describe and frozen-view reads are MC waits too.
    pub other_mc_wait_us: u64,
    pub other_mc_count: u64,
    pub ride_wait_us: u64,
    pub ride_count: u64,
    pub view_get_wait_us: u64,
    pub view_get_count: u64,
    pub wait_view_wait_us: u64,
    pub wait_view_count: u64,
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
    waits: [Duration; 7],
    hook_waits: [Duration; 3],
    last_hook_kind: Option<usize>,
}

tokio::task_local! {
    static TIMING: RefCell<Accumulator>;
    static HOOK_KIND: &'static str;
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
                let mut hook_waits = state.hook_waits.map(|d| d.as_micros() as u64);
                let kind_count = state.row.transform_hook_pre_user_count
                    + state.row.transform_hook_post_assistant_count
                    + state.row.transform_hook_post_tool_count;
                if kind_count == state.row.transform_hook_count {
                    // Keep the per-kind buckets summing to the aggregate after microsecond rounding.
                    let rounding = waits[2] - hook_waits.iter().sum::<u64>();
                    if let Some(last_hook_kind) = state.last_hook_kind {
                        hook_waits[last_hook_kind] += rounding;
                    }
                }
                let row = &mut state.row;
                row.total_us = start.elapsed().as_micros() as u64;
                row.setup_wait_us = waits[0];
                row.compaction_step_wait_us = waits[1];
                row.transform_hook_wait_us = waits[2];
                row.transform_hook_pre_user_wait_us = hook_waits[0];
                row.transform_hook_post_assistant_wait_us = hook_waits[1];
                row.transform_hook_post_tool_wait_us = hook_waits[2];
                row.other_mc_wait_us = waits[3];
                row.ride_wait_us = waits[4];
                row.view_get_wait_us = waits[5];
                row.wait_view_wait_us = waits[6];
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

pub fn estimate(value: crate::RequestEstimate) {
    let _ = TIMING.try_with(|state| {
        let row = &mut state.borrow_mut().row;
        row.est_tokens = Some(value.tokens);
        row.estimate_basis = Some(value.basis.as_str().into());
        row.counted_request_bytes = Some(value.counted_bytes);
    });
}
pub fn view(version: u64, cause: &str) {
    let _ = TIMING.try_with(|state| {
        let row = &mut state.borrow_mut().row;
        row.view_version = Some(version);
        row.apply_cause = Some(cause.into());
    });
}
pub fn cause(cause: &str) {
    let _ = TIMING.try_with(|state| state.borrow_mut().row.apply_cause = Some(cause.into()));
}

/// Carry the hook's declared kind to the transport wait without changing the
/// existing aggregate hook timing.
pub async fn with_hook_kind<F: Future>(kind: &'static str, call: F) -> F::Output {
    HOOK_KIND.scope(kind, call).await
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
    hook_kind: Option<usize>,
}

pub fn wait(method: &str, first_step: bool) -> Wait {
    let kind = match method {
        "compaction.setup" => 0,
        "compaction.step" => 1,
        "transform.hook" => 2,
        "compaction.ride" => 4,
        "view.get" => 5,
        "compaction.wait_view" => 6,
        _ => 3,
    };
    let hook_kind = if kind == 2 {
        HOOK_KIND
            .try_with(|kind| match *kind {
                "pre_user" => Some(0),
                "post_assistant" => Some(1),
                "post_tool" => Some(2),
                _ => None,
            })
            .ok()
            .flatten()
    } else {
        None
    };
    let _ = TIMING.try_with(|state| {
        let mut state = state.borrow_mut();
        let row = &mut state.row;
        match kind {
            0 => row.setup_count += 1,
            1 => row.compaction_step_count += 1,
            2 => row.transform_hook_count += 1,
            4 => row.ride_count += 1,
            5 => row.view_get_count += 1,
            6 => row.wait_view_count += 1,
            _ => row.other_mc_count += 1,
        }
        if let Some(hook_kind) = hook_kind {
            match hook_kind {
                0 => row.transform_hook_pre_user_count += 1,
                1 => row.transform_hook_post_assistant_count += 1,
                2 => row.transform_hook_post_tool_count += 1,
                _ => unreachable!(),
            }
        }
        row.first_step_after_setup |= first_step;
    });
    Wait {
        start: Instant::now(),
        kind,
        hook_kind,
    }
}

impl Drop for Wait {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        let _ = TIMING.try_with(|s| {
            let mut state = s.borrow_mut();
            state.waits[self.kind] += elapsed;
            if let Some(hook_kind) = self.hook_kind {
                state.hook_waits[hook_kind] += elapsed;
                state.last_hook_kind = Some(hook_kind);
            }
        });
    }
}
