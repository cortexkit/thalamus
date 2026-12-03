//! Matching the OpenCode 2 and Pi `billing` reports of `primary` requests to the transcript
//! rows their replies became, so each `main` payer row names its row (`step_ref`).
//!
//! The module keeps, per session, a queue of the reports still waiting for their row (in
//! the runner store, `runner::store::payer_queue`). Refusal fallback reports with a host
//! request ID join by that ID. Without one, attempt 1 starts a new request and a higher
//! attempt retries the newest request. The send whose reply the host stored is `main`;
//! the other sends have no transcript row and keep their own usage.
//!
//! - An **OpenCode 2** assistant row takes the oldest group with a report that agrees
//!   with its normalized counts. A refused attempt can only take a reply that ended in
//!   an error. OpenCode stores the requested model, not necessarily the serving model.
//!   The reply can be an earlier send: a failed retry can leave the original refusal
//!   visible. When multiple sends agree, prefer the matching response id if known,
//!   otherwise the latest attempt. Older groups are leftovers: requests that never got
//!   a row (an abort, a cut stream), or a report that came after its row. An unmatched
//!   errored reply with counts can still take a late refusal report during the waiting
//!   window. An unresolved leftover group can shift later matches by one. When no group
//!   agrees, the oldest group's final report goes out without a `step_ref`. Only
//!   refused attempts retain usage then, since the transcript supplies
//!   the counts for other replies. A row with no counts (a failed or stopped step) can
//!   only take an eligible report from the queue's only group.
//!   OpenCode 2.2.3 (`core/src/session/usage.ts`) stores non-cached input and separates
//!   output from reasoning, clamping output at zero. Compare total input including
//!   cache reads and writes; check reported cache counts and reasoning individually.
//!   Output is checked when the row has no separate reasoning count or the report
//!   states whether it includes reasoning:
//!   included output is the row's output plus reasoning, or at most its reasoning when
//!   the row's output was clamped. Excluded output compares directly. Anthropic's
//!   iteration counts are already summed in the reported usage and the stored row.
//! - **Pi** stores the provider's `responseId`, so a report matches the row with the same
//!   `provider_response_id`, in whichever order the two arrive.
//! - **Leftovers** (and groups still waiting after [`super::WAIT_MS`] or when the session
//!   is done): a reported refusal with usage and no transcript match is a
//!   `resend_first_attempt` with its own usage. Other completed final reports are
//!   unmatched `main` rows, since their replies were likely stored where the module
//!   couldn't tie them. Other leftovers are `failed_before_row`, with their usage.
//!   A group is not counted as waiting too long while the run that made its request is
//!   under way: a reply that ends in a tool call
//!   is stored only when the call ends, which can be much later than the wait.
use super::report::{kinds, Report, Row};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One report waiting in a session's queue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Queued {
    /// Where the report arrived in the session's order.
    pub arrival: i64,
    /// The request group the report belongs to.
    pub group: i64,
    pub received_at_ms: u64,
    /// The payer row's `harness` and `session`: the session's, as it was when the report
    /// arrived.
    pub harness: String,
    pub session: String,
    pub report: Report,
}

/// A stored OpenCode 2 assistant row's counts (`tokens`), each 0 when the row doesn't
/// give it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RowCounts {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub reasoning: u64,
}

impl RowCounts {
    /// The counts of an OpenCode 2 message row (`tokens: {input, output, reasoning,
    /// cache: {read, write}}`).
    pub(crate) fn opencode2(row: &Value) -> Self {
        let tokens = &row["tokens"];
        let count = |value: &Value| value.as_u64().unwrap_or(0);
        Self {
            input: count(&tokens["input"]),
            output: count(&tokens["output"]),
            cache_read: count(&tokens["cache"]["read"]),
            cache_write: count(&tokens["cache"]["write"]),
            reasoning: count(&tokens["reasoning"]),
        }
    }

    pub(crate) fn is_zero(&self) -> bool {
        *self == Self::default()
    }
}

/// Whether `report` agrees with `row` in OpenCode's stored-count convention. A report
/// giving no counts can't vouch for any row, so a
/// cut request that reported nothing never takes the row of the request continuing it.
/// On a fallback the row holds the sum of the models' counts, and so does the report's
/// total.
pub(crate) fn agrees(report: &Report, row: &RowCounts) -> bool {
    let Some(total) = report.total().filter(|total| total.has_counts()) else {
        return false;
    };
    let same = |given: Option<u64>, stored: u64| given.is_none_or(|given| given == stored);
    // The input side is checked only when the report gives some input count; like any
    // other count, input the provider didn't report vouches for nothing either way.
    let reported_input =
        total.input.is_some() || total.cache_read.is_some() || total.cache_write_total().is_some();
    let input = u128::from(total.input.unwrap_or(0))
        + u128::from(total.cache_read.unwrap_or(0))
        + u128::from(total.cache_write_total().unwrap_or(0));
    let stored_input =
        u128::from(row.input) + u128::from(row.cache_read) + u128::from(row.cache_write);
    let output_agrees = match (total.output, total.reasoning_included_in_output) {
        (Some(output), None) if row.reasoning == 0 => output == row.output,
        (Some(output), Some(true)) if row.output == 0 && row.reasoning > 0 => {
            output <= row.reasoning
        }
        (Some(output), Some(true)) => {
            u128::from(output) == u128::from(row.output) + u128::from(row.reasoning)
        }
        (Some(output), Some(false)) => output == row.output,
        _ => true,
    };
    (!reported_input || input == stored_input)
        && output_agrees
        && same(total.cache_read, row.cache_read)
        && same(total.cache_write_total(), row.cache_write)
        && same(total.reasoning, row.reasoning)
}

/// `queued` as request groups, oldest first. Order keyed groups by attempt number and
/// leave unkeyed groups in arrival order.
pub(crate) fn groups(mut queued: Vec<Queued>) -> Vec<Vec<Queued>> {
    queued.sort_by_key(|item| (item.group, item.arrival));
    let mut groups: Vec<Vec<Queued>> = Vec::new();
    for item in queued {
        match groups.last_mut() {
            Some(group) if group[0].group == item.group => group.push(item),
            _ => groups.push(vec![item]),
        }
    }
    for group in &mut groups {
        if group
            .iter()
            .any(|item| item.report.fallback_host_request_id().is_some())
        {
            group.sort_by_key(|item| (item.report.attempt, item.arrival));
        }
    }
    groups
}

/// What a stored OpenCode 2 assistant row does to its session's queue.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    /// The queue holds nothing the row can take.
    Nothing,
    /// Report `report` in `group` is the matched `main` row. The older groups in
    /// `leftovers` go out as leftovers.
    Matched {
        group: i64,
        report: usize,
        agreeing: usize,
        leftovers: Vec<i64>,
    },
    /// No group agrees: the oldest, `group`, goes out unmatched.
    Mismatch { group: i64 },
}

/// The decision for an OpenCode 2 row holding `row`, against the session's `groups`
/// ([`groups`]).
pub(crate) fn on_row(
    groups: &[Vec<Queued>],
    row: &RowCounts,
    response_id: Option<&str>,
    reply_errored: bool,
) -> Decision {
    let Some(oldest) = groups.first() else {
        return Decision::Nothing;
    };
    let eligible = |item: &Queued| reply_errored || !item.report.is_refused_fallback();
    if row.is_zero() {
        // With no counts to compare, only a lone group can give the row a report.
        return match groups {
            [only] => {
                let Some(report) = only.iter().rposition(eligible) else {
                    return Decision::Nothing;
                };
                Decision::Matched {
                    group: only[0].group,
                    report,
                    agreeing: 0,
                    leftovers: Vec::new(),
                }
            }
            _ => Decision::Nothing,
        };
    }
    let found = groups.iter().enumerate().find_map(|(at, group)| {
        let mut agreeing = 0;
        let (report, _) = group
            .iter()
            .enumerate()
            .filter(|(_, item)| {
                let agrees = eligible(item) && agrees(&item.report, row);
                agreeing += usize::from(agrees);
                agrees
            })
            .max_by_key(|(_, item)| {
                (
                    response_id
                        .is_some_and(|id| item.report.provider_response_id.as_deref() == Some(id)),
                    item.report.attempt,
                    item.arrival,
                )
            })?;
        Some((at, report, agreeing))
    });
    match found {
        Some((at, report, agreeing)) => Decision::Matched {
            group: groups[at][0].group,
            report,
            agreeing,
            leftovers: groups[..at].iter().map(|group| group[0].group).collect(),
        },
        None => Decision::Mismatch {
            group: oldest[0].group,
        },
    }
}

/// How a group's final report goes out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum End<'a> {
    /// Matched to the row `step_ref` names.
    Matched(&'a str),
    /// Its row is stored but couldn't be told apart: `main` with no `step_ref`.
    Unmatched,
    /// Never matched to a row: the leftover rule in this module's docs.
    Leftover,
}

/// The payer rows of `group` in group order, its report at `selected` ending as `end`.
/// Every other report is a send of the same request with no transcript row of its own.
pub(crate) fn group_rows(group: &[Queued], selected: usize, end: End<'_>) -> Vec<Row> {
    group
        .iter()
        .enumerate()
        .map(|(at, item)| {
            let (report, harness, session) = (&item.report, &item.harness, &item.session);
            if at != selected {
                return Row::row_less(report, harness, session, kinds::RESEND_FIRST_ATTEMPT);
            }
            match end {
                End::Matched(step_ref) => {
                    Row::main(report, harness, session, Some(step_ref.to_owned()))
                }
                // If no transcript can be tied to the refusal, its payer row is the
                // only place to keep the refused send's counts.
                End::Unmatched | End::Leftover if report.is_refused_fallback() => {
                    Row::row_less(report, harness, session, kinds::RESEND_FIRST_ATTEMPT)
                }
                End::Unmatched => Row::main(report, harness, session, None),
                End::Leftover if report.completed() => Row::main(report, harness, session, None),
                End::Leftover => Row::row_less(report, harness, session, kinds::FAILED_BEFORE_ROW),
            }
        })
        .collect()
}
