//! Pure liveness reconciliation. Adapters measure how long a host can stop reporting
//! before it is considered lapsed, and how long it may remain lapsed before it is gone.
use crate::contract::{FactSource, Quality};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Liveness {
    /// A turn is running.
    Active,
    /// The host is up without a running turn.
    Idle,
    /// The reporting window elapsed; the host may return.
    Lapsed,
    /// The host exited or exceeded its lapse limit; this session handle cannot recover.
    Gone,
}
/// Hosts cannot report lapsed: only the module's measured reporting window can set it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportedLiveness {
    Active,
    Idle,
    Gone,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LivenessSource {
    Report { source: FactSource },
    ModuleWindow,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LivenessFact {
    pub state: Liveness,
    pub source: LivenessSource,
    /// The adapter measures how reliably this source reflects actual host activity.
    /// Hook and wire sources can both receive strong authority; neither outranks the other.
    pub authority: Quality,
    /// Assigned by the harness module at ingest, increasing across all sources for one
    /// session handle. Resuming a gone host creates a new handle and a new sequence domain.
    pub sequence: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LivenessUpdate {
    Report {
        state: ReportedLiveness,
        source: FactSource,
        authority: Quality,
        sequence: u64,
    },
    WindowElapsed {
        sequence: u64,
    },
    LapseLimitElapsed {
        sequence: u64,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeDecision {
    Replaced,
    Stale,
    Weaker,
    Gone,
    NotLapsed,
}

/// A sequence less than or equal to the stored sequence is stale and cannot replace it.
/// A fresh report replaces only a report of equal or lower measured authority.
/// A fresh report of any authority recovers lapsed. Gone is absorbing: resume needs a new handle.
/// Window updates retain the last report's authority and are not host reports.
pub fn merge_liveness(
    current: Option<LivenessFact>,
    update: LivenessUpdate,
) -> (Option<LivenessFact>, MergeDecision) {
    let (sequence, report) = match update {
        LivenessUpdate::Report {
            state,
            source,
            authority,
            sequence,
        } => {
            let state = match state {
                ReportedLiveness::Active => Liveness::Active,
                ReportedLiveness::Idle => Liveness::Idle,
                ReportedLiveness::Gone => Liveness::Gone,
            };
            (
                sequence,
                Some(LivenessFact {
                    state,
                    source: LivenessSource::Report { source },
                    authority,
                    sequence,
                }),
            )
        }
        LivenessUpdate::WindowElapsed { sequence }
        | LivenessUpdate::LapseLimitElapsed { sequence } => (sequence, None),
    };
    if let Some(old) = current {
        if sequence <= old.sequence {
            return (current, MergeDecision::Stale);
        }
        if old.state == Liveness::Gone {
            return (current, MergeDecision::Gone);
        }
        if let Some(new) = report {
            if old.state != Liveness::Lapsed && new.authority < old.authority {
                return (current, MergeDecision::Weaker);
            }
        }
    }
    if let Some(new) = report {
        return (Some(new), MergeDecision::Replaced);
    }
    if matches!(update, LivenessUpdate::LapseLimitElapsed { .. })
        && !matches!(
            current,
            Some(LivenessFact {
                state: Liveness::Lapsed,
                ..
            })
        )
    {
        return (current, MergeDecision::NotLapsed);
    }
    (
        Some(LivenessFact {
            state: if matches!(update, LivenessUpdate::WindowElapsed { .. }) {
                Liveness::Lapsed
            } else {
                Liveness::Gone
            },
            source: LivenessSource::ModuleWindow,
            authority: current.map_or(Quality::None, |old| old.authority),
            sequence,
        }),
        MergeDecision::Replaced,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn report(
        state: ReportedLiveness,
        source: FactSource,
        authority: Quality,
        sequence: u64,
    ) -> LivenessUpdate {
        LivenessUpdate::Report {
            state,
            source,
            authority,
            sequence,
        }
    }
    #[test]
    fn stale_reports_are_dropped_even_when_stronger() {
        let (current, _) = merge_liveness(
            None,
            report(
                ReportedLiveness::Idle,
                FactSource::Heuristic,
                Quality::Weak,
                4,
            ),
        );
        for sequence in [3, 4] {
            assert_eq!(
                merge_liveness(
                    current,
                    report(
                        ReportedLiveness::Active,
                        FactSource::Protocol,
                        Quality::Strong,
                        sequence
                    )
                ),
                (current, MergeDecision::Stale)
            );
        }
    }
    #[test]
    fn measured_authority_not_source_kind_decides_replacement() {
        let (current, _) = merge_liveness(
            None,
            report(
                ReportedLiveness::Active,
                FactSource::Wire,
                Quality::Strong,
                1,
            ),
        );
        assert_eq!(
            merge_liveness(
                current,
                report(
                    ReportedLiveness::Idle,
                    FactSource::Protocol,
                    Quality::Weak,
                    2
                )
            ),
            (current, MergeDecision::Weaker)
        );
        let (idle, decision) = merge_liveness(
            current,
            report(ReportedLiveness::Idle, FactSource::Hook, Quality::Strong, 3),
        );
        assert_eq!(decision, MergeDecision::Replaced);
        assert_eq!(idle.unwrap().state, Liveness::Idle);
        let (weak, _) = merge_liveness(
            None,
            report(ReportedLiveness::Active, FactSource::Hook, Quality::Weak, 1),
        );
        assert_eq!(
            merge_liveness(
                weak,
                report(ReportedLiveness::Idle, FactSource::Wire, Quality::Weak, 2)
            )
            .0
            .unwrap()
            .state,
            Liveness::Idle
        );
        assert_eq!(
            merge_liveness(
                weak,
                report(ReportedLiveness::Idle, FactSource::Wire, Quality::Strong, 3)
            )
            .0
            .unwrap()
            .authority,
            Quality::Strong
        );
    }
    #[test]
    fn module_window_lapses_and_any_fresh_report_recovers() {
        let (current, _) = merge_liveness(
            None,
            report(
                ReportedLiveness::Active,
                FactSource::Wire,
                Quality::Strong,
                1,
            ),
        );
        let (lapsed, _) = merge_liveness(current, LivenessUpdate::WindowElapsed { sequence: 2 });
        assert_eq!(lapsed.unwrap().state, Liveness::Lapsed);
        assert_eq!(lapsed.unwrap().source, LivenessSource::ModuleWindow);
        assert_eq!(
            merge_liveness(
                lapsed,
                report(
                    ReportedLiveness::Idle,
                    FactSource::Heuristic,
                    Quality::None,
                    2
                )
            ),
            (lapsed, MergeDecision::Stale)
        );
        assert_eq!(
            merge_liveness(
                lapsed,
                report(
                    ReportedLiveness::Idle,
                    FactSource::Heuristic,
                    Quality::None,
                    3
                )
            )
            .0
            .unwrap()
            .state,
            Liveness::Idle
        );
    }
    #[test]
    fn gone_is_absorbing_for_both_exit_and_lapse_limit() {
        let (current, _) = merge_liveness(
            None,
            report(
                ReportedLiveness::Idle,
                FactSource::Protocol,
                Quality::Weak,
                1,
            ),
        );
        assert_eq!(
            merge_liveness(current, LivenessUpdate::LapseLimitElapsed { sequence: 2 }),
            (current, MergeDecision::NotLapsed)
        );
        let (lapsed, _) = merge_liveness(current, LivenessUpdate::WindowElapsed { sequence: 2 });
        for gone in [
            merge_liveness(lapsed, LivenessUpdate::LapseLimitElapsed { sequence: 3 }).0,
            merge_liveness(
                current,
                report(
                    ReportedLiveness::Gone,
                    FactSource::Protocol,
                    Quality::Weak,
                    3,
                ),
            )
            .0,
        ] {
            assert_eq!(gone.unwrap().state, Liveness::Gone);
            assert_eq!(
                merge_liveness(
                    gone,
                    report(
                        ReportedLiveness::Active,
                        FactSource::Wire,
                        Quality::Strong,
                        4
                    )
                ),
                (gone, MergeDecision::Gone)
            );
        }
    }
}
