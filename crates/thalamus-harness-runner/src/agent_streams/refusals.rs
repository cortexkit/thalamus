//! Refusal handling for Engram's session-door methods. The stream and retention tables
//! classify codes by method. Engram uses `unavailable` when a code is not listed for that
//! method; this client likewise retries an unlisted code.

/// What the producer does after a refusal, as Engram's table says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// The unchanged request may succeed once the stated condition clears.
    Retry,
    /// Stop this request or writer as directed; never retry it unchanged.
    Stop,
    /// Retention is switched off on this cloud: the call is a no-op.
    NoOp,
}

const ADMIT: &str = "session.admit";
const COVER: &str = "session.cover";
const READ: &str = "session.read";
const OFFSETS: &str = "session.offsets";
const OFFSETS_WATCH: &str = "session.offsets_watch";
const CHECKPOINT: &str = "session.checkpoint";
const TRIM: &str = "session.trim";
const RELEASE: &str = "cut.release";
const DIGEST: &str = "session.digest";
const DISCARD: &str = "session.discard";
const STREAM_METHODS: &[&str] = &[ADMIT, COVER, READ, OFFSETS, OFFSETS_WATCH];

pub(super) const RESTORE_RECOVERY_PENDING: &str = "restore_recovery_pending";
/// Engram may need an operator to finish its restore before it can read or update backups.
pub(super) const RESTORE_RETRY_MS: u64 = 300_000;

/// A stop that says that another computer has the stream. For a chat that goes on here it can end
/// by itself: a lease runs out, and an interrupted takeover is undone.
pub(super) fn held_elsewhere(code: &str) -> bool {
    matches!(code, "lease_held_elsewhere" | "container_handed_off")
}
/// How long a stream stays stopped by [`held_elsewhere`] before Engram is asked again.
pub(super) const HELD_ELSEWHERE_RETRY: std::time::Duration = std::time::Duration::from_secs(300);

/// One row of Engram's table: a code, the methods that can return it, and what to do.
pub struct Row {
    pub code: &'static str,
    pub methods: &'static [&'static str],
    pub next: Next,
}

/// Engram's `STREAM_REFUSALS`.
pub(super) fn ownership_stop(code: &str) -> bool {
    matches!(code, "cut_pending_handoff" | "container_handed_off")
}

pub const STREAM_REFUSALS: &[Row] = &[
    Row {
        code: "invalid_request",
        methods: STREAM_METHODS,
        next: Next::Stop,
    },
    Row {
        code: "caller_forbidden",
        methods: STREAM_METHODS,
        next: Next::Stop,
    },
    Row {
        code: "stream_label_too_long",
        methods: STREAM_METHODS,
        next: Next::Stop,
    },
    Row {
        code: "unavailable",
        methods: STREAM_METHODS,
        next: Next::Retry,
    },
    // Engram's shared rows: any door call made while a store restore is being recovered.
    Row {
        code: "busy",
        methods: STREAM_METHODS,
        next: Next::Retry,
    },
    Row {
        code: RESTORE_RECOVERY_PENDING,
        methods: STREAM_METHODS,
        next: Next::Retry,
    },
    Row {
        code: "record_too_large",
        methods: &[ADMIT, READ],
        next: Next::Stop,
    },
    Row {
        code: "response_too_large",
        methods: STREAM_METHODS,
        next: Next::Stop,
    },
    Row {
        code: "offset_mismatch",
        methods: &[ADMIT],
        next: Next::Stop,
    },
    Row {
        code: "lease_acquiring",
        methods: &[ADMIT],
        next: Next::Retry,
    },
    Row {
        code: "lease_unavailable",
        methods: &[ADMIT, COVER, READ],
        next: Next::Retry,
    },
    Row {
        code: "lease_held_elsewhere",
        methods: &[ADMIT],
        next: Next::Stop,
    },
    Row {
        code: "lease_not_writable",
        methods: &[ADMIT],
        next: Next::Stop,
    },
    Row {
        code: "container_handed_off",
        methods: &[ADMIT, OFFSETS_WATCH],
        next: Next::Stop,
    },
    Row {
        code: "cut_pending_handoff",
        methods: &[ADMIT],
        next: Next::Stop,
    },
    Row {
        code: "offset_out_of_range",
        methods: &[READ],
        next: Next::Stop,
    },
    Row {
        code: "below_floor",
        methods: &[READ],
        next: Next::Stop,
    },
    Row {
        code: "cut_not_published",
        methods: &[READ],
        next: Next::Retry,
    },
    Row {
        code: "cut_import_pending",
        methods: &[READ],
        next: Next::Retry,
    },
    Row {
        code: "cut_takeover_closed",
        methods: &[READ],
        next: Next::Stop,
    },
    Row {
        code: "cut_range_not_local",
        methods: &[READ],
        next: Next::Stop,
    },
    Row {
        code: "verify_failed",
        methods: &[READ],
        next: Next::Stop,
    },
    Row {
        code: "cut_item_missing",
        methods: &[READ],
        next: Next::Stop,
    },
];

/// Engram's `RETENTION_REFUSALS`.
pub const RETENTION_REFUSALS: &[Row] = &[
    Row {
        code: "invalid_request",
        methods: &[CHECKPOINT, TRIM, RELEASE, DIGEST, DISCARD],
        next: Next::Stop,
    },
    Row {
        code: "caller_forbidden",
        methods: &[CHECKPOINT, TRIM, RELEASE, DIGEST, DISCARD],
        next: Next::Stop,
    },
    Row {
        code: "stream_label_too_long",
        methods: &[CHECKPOINT, TRIM, DIGEST, DISCARD],
        next: Next::Stop,
    },
    Row {
        code: "unavailable",
        methods: &[CHECKPOINT, TRIM, RELEASE, DIGEST, DISCARD],
        next: Next::Retry,
    },
    // Engram's shared rows: any door call made while a store restore is being recovered.
    Row {
        code: "busy",
        methods: &[CHECKPOINT, TRIM, RELEASE, DIGEST, DISCARD],
        next: Next::Retry,
    },
    Row {
        code: RESTORE_RECOVERY_PENDING,
        methods: &[CHECKPOINT, TRIM, RELEASE, DIGEST, DISCARD],
        next: Next::Retry,
    },
    Row {
        code: "cloud_backup_off",
        methods: &[CHECKPOINT, TRIM],
        next: Next::NoOp,
    },
    Row {
        code: "offset_out_of_range",
        methods: &[DIGEST],
        next: Next::Stop,
    },
    Row {
        code: "below_floor",
        methods: &[DIGEST],
        next: Next::Stop,
    },
    Row {
        code: "digest_unindexed",
        methods: &[DIGEST],
        next: Next::Stop,
    },
    Row {
        code: "plane_version_unsupported",
        methods: &[CHECKPOINT, TRIM, RELEASE],
        next: Next::NoOp,
    },
    Row {
        code: "checkpoint_invalid_offsets",
        methods: &[CHECKPOINT],
        next: Next::Stop,
    },
    Row {
        code: "checkpoint_unindexed",
        methods: &[CHECKPOINT],
        next: Next::Stop,
    },
    Row {
        code: "trim_checkpoint_unknown",
        methods: &[TRIM],
        next: Next::Stop,
    },
    Row {
        code: "trim_cut_reserved",
        methods: &[TRIM, DISCARD],
        next: Next::Retry,
    },
    Row {
        code: "lease_acquiring",
        methods: &[DISCARD],
        next: Next::Retry,
    },
    Row {
        code: "trim_checkpoint_uncovered",
        methods: &[TRIM],
        next: Next::Retry,
    },
    Row {
        code: "cut_pending_handoff",
        methods: &[TRIM],
        next: Next::Retry,
    },
    Row {
        code: "container_handed_off",
        methods: &[TRIM],
        next: Next::Stop,
    },
    Row {
        code: "lease_not_active",
        methods: &[TRIM, RELEASE],
        next: Next::Retry,
    },
    Row {
        code: "trim_unavailable_legacy",
        methods: &[TRIM],
        next: Next::Retry,
    },
    Row {
        code: "cut_release_unknown",
        methods: &[RELEASE],
        next: Next::Stop,
    },
];

/// What to do after `method` was refused with `code`. Retry codes not listed for the
/// method, just as for `unavailable`.
pub fn next(method: &str, code: &str) -> Next {
    let table = if STREAM_METHODS.contains(&method) {
        STREAM_REFUSALS
    } else {
        RETENTION_REFUSALS
    };
    table
        .iter()
        .find(|row| row.code == code && row.methods.contains(&method))
        .map_or(Next::Retry, |row| row.next)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pin the method, code and outcome combinations expected at the Engram door.
    #[test]
    fn the_tables_match_engrams_contract() {
        let render = |table: &[Row]| {
            table
                .iter()
                .map(|row| format!("{} {:?} {}", row.code, row.next, row.methods.join(",")))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            render(STREAM_REFUSALS),
            [
                "invalid_request Stop session.admit,session.cover,session.read,session.offsets,session.offsets_watch",
                "caller_forbidden Stop session.admit,session.cover,session.read,session.offsets,session.offsets_watch",
                "stream_label_too_long Stop session.admit,session.cover,session.read,session.offsets,session.offsets_watch",
                "unavailable Retry session.admit,session.cover,session.read,session.offsets,session.offsets_watch",
                "busy Retry session.admit,session.cover,session.read,session.offsets,session.offsets_watch",
                "restore_recovery_pending Retry session.admit,session.cover,session.read,session.offsets,session.offsets_watch",
                "record_too_large Stop session.admit,session.read",
                "response_too_large Stop session.admit,session.cover,session.read,session.offsets,session.offsets_watch",
                "offset_mismatch Stop session.admit",
                "lease_acquiring Retry session.admit",
                "lease_unavailable Retry session.admit,session.cover,session.read",
                "lease_held_elsewhere Stop session.admit",
                "lease_not_writable Stop session.admit",
                "container_handed_off Stop session.admit,session.offsets_watch",
                "cut_pending_handoff Stop session.admit",
                "offset_out_of_range Stop session.read",
                "below_floor Stop session.read",
                "cut_not_published Retry session.read",
                "cut_import_pending Retry session.read",
                "cut_takeover_closed Stop session.read",
                "cut_range_not_local Stop session.read",
                "verify_failed Stop session.read",
                "cut_item_missing Stop session.read",
            ]
        );
        assert_eq!(
            render(RETENTION_REFUSALS),
            [
                "invalid_request Stop session.checkpoint,session.trim,cut.release,session.digest,session.discard",
                "caller_forbidden Stop session.checkpoint,session.trim,cut.release,session.digest,session.discard",
                "stream_label_too_long Stop session.checkpoint,session.trim,session.digest,session.discard",
                "unavailable Retry session.checkpoint,session.trim,cut.release,session.digest,session.discard",
                "busy Retry session.checkpoint,session.trim,cut.release,session.digest,session.discard",
                "restore_recovery_pending Retry session.checkpoint,session.trim,cut.release,session.digest,session.discard",
                "cloud_backup_off NoOp session.checkpoint,session.trim",
                "offset_out_of_range Stop session.digest",
                "below_floor Stop session.digest",
                "digest_unindexed Stop session.digest",
                "plane_version_unsupported NoOp session.checkpoint,session.trim,cut.release",
                "checkpoint_invalid_offsets Stop session.checkpoint",
                "checkpoint_unindexed Stop session.checkpoint",
                "trim_checkpoint_unknown Stop session.trim",
                "trim_cut_reserved Retry session.trim,session.discard",
                "lease_acquiring Retry session.discard",
                "trim_checkpoint_uncovered Retry session.trim",
                "cut_pending_handoff Retry session.trim",
                "container_handed_off Stop session.trim",
                "lease_not_active Retry session.trim,cut.release",
                "trim_unavailable_legacy Retry session.trim",
                "cut_release_unknown Stop cut.release",
            ]
        );
    }

    /// The same code can mean different things on different methods: a pending handoff
    /// stops a writer's admit but only delays a trim. A code a method never returns is
    /// treated as `unavailable`, which retries.
    #[test]
    fn a_code_is_classified_per_method() {
        assert_eq!(next("session.admit", "cut_pending_handoff"), Next::Stop);
        assert_eq!(next("session.trim", "cut_pending_handoff"), Next::Retry);
        assert_eq!(next("session.admit", "lease_acquiring"), Next::Retry);
        assert_eq!(next("session.admit", "lease_held_elsewhere"), Next::Stop);
        assert_eq!(
            next("session.checkpoint", "plane_version_unsupported"),
            Next::NoOp
        );
        assert_eq!(next("session.admit", "taken_over"), Next::Retry);
        assert_eq!(next("session.offsets", "lease_held_elsewhere"), Next::Retry);
    }
}
