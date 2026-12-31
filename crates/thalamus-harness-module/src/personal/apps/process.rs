use thalamus_harness::process_identity::{self, ProcessIdentity};

pub(super) fn bind(pid: Option<u32>, uptime_ms: Option<u64>) -> Option<ProcessIdentity> {
    let expected = crate::now().0.checked_sub(uptime_ms?)?;
    let identity = process_identity::read_identity(pid?).ok()??;
    // Node starts measuring uptime after the OS creates the process. Allow time for
    // that and the attach round trip, but not a PID with a substantially different birth.
    (identity.uid == process_identity::current_uid().ok()?
        && identity.started_at_ms()?.abs_diff(expected) <= 5_000)
        .then_some(identity)
}
