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

#[cfg(test)]
mod tests {
    use super::bind;

    /// An app that ended without a word leaves its process id to whatever starts next.
    #[test]
    fn personal_app_is_bound_only_to_a_process_as_old_as_it_says() {
        let own = std::process::id();
        let identity = super::process_identity::read_identity(own)
            .unwrap()
            .unwrap();
        let started = identity.started_at_ms().unwrap();
        let bound = |later: u64| {
            let uptime = crate::now().0.saturating_sub(started);
            bind(Some(own), Some(uptime + later)).is_some()
        };
        assert!(bound(0));
        assert!(
            bound(2_000),
            "the time between its birth and its first word"
        );
        assert!(!bound(60_000), "a younger process has the app's id now");
        assert!(bind(Some(own), None).is_none());
        assert!(bind(None, Some(0)).is_none());
    }
}
