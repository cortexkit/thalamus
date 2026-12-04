use super::*;

impl Runner {
    pub(crate) fn opencode2_fork_parent(&self, native: &str) -> Option<String> {
        self.store
            .read("", |tx| match tx.fork_of_child(native)? {
                Some(id) => tx.fork::<ForkRecord>(&id),
                None => Ok(None),
            })
            .ok()
            .flatten()
            .map(|fork| fork.session_ref)
    }
}

/// Whether the OpenCode head `session` served a model request at or before its message
/// `at`. A stored prompt proves nothing was sent for it, and a reply row exists from the
/// moment its step starts; only one the server finished (`time.completed`) shows that a
/// request went out and was answered. The head's replies are read from the server newest
/// first, back from `at`, and the walk stops at the first finished one: each unfinished
/// reply before it is an attempt abandoned for a later one. A newer prompt still waiting
/// for its reply doesn't matter: the base is a request served by `at`.
pub(crate) async fn served_through(
    runner: &Runner,
    session: &SessionRecord,
    at: &str,
) -> Result<(), Refusal> {
    let none = || base_unavailable("the session has sent no model request");
    let reference = &session.launch.session_ref;
    let head = session.host.as_ref().ok_or_else(none)?;
    let host = runner
        .host_for(session)
        .map_err(|_| Refusal::transient("the head's host isn't available"))?;
    let Some(mut through) = runner
        .store
        .read(reference, |tx| tx.entry_ordinal(&session.lineage, at))?
    else {
        return Err(none());
    };
    loop {
        let Some((mid, ordinal)) = runner.store.read(reference, |tx| {
            tx.fork_reply_through(&session.lineage, through)
        })?
        else {
            return Err(none());
        };
        let row = host
            .message(&session.key, &head.id, &mid)
            .await
            .map_err(|_| Refusal::transient("the head's messages couldn't be read"))?;
        let finished = row
            .and_then(|row| serde_json::from_str::<Value>(row.get()).ok())
            .is_some_and(|row| row["time"]["completed"].is_number());
        if finished {
            return Ok(());
        }
        let Some(before) = ordinal.checked_sub(1) else {
            return Err(none());
        };
        through = before;
    }
}
