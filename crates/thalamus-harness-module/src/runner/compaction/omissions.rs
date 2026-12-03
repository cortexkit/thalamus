use super::*;
use crate::neutral::opencode2::omitted::{cut, failed_and_settled};
use crate::runner::RunRecord;
use std::collections::HashSet;

impl Runner {
    /// Decide against the numbered active window, not an arbitrary subset of
    /// messages fetched by id. A later host row can prove finality even if it
    /// doesn't map to an entry, such as an idle marker. OpenCode 2 and Pi sessions
    /// both have messages a restart left behind; only OpenCode 2 has cut replies.
    pub(super) async fn settle_opencode_omissions(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        rows: &[Row],
        entries: &mut [Entry],
        base: Option<&WindowBase>,
    ) -> Result<bool, Refusal> {
        let opencode = session.harness == crate::opencode2::HARNESS;
        if !super::marks_omitted_parts(&session.harness) {
            return Ok(false);
        }
        let Some(compaction) = self.compaction() else {
            return Ok(false);
        };
        if !compaction.sessions.has_omitted_declaration(session_ref) {
            return Ok(false);
        }
        // The messages a restart left behind: the resume marker the module writes and the
        // reply the restart cut off. The plugin leaves them out of every request, so none
        // of their parts may take a number. Each is final as soon as it is listed.
        let excluded = self.excluded_host_messages(session_ref)?;
        let mut left_behind = HashSet::new();
        let mut candidates = HashMap::new();
        for (index, row) in rows.iter().enumerate() {
            let Some(mid) = row["id"].as_str() else {
                continue;
            };
            if excluded.contains(mid) {
                left_behind.insert(mid);
                candidates.insert(mid, &**row);
                continue;
            }
            // OpenCode 2's own request builder also leaves out parts of a cut reply.
            if !opencode || !cut(row) {
                continue;
            }
            // A failed row is final as soon as OpenCode stores its error, even while it is
            // the session's newest row and its run goes on. Deciding then means the first
            // notice that carries it already marks its unrun calls omitted. OpenCode leaves
            // those calls out of every later request, so they must never take a part
            // number: the plugin numbers only the parts a request shows.
            let final_row = index + 1 < rows.len()
                || failed_and_settled(row)
                || self.store.read(session_ref, |tx| {
                    let Some(run) = tx
                        .entry_index_by_mid(&session.lineage, mid)?
                        .and_then(|entry| entry.run_id)
                    else {
                        return Ok(false);
                    };
                    Ok(tx
                        .run_state::<RunRecord>(&run)?
                        .is_some_and(|run| run.terminal()))
                })?;
            if final_row {
                candidates.insert(mid, &**row);
            }
        }
        let (changed, settled) = compaction
            .sessions
            .decide_omissions(
                session_ref,
                &candidates,
                &left_behind,
                entries,
                base,
                Some(&session.lineage),
            )
            .await
            .map_err(unavailable)?;
        if settled {
            if let Some(runner) = self.self_ref.upgrade() {
                runner.compaction_wrote(session_ref);
            }
        }
        Ok(changed)
    }
}
