use super::*;
use crate::neutral::opencode2::omitted::{cut, failed_and_settled};
use crate::runner::RunRecord;

impl Runner {
    /// Decide against the numbered active window, not an arbitrary subset of
    /// messages fetched by id. A later host row can prove finality even if it
    /// doesn't map to an entry, such as an idle marker.
    pub(super) async fn settle_opencode_omissions(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        rows: &[Row],
        entries: &mut [Entry],
        base: Option<&WindowBase>,
    ) -> Result<bool, Refusal> {
        if session.harness != crate::opencode2::HARNESS {
            return Ok(false);
        }
        let Some(compaction) = self.compaction() else {
            return Ok(false);
        };
        if !compaction.sessions.has_omitted_declaration(session_ref) {
            return Ok(false);
        }
        let mut candidates = HashMap::new();
        for (index, row) in rows.iter().enumerate() {
            if !cut(row) {
                continue;
            }
            let Some(mid) = row["id"].as_str() else {
                continue;
            };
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
