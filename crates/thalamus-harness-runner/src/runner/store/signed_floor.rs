//! A session's signed floor ([`crate::runner::signed_floor`]: the point before which a
//! changed tool set retired its signed reasoning), in a table of its own beside the session
//! record. A build from before floors rewrites a session record with only the members it
//! knows, so a floor kept in the record would be dropped by a rollback; this table it
//! neither knows nor writes, so a rollback and a roll-forward keep the floor. Beside it, for a host whose requests the runner sees, the
//! tools its last request offered, which the next request is compared with. The namespace
//! is independent, so older builds still open the store.
use super::*;
use crate::runner::signed_floor::Floor;
use crate::sqlite_integer::sql_i64;

impl Tx<'_> {
    /// Only assistant messages can have a bound seal. Read their ids, not their bodies.
    pub(crate) fn floor_candidates(
        &self,
        lineage: &str,
        before: u64,
        limit: usize,
    ) -> rusqlite::Result<Vec<(u64, String)>> {
        self.tx.prepare_cached(
            "SELECT ordinal,mid FROM harness_runner_entry
             WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3 AND role='assistant' AND origin='host'
             ORDER BY ordinal DESC LIMIT ?4",
        )?.query_map(params![self.session_ref, lineage, sql_i64(before)?, limit as i64], |row| {
            Ok((row.get::<_, i64>(0)? as u64, row.get(1)?))
        })?.collect()
    }

    /// The session's signed floor, `None` for a session without one.
    pub(crate) fn signed_floor(&self) -> rusqlite::Result<Option<Floor>> {
        self.tx
            .query_row(
                "SELECT f.through_mid,f.through_ordinal,f.tools_digest,json_extract(s.record,'$.reasoning_floor')
                 FROM harness_runner_signed_floor f LEFT JOIN harness_runner_session s USING(session_ref)
                 WHERE f.session_ref=?1",
                [self.session_ref],
                |row| {
                    let mut floor = Floor {
                        through_mid: row.get(0)?,
                        through_ordinal: row.get::<_, i64>(1)?.max(0) as u64,
                        tools_digest: row.get(2)?,
                        signed_parts: None,
                    };
                    let binding = row.get::<_, Option<String>>(3)?.map(|raw| decode::<Floor>(&raw)).transpose()?;
                    if let Some(binding) = binding.filter(|binding| {
                        binding.through_mid == floor.through_mid
                            && binding.through_ordinal == floor.through_ordinal
                            && binding.tools_digest == floor.tools_digest
                    }) {
                        floor.signed_parts = binding.signed_parts;
                    }
                    Ok(floor)
                },
            )
            .optional()
    }

    /// Put `floor` in place of the session's floor.
    pub(crate) fn put_signed_floor(&self, floor: &Floor) -> rusqlite::Result<()> {
        let ordinal =
            i64::try_from(floor.through_ordinal).map_err(|_| rusqlite::Error::InvalidQuery)?;
        self.tx.execute(
            "INSERT INTO harness_runner_signed_floor(session_ref,through_mid,through_ordinal,tools_digest) VALUES (?1,?2,?3,?4)
             ON CONFLICT(session_ref) DO UPDATE SET through_mid=excluded.through_mid, through_ordinal=excluded.through_ordinal, tools_digest=excluded.tools_digest",
            params![self.session_ref, floor.through_mid, ordinal, floor.tools_digest],
        )?;
        // The floor and its binding travel together; a build that only knows the
        // three floor columns may move the floor, but cannot reuse a stale binding.
        if floor.signed_parts.is_some() {
            write_floor_binding(self.tx, self.session_ref, floor)?;
        } else {
            self.tx.execute(
                "UPDATE harness_runner_session SET record=json_remove(record,'$.reasoning_floor')
                 WHERE session_ref=?1 AND json_type(record,'$.reasoning_floor') IS NOT NULL",
                [self.session_ref],
            )?;
        }
        Ok(())
    }

    /// The tools the session's last model request offered, as a host that offers its own
    /// tools besides the plan's (Claude Code) sent them
    /// ([`crate::runner::signed_floor::ToolSet::stored`]); `None` before its first.
    pub(crate) fn offered_tools(&self) -> rusqlite::Result<Option<Value>> {
        self.tx
            .query_row(
                "SELECT tools FROM harness_runner_offered_tools WHERE session_ref=?1",
                [self.session_ref],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(|text| decode(&text))
            .transpose()
    }

    pub(crate) fn put_offered_tools(&self, tools: &Value) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_offered_tools(session_ref,tools) VALUES (?1,?2)
             ON CONFLICT(session_ref) DO UPDATE SET tools=excluded.tools",
            params![self.session_ref, encode(tools)?],
        )?;
        Ok(())
    }
}

/// Store the rule only if this is still the floor it was resolved for. Compaction calls
/// this in the same transaction that installs a new view, without moving the boundary.
pub(crate) fn write_floor_binding(
    tx: &rusqlite::Transaction<'_>,
    session_ref: &str,
    floor: &Floor,
) -> rusqlite::Result<()> {
    let updated = tx.execute(
        "UPDATE harness_runner_session SET record=json_set(record,'$.reasoning_floor',json(?2))
         WHERE session_ref=?1 AND EXISTS (
           SELECT 1 FROM harness_runner_signed_floor WHERE session_ref=?1
             AND through_mid=?3 AND through_ordinal=?4 AND tools_digest=?5
         )",
        params![
            session_ref,
            encode(floor)?,
            floor.through_mid,
            sql_i64(floor.through_ordinal)?,
            floor.tools_digest
        ],
    )?;
    if updated == 0 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(())
}
