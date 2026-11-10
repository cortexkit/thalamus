//! A session's signed floor ([`crate::runner::signed_floor`]: the point before which a
//! changed tool set retired its signed reasoning), in a table of its own beside the session
//! record. A build from before floors rewrites a session record with only the members it
//! knows, so a floor kept in the record would be dropped by a rollback; this table it
//! neither knows nor writes, so a rollback and a roll-forward keep the floor. Beside it, for a host whose requests the runner sees, the
//! tools its last request offered, which the next request is compared with. The namespace
//! is independent, so older builds still open the store.
use super::*;
use crate::runner::signed_floor::Floor;

pub(crate) const NAMESPACE: &str = "runner_signed_floor";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_signed_floor (session_ref TEXT PRIMARY KEY, through_mid TEXT NOT NULL CHECK(length(through_mid)>0), through_ordinal INTEGER NOT NULL CHECK(through_ordinal>=0), tools_digest TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE harness_runner_offered_tools (session_ref TEXT PRIMARY KEY, tools TEXT NOT NULL) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner signed floor schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    /// The session's signed floor, `None` for a session without one.
    pub(crate) fn signed_floor(&self) -> rusqlite::Result<Option<Floor>> {
        self.tx
            .query_row(
                "SELECT through_mid,through_ordinal,tools_digest FROM harness_runner_signed_floor WHERE session_ref=?1",
                [self.session_ref],
                |row| {
                    Ok(Floor {
                        through_mid: row.get(0)?,
                        through_ordinal: row.get::<_, i64>(1)?.max(0) as u64,
                        tools_digest: row.get(2)?,
                    })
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

    /// Take the session's floor away: nothing signed is left before it.
    pub(crate) fn clear_signed_floor(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_signed_floor WHERE session_ref=?1",
            [self.session_ref],
        )?;
        Ok(())
    }
}
