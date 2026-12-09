use super::{params, CompactionStore, HashMap, HashSet, Loaded};
use crate::runner::store::message_numbers::{seed_message_numbers, Numbers};
use crate::sqlite_integer::sql_i64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    Kept = 0,
    Omitted = 1,
    Running = 2,
}

pub(crate) type PartDecision<'a> = (&'a str, &'a str, Decision);

#[derive(Default)]
pub(crate) struct OmissionWrite<'a> {
    pub parts: &'a [PartDecision<'a>],
    pub reseed: Option<Reseed<'a>>,
}

pub(crate) struct Reseed<'a> {
    pub lineage: &'a str,
    pub first_number: u64,
    pub messages: &'a [(String, Numbers)],
}

impl Reseed<'_> {
    pub(super) fn write(
        self,
        conn: &rusqlite::Connection,
        session_ref: &str,
        imported: bool,
    ) -> rusqlite::Result<()> {
        // Repeat the rendered-number check inside the transaction: a shown number
        // cannot move even if another write was queued while we decided the omission.
        let rendered: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM runner_part_number WHERE session_ref=?1 AND number>=?2)",
            params![session_ref, sql_i64(self.first_number)?],
            |row| row.get(0),
        )?;
        if rendered {
            return Err(rusqlite::Error::InvalidParameterName(
                "omission crosses a rendered part number".into(),
            ));
        }
        seed_message_numbers(
            conn,
            session_ref,
            self.lineage,
            self.messages,
            true,
            imported,
        )?;
        Ok(())
    }
}

pub(crate) fn recorded_for_message(
    conn: &rusqlite::Connection,
    session_ref: &str,
    mid: &str,
) -> rusqlite::Result<HashSet<String>> {
    conn.prepare_cached(
        "SELECT part FROM runner_part_omission WHERE session_ref=?1 AND mid=?2 AND decision=1",
    )?
    .query_map(params![session_ref, mid], |row| row.get(0))?
    .collect()
}

impl CompactionStore {
    pub(in crate::neutral) fn part_was_rendered(
        &self,
        session_ref: &str,
        mid: &str,
        part: &str,
    ) -> Result<bool, crate::Error> {
        Ok(self.store.with_read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM runner_part_number WHERE session_ref=?1 AND mid=?2 AND part=?3)",
            params![session_ref, mid, part], |row| row.get(0),
        ))?)
    }

    pub(in crate::neutral) fn omitted_parts(
        &self,
        session_ref: &str,
        mids: &[&str],
    ) -> Result<HashMap<String, HashSet<String>>, crate::Error> {
        self.with_part_decisions(
            session_ref,
            mids,
            Some(Decision::Omitted),
            |row, found: &mut HashMap<String, HashSet<String>>| {
                found
                    .entry(row.get::<_, String>(0)?)
                    .or_default()
                    .insert(row.get(1)?);
                Ok(())
            },
        )
    }

    pub(in crate::neutral) fn part_decisions(
        &self,
        session_ref: &str,
        mids: &[&str],
    ) -> Result<HashMap<String, HashMap<String, Decision>>, crate::Error> {
        self.with_part_decisions(
            session_ref,
            mids,
            None,
            |row, found: &mut HashMap<String, HashMap<String, Decision>>| {
                let decision = match row.get::<_, i64>(2)? {
                    0 => Decision::Kept,
                    1 => Decision::Omitted,
                    _ => Decision::Running,
                };
                found
                    .entry(row.get::<_, String>(0)?)
                    .or_default()
                    .insert(row.get(1)?, decision);
                Ok(())
            },
        )
    }

    fn with_part_decisions<T: Default>(
        &self,
        session_ref: &str,
        mids: &[&str],
        only: Option<Decision>,
        mut take: impl FnMut(&rusqlite::Row<'_>, &mut T) -> rusqlite::Result<()>,
    ) -> Result<T, crate::Error> {
        let mut found = T::default();
        if !mids.is_empty() {
            let mids = serde_json::to_string(mids)?;
            self.store.with_read(|conn| {
                let mut query = conn.prepare_cached(
                    "SELECT mid,part,decision FROM json_each(?2) AS mids \
                     CROSS JOIN runner_part_omission \
                     WHERE session_ref=?1 AND mid=mids.value AND (?3 IS NULL OR decision=?3)",
                )?;
                let mut rows =
                    query.query(params![session_ref, mids, only.map(|value| value as i64)])?;
                while let Some(row) = rows.next()? {
                    take(row, &mut found)?;
                }
                Ok(())
            })?;
        }
        Ok(found)
    }

    pub(in crate::neutral) fn save_omissions(
        &self,
        session_ref: &str,
        loaded: &mut Loaded,
        write: OmissionWrite<'_>,
    ) -> Result<(), crate::Error> {
        self.save_with_parts(session_ref, loaded, 0, &[], write)
    }

    /// Remember parts as first shown to the provider. Only a tool shown still
    /// running may become omitted later; a tool shown settled stays as shown.
    pub(in crate::neutral) fn observe_parts(
        &self,
        session_ref: &str,
        observations: &[PartDecision<'_>],
    ) -> Result<(), crate::Error> {
        if !observations.is_empty() {
            self.store
                .with_conn_fenced(|conn| insert(conn, session_ref, observations))?;
        }
        Ok(())
    }
}

pub(super) fn insert(
    conn: &rusqlite::Connection,
    session_ref: &str,
    decisions: &[PartDecision<'_>],
) -> rusqlite::Result<()> {
    if !decisions.is_empty() {
        let mut write = conn.prepare_cached(
            "INSERT INTO runner_part_omission(session_ref,mid,part,decision) VALUES (?1,?2,?3,?4) \
             ON CONFLICT(session_ref,mid,part) DO UPDATE SET decision=excluded.decision \
             WHERE runner_part_omission.decision=2 AND excluded.decision<>2",
        )?;
        for &(mid, part, decision) in decisions {
            write.execute(params![session_ref, mid, part, decision as i64])?;
        }
    }
    Ok(())
}

/// Store imported omissions in the transaction that admits the session. A part not
/// marked omitted may still belong to an unfinished reply, so leave it undecided.
pub fn seed_omitted_parts(
    tx: &rusqlite::Transaction<'_>,
    session_ref: &str,
    entries: &[cortexkit_role_compaction::read::Entry],
) -> rusqlite::Result<()> {
    let omitted: Vec<_> = entries
        .iter()
        .flat_map(|entry| {
            entry
                .parts
                .iter()
                .filter(|part| part.omitted)
                .map(|part| (entry.mid.as_str(), part.id.as_str(), Decision::Omitted))
        })
        .collect();
    insert(tx, session_ref, &omitted)
}
