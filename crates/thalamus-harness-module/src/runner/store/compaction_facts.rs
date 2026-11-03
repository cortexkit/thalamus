//! The per-entry rows `harness_runner_entry_fact` that the compaction service reads
//! instead of the transcript (see the migration that creates the table).
//!
//! `append_entries` writes the row of each new entry in the entry transaction, from the
//! new entry's own bytes and the row before it, so a row always describes exactly the
//! entries at and before its ordinal. A lineage whose rows are missing (entries stored
//! before the table existed) gets them from [`Tx::rebuild_compaction_facts`], an
//! explicit pass over its entries; ordinary appends never take it.
use super::{entries::*, params, OptionalExtension, Tx};
use crate::compaction::opencode::{
    message_facts, part_shapes, MessageFacts, Overflow, PartShapes, RunFold,
};

/// Facts folded entry by entry: what the store keeps beside each entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Folded {
    /// The characters of the entries through this one.
    pub chars_through: u64,
    /// The newest entry so far, for each property, by ordinal.
    pub model_user: Option<u64>,
    pub marker_user: Option<u64>,
    pub path: Option<u64>,
    pub reading: Option<u64>,
    pub overflow: Option<u64>,
    /// The newest user message that starts a new run (`RunFold::starts`).
    pub turn_user: Option<u64>,
}

impl Folded {
    /// The row of entry `ordinal`, from the row before it (`None` for the first).
    pub fn next(previous: Option<&Folded>, ordinal: u64, own: &MessageFacts) -> Folded {
        let base = previous.cloned().unwrap_or_default();
        let newest = |is: bool, before: Option<u64>| if is { Some(ordinal) } else { before };
        Folded {
            chars_through: base.chars_through + own.chars,
            model_user: newest(own.model.is_some(), base.model_user),
            marker_user: newest(own.marker_user, base.marker_user),
            path: newest(own.path, base.path),
            reading: newest(own.reading.is_some(), base.reading),
            overflow: newest(own.overflow.is_some(), base.overflow),
            turn_user: newest(own.run.starts, base.turn_user),
        }
    }
}

fn text<T: serde::Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}

fn parse<T: serde::de::DeserializeOwned>(raw: &str) -> rusqlite::Result<T> {
    serde_json::from_str(raw).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}

/// The row of the entry at `ordinal` holding `message`, from the row before it: its
/// own facts, with how the runs stand after it, and the lineage's folded pointers.
fn fold(
    previous: Option<&(Folded, RunFold)>,
    ordinal: u64,
    mut own: MessageFacts,
) -> (Folded, MessageFacts) {
    own.run =
        previous
            .map(|(_, run)| *run)
            .unwrap_or_default()
            .next(ordinal, own.prompt, own.assistant);
    let folded = Folded::next(previous.map(|(folded, _)| folded), ordinal, &own);
    (folded, own)
}

impl Tx<'_> {
    pub(crate) fn export_window_fold_seed(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<serde_json::Value>> {
        let raw: Option<String> = self.tx.query_row("SELECT json_object('ordinal',ordinal,'mid',mid,'parts','[]','chars_through',chars_through,'model_user',model_user,'marker_user',marker_user,'path_entry',path_entry,'reading',reading,'overflow',overflow,'turn_user',turn_user,'facts',facts) FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",params![self.session_ref,lineage,ordinal],|row|row.get(0)).optional()?;
        raw.map(|raw| {
            serde_json::from_str(&raw)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
        })
        .transpose()
    }

    pub(crate) fn put_window_fold_seed(
        &self,
        lineage: &str,
        seed: &serde_json::Value,
    ) -> rusqlite::Result<()> {
        self.tx.execute("INSERT INTO harness_runner_entry_fact(session_ref,lineage,ordinal,mid,parts,chars_through,model_user,marker_user,path_entry,reading,overflow,turn_user,facts) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",params![self.session_ref,lineage,seed["ordinal"].as_u64(),seed["mid"].as_str(),seed["parts"].as_str(),seed["chars_through"].as_u64(),seed["model_user"].as_u64(),seed["marker_user"].as_u64(),seed["path_entry"].as_u64(),seed["reading"].as_u64(),seed["overflow"].as_u64(),seed["turn_user"].as_u64(),seed["facts"].as_str()])?;
        Ok(())
    }
    fn fact_row(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<(Folded, MessageFacts)>> {
        self.tx
            .query_row(
                "SELECT chars_through, model_user, marker_user, path_entry, reading, overflow,
                    turn_user, facts
                 FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                params![self.session_ref, lineage, ordinal],
                |r| {
                    Ok((
                        Folded {
                            chars_through: r.get(0)?,
                            model_user: r.get(1)?,
                            marker_user: r.get(2)?,
                            path: r.get(3)?,
                            reading: r.get(4)?,
                            overflow: r.get(5)?,
                            turn_user: r.get(6)?,
                        },
                        r.get::<_, String>(7)?,
                    ))
                },
            )
            .optional()?
            .map(|(folded, own)| Ok((folded, parse(&own)?)))
            .transpose()
    }

    #[allow(clippy::too_many_arguments)]
    fn put_fact(
        &self,
        lineage: &str,
        ordinal: u64,
        mid: &str,
        shapes: &PartShapes,
        folded: &Folded,
        own: &MessageFacts,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_entry_fact(session_ref,lineage,ordinal,mid,parts,
                chars_through,model_user,marker_user,path_entry,reading,overflow,turn_user,facts)
             VALUES (?1,?2,?3,?12,?13,?4,?5,?6,?7,?8,?9,?10,?11)
             ON CONFLICT(session_ref,lineage,ordinal) DO UPDATE SET
                mid=excluded.mid, parts=excluded.parts,
                chars_through=excluded.chars_through, model_user=excluded.model_user,
                marker_user=excluded.marker_user, path_entry=excluded.path_entry,
                reading=excluded.reading, overflow=excluded.overflow,
                turn_user=excluded.turn_user, facts=excluded.facts",
            params![
                self.session_ref,
                lineage,
                ordinal,
                folded.chars_through,
                folded.model_user,
                folded.marker_user,
                folded.path,
                folded.reading,
                folded.overflow,
                folded.turn_user,
                text(own)?,
                mid,
                text(shapes)?
            ],
        )?;
        Ok(())
    }

    /// Write the rows of entries just appended at `start..`, from their decoded facts
    /// and the row before them.
    pub(super) fn fold_compaction_facts(
        &self,
        lineage: &str,
        start: u64,
        inputs: &[EntryInput<'_>],
        decoded: &[&super::entry_codec::DecodedEntry<'_>],
    ) -> rusqlite::Result<()> {
        let prior: Option<u64> = self.tx.query_row("SELECT MAX(ordinal) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3",params![self.session_ref,lineage,start],|row|row.get(0))?;
        let prior = prior.or(self.window_first(lineage)?.checked_sub(1));
        let mut previous = match prior {
            None => None,
            Some(last) => match self.fact_row(lineage, last)? {
                Some((folded, own)) => Some((folded, own.run)),
                None => {
                    self.rebuild_compaction_facts(lineage, start)?;
                    self.fact_row(lineage, last)?
                        .map(|(folded, own)| (folded, own.run))
                }
            },
        };
        for (offset, input) in inputs.iter().enumerate() {
            let ordinal = start + offset as u64;
            let (folded, own) = fold(
                previous.as_ref(),
                ordinal,
                decoded[offset].compaction_facts.clone(),
            );
            self.put_fact(
                lineage,
                ordinal,
                input.mid,
                &decoded[offset].part_shapes,
                &folded,
                &own,
            )?;
            previous = Some((folded, own.run));
        }
        Ok(())
    }

    /// Rewrite the rows of the first `count` entries of `lineage` from the entries
    /// themselves: the explicit full pass for entries stored without rows.
    pub(crate) fn rebuild_compaction_facts(
        &self,
        lineage: &str,
        count: u64,
    ) -> rusqlite::Result<()> {
        let first = self.window_first(lineage)?;
        let mut previous = self.window_fold_seed(lineage, first)?;
        self.tx.execute(
            "DELETE FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3",
            params![self.session_ref, lineage, first],
        )?;
        if count == 0 {
            return Ok(());
        }
        let mut statement = self.tx.prepare(&format!(
            "SELECT {COLUMNS} FROM harness_runner_entry
             WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3 AND ordinal>=?4 ORDER BY ordinal"
        ))?;
        let entries = statement
            .query_map(params![self.session_ref, lineage, count, first], extract)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for entry in self.hydrate(entries)? {
            #[cfg(test)]
            visit(|v| v.rebuild_rows += 1);
            let message = parse(&entry.raw)?;
            // A Pi row's facts come from the Pi codec, the same ones intake stored.
            let (facts, shapes) = if crate::compaction::pi::is_row(&message) {
                let decoded =
                    super::entry_codec::for_profile(crate::compaction::PI_SERIALIZER_PROFILE)?
                        .decode(&message);
                (decoded.compaction_facts, decoded.part_shapes)
            } else {
                (message_facts(&message), part_shapes(&message))
            };
            let (folded, own) = fold(previous.as_ref(), entry.ordinal, facts);
            self.put_fact(lineage, entry.ordinal, &entry.mid, &shapes, &folded, &own)?;
            previous = Some((folded, own.run));
        }
        Ok(())
    }

    /// The predecessor's fold outlives its body so rebuilding the window cannot
    /// mistake a mid-run steer for a new run or forget an aborted tool call.
    fn window_fold_seed(
        &self,
        lineage: &str,
        first: u64,
    ) -> rusqlite::Result<Option<(Folded, RunFold)>> {
        match first.checked_sub(1) {
            Some(at) => match self.fact_row(lineage, at)? {
                Some((folded, own)) => Ok(Some((folded, own.run))),
                None => {
                    let required: bool = self.tx.query_row("SELECT seed_required FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,lineage], |r| r.get(0)).optional()?.unwrap_or(false);
                    if required {
                        Err(rusqlite::Error::QueryReturnedNoRows)
                    } else {
                        Ok(None)
                    }
                }
            },
            None => Ok(None),
        }
    }

    /// The message id at `ordinal`, from the entry's index columns; no body is read.
    pub(crate) fn entry_mid(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(
                "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                params![self.session_ref, lineage, ordinal],
                |r| r.get(0),
            )
            .optional()
    }
}
