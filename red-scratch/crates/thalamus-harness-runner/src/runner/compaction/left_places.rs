//! Where the messages a restart left behind sit on a session's line, kept between reads.
//!
//! The index doesn't hold those messages, so each is placed by its id
//! ([`Tx::highest_below`]). Every page a provider reads needs all their places. Looking
//! one up from nothing reads every id that sorts below it, nearly the whole session. A
//! line only grows at its end while its history stays the same, so a later read asks
//! only about the entries stored since the last one.

use std::collections::BTreeMap;

use crate::runner::store::{entries::Placed, Tx};

/// Sessions whose places are kept. Past it all are dropped and looked up again.
const SESSIONS: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Known {
    /// The line the places are on. An undo or a rewrite changes one of these.
    line: (String, u64, u64),
    /// The newest entry the places were looked up against.
    through: u64,
    /// By message id, the ordinal of the entry the message follows (0: none).
    after: BTreeMap<String, u64>,
}

#[derive(Default)]
pub(in crate::runner) struct LeftPlaces(BTreeMap<String, Known>);

impl LeftPlaces {
    /// Place each of `mids` that the index doesn't hold on `lineage`, in the order given.
    pub(super) fn place(
        &mut self,
        tx: &Tx<'_>,
        session_ref: &str,
        (lineage, history_version): (&str, u64),
        mids: &[String],
    ) -> rusqlite::Result<Vec<(Placed, String)>> {
        let Some((first, newest)) = tx.entry_bounds(lineage)? else {
            self.0.remove(session_ref);
            return mids
                .iter()
                .map(|mid| Ok((tx.placed_after(lineage, 0)?, mid.clone())))
                .collect();
        };
        let line = (lineage.to_owned(), history_version, first);
        let known = self
            .0
            .get(session_ref)
            .filter(|known| known.line == line && known.through <= newest);
        let mut after = BTreeMap::new();
        let mut placed = Vec::new();
        for mid in mids {
            if tx.entry_ordinal(lineage, mid)?.is_some() {
                continue;
            }
            let (from, earlier) = known
                .and_then(|known| Some((known.through, *known.after.get(mid)?)))
                .unwrap_or((0, 0));
            let below = tx.highest_below(lineage, mid, from)?.unwrap_or(earlier);
            placed.push((tx.placed_after(lineage, below)?, mid.clone()));
            after.insert(mid.clone(), below);
        }
        if self.0.len() >= SESSIONS && !self.0.contains_key(session_ref) {
            self.0.clear();
        }
        self.0.insert(
            session_ref.to_owned(),
            Known {
                line,
                through: newest,
                after,
            },
        );
        Ok(placed)
    }
}

#[cfg(test)]
#[path = "left_places_tests.rs"]
mod tests;
