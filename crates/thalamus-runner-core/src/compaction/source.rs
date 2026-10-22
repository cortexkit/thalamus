//! Where the views engine reads a lineage's entries.
//!
//! A boundary that only extends its cached plan needs the entries appended since the
//! last boundary and a few single entries (the cursor's last message, a view's coverage
//! and edit witnesses, a deferred turn). Only a rebuild (a first boundary after open, a
//! new lineage, a changed provider or tag mode, or a newly applied view) needs every
//! entry, and it asks for them through [`Source::rebuild_snapshot`], so a store-backed
//! source can count and refuse an unexpected full read.
//!
//! A complete slice of entries is itself a source: it answers every call from memory,
//! exactly as the engine read that slice before sources existed.
use super::plan::{self, Transcript};
use super::store::Error;
use std::borrow::Cow;

pub trait Source {
    /// The ordinal of the first entry; `None` for an empty lineage.
    fn first(&self) -> Option<u64>;
    /// How many entries the lineage holds.
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// The message id at position `index` in ordinal order.
    fn mid_at_index(&self, index: usize) -> Result<Option<String>, Error>;
    /// The newest entry's message id.
    fn last_mid(&self) -> Result<Option<String>, Error> {
        match self.len().checked_sub(1) {
            Some(index) => self.mid_at_index(index),
            None => Ok(None),
        }
    }
    /// The message id at `ordinal`, addressed as [`plan::entry_at`] addresses it.
    fn mid_at(&self, ordinal: u64) -> Result<Option<String>, Error>;
    /// One entry with its parts, addressed as [`plan::entry_at`] addresses it.
    fn entry_at(&self, ordinal: u64) -> Result<Option<Cow<'_, Transcript>>, Error>;
    /// The entries from position `from` on: what was appended after a boundary that
    /// saw `from` entries.
    fn suffix(&self, from: usize) -> Result<Cow<'_, [Transcript]>, Error>;
    /// Every entry. Only a rebuild calls this.
    fn rebuild_snapshot(&self) -> Result<Cow<'_, [Transcript]>, Error>;
}

impl Source for [Transcript] {
    fn first(&self) -> Option<u64> {
        <[Transcript]>::first(self).map(|e| e.ordinal)
    }
    fn len(&self) -> usize {
        <[Transcript]>::len(self)
    }
    fn mid_at_index(&self, index: usize) -> Result<Option<String>, Error> {
        Ok(self.get(index).map(|e| e.mid.clone()))
    }
    fn last_mid(&self) -> Result<Option<String>, Error> {
        Ok(self.last().map(|e| e.mid.clone()))
    }
    fn mid_at(&self, ordinal: u64) -> Result<Option<String>, Error> {
        Ok(plan::entry_at(self, ordinal).map(|e| e.mid.clone()))
    }
    fn entry_at(&self, ordinal: u64) -> Result<Option<Cow<'_, Transcript>>, Error> {
        Ok(plan::entry_at(self, ordinal).map(Cow::Borrowed))
    }
    fn suffix(&self, from: usize) -> Result<Cow<'_, [Transcript]>, Error> {
        Ok(Cow::Borrowed(&self[from..]))
    }
    fn rebuild_snapshot(&self) -> Result<Cow<'_, [Transcript]>, Error> {
        Ok(Cow::Borrowed(self))
    }
}
