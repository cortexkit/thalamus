//! A store's never-reused numbers, kept unused across a restore of an older copy.
//!
//! Engram backs up a module's `store.db`. When an operator installs an older copy,
//! every counter in the store rewinds with its rows. That is harmless inside the
//! store, but some numbers have already been seen outside it: tag numbers the model
//! read, notice sequence numbers the event bus deduplicates on. Handing those out again
//! makes a drop hit the wrong part, or makes a consumer discard a new event as a
//! duplicate.
//!
//! This crate keeps a small owner-only file, `store.high-water`, beside `store.db`.
//! Engram never captures it (the module's backup catalog lists it as excluded), so after
//! a restore it still describes the store as it was before. For every counter family the
//! file holds a reserved end: the highest value the family's clock may reach before the
//! file must be written again. A value is never used before its block is durably
//! reserved, and a clean stop records each clock exactly.
//!
//! Opening a store is two steps:
//!
//! 1. [`check`] reads the file, the store's clocks and marker, the identity of the
//!    `store.db` file and this boot's identity, and classifies what happened since the
//!    last run ([`Case`]), with each family's deficit: how many numbers it could have
//!    handed out that the store no longer remembers.
//! 2. [`Opening::finish`] runs the scrub when there is a deficit: one fenced
//!    transaction that repairs the store before anything can use it. With usable
//!    sidecar evidence, the repair raises every affected counter beyond the values the
//!    store could have handed out. Without that evidence, only the configured
//!    best-effort jumps and floors remain, and those can't prove that no number is
//!    reused. Fresh reservations are written before anything can allocate through
//!    [`HighWater::admit`] inside the caller's transaction.
//!
//! [`HighWater::close`] records the exact clocks at a clean stop.

mod boot;
mod classify;
mod handle;
pub mod restore_install;
mod schema;
mod sidecar;

#[cfg(test)]
mod restore_install_tests;
#[cfg(test)]
mod tests;

pub use boot::boot_identity;
pub use classify::{Case, Deficit, Reason};
pub use handle::{
    check, check_payer, now_ms, Affected, Config, FamilyReport, HighWater, Opening, Report, Scrub,
};
pub use schema::{MIGRATIONS, NAMESPACE, PAYER_MIGRATIONS, PAYER_NAMESPACE};
pub use sidecar::{sidecar_path, SIDECAR_FILE};

use std::fmt;
use std::path::PathBuf;

/// One counter family: every number of one kind the store hands out, across all of its
/// sessions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Family {
    /// The name the clock row and the sidecar use. Never renamed: a renamed family
    /// looks new, and a new family has nothing to compare against.
    pub name: &'static str,
    /// How many numbers one reservation covers. A crash followed by a restore can make
    /// a family's numbers jump by up to one block, and the sidecar is written about
    /// once per block.
    pub block: u64,
    /// What to do when nothing says how much was lost.
    pub unbounded: Unbounded,
}

/// A turn notice uses the low twelve bits of its public u64 sequence for
/// the position in this write. A restore must leave room for every position.
pub const EVENTS_PER_WRITE: u64 = 4096;
pub const MAX_EVENT_BATCH: u64 = u64::MAX / EVENTS_PER_WRITE;

/// History-line generations are opaque identities, not prompt text. Gaps are legal;
/// a small block bounds a crash's skipped generations without writing at every fork.
pub const LINEAGES: Family = Family {
    name: "runner_lineage",
    block: 64,
    unbounded: Unbounded::WallClock,
};

/// The repair for a family when the loss has no known size: a store that has run with
/// a sidecar before, now opened without a usable one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unbounded {
    /// Raise every counter and the floor by this fixed amount. For numbers a model
    /// reads, where a 13-digit value would cost tokens on every use.
    Jump(u64),
    /// Raise every counter and the floor to at least the current wall-clock time in
    /// milliseconds for gap-tolerant consumers. This is best-effort: a previous clock
    /// floor, bursts, backward time or skew can put lost values above this floor.
    WallClock,
}

/// How the scrub moves one family's counters. Repairs apply the same raise to every
/// per-session counter of the family and to its floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Raise {
    /// Add this many: an exact or bounded deficit, or a fixed unbounded jump.
    By(u64),
    /// Take at least this value: the wall-clock rule for an unbounded loss.
    AtLeast(u64),
}

impl Raise {
    /// The counter after the raise. Never lower than before.
    pub fn apply(self, value: u64) -> u64 {
        match self {
            Self::By(amount) => value.saturating_add(amount),
            Self::AtLeast(least) => value.max(least),
        }
    }

    /// True when the raise leaves every counter where it is.
    pub fn is_noop(self) -> bool {
        self == Self::By(0)
    }
}

/// Why opening, allocating or closing failed. A failed allocation committed nothing.
#[derive(Debug)]
pub enum Error {
    Store(cortexkit_store::StoreError),
    Sql(rusqlite::Error),
    Entropy(rand::Error),
    /// The store's `high_water` schema is ahead of this binary.
    SchemaAhead {
        recorded: u32,
        chain: u32,
    },
    /// The sidecar could not be written durably. An allocation that needed a new
    /// reservation is refused, because a number from an unreserved block could be
    /// handed out again after a restore.
    Sidecar {
        path: PathBuf,
        source: std::io::Error,
    },
    /// The sidecar could not be read, so it is not known whether the store rewound.
    SidecarRead {
        path: PathBuf,
        source: std::io::Error,
    },
    /// `store.db` could not be examined.
    StoreFile {
        path: PathBuf,
        source: std::io::Error,
    },
    /// The family was not registered when the store was opened.
    UnknownFamily(String),
    /// Closing permanently sealed the handle, even if recording its exact values
    /// failed. Nothing more may be handed out through it.
    Closed,
    /// The family's clock cannot rise any further.
    Exhausted(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => write!(f, "high-water store: {error}"),
            Self::Sql(error) => write!(f, "high-water sql: {error}"),
            Self::Entropy(error) => write!(f, "high-water restore epoch entropy: {error}"),
            Self::SchemaAhead { recorded, chain } => write!(
                f,
                "high-water schema version {recorded} is ahead of this binary's chain {chain}"
            ),
            Self::Sidecar { path, source } => {
                write!(
                    f,
                    "high-water sidecar {} not written: {source}",
                    path.display()
                )
            }
            Self::StoreFile { path, source } => {
                write!(f, "store file {} not readable: {source}", path.display())
            }
            Self::SidecarRead { path, source } => {
                write!(
                    f,
                    "high-water sidecar {} not readable: {source}",
                    path.display()
                )
            }
            Self::UnknownFamily(name) => write!(f, "high-water family {name} is not registered"),
            Self::Closed => write!(f, "high-water handle is closed"),
            Self::Exhausted(name) => write!(f, "high-water family {name} has no numbers left"),
        }
    }
}

impl std::error::Error for Error {}

impl From<cortexkit_store::StoreError> for Error {
    fn from(error: cortexkit_store::StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sql(error)
    }
}
