//! What happened to the store since the sidecar was last written, decided from evidence
//! outside the store (the sidecar, the file's identity, the boot) against the store's own
//! clocks and marker. Pure: every input is passed in, so each case is testable alone.

use std::collections::BTreeMap;

use crate::sidecar::{Body, FileId, State};
use crate::Family;

/// The identity row the check keeps inside the store itself. `store_uuid` is minted the
/// first time the check opens this store and never changes; `generation` rises on every
/// open. The sidecar records both, so a sidecar naming another `store_uuid` belongs to a
/// different store, and a store whose `generation` is behind the sidecar's is a copy
/// from an earlier run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Marker {
    pub store_uuid: String,
    pub generation: u64,
}

/// What the open check concluded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Case {
    /// No marker and no sidecar: a new store, or the first run of a release with this
    /// check on an existing one. Nothing to compare against.
    FirstRun,
    /// A clean stop, then a start on the same file. A clock below its recorded value
    /// means the file was rewritten in place, and the deficit is exact.
    CleanRestart,
    /// A clean stop, then a start on a different file or with an earlier store
    /// generation. The clean stop recorded each known clock.
    Replaced,
    /// The process died; the same file on the same boot. SQLite keeps every committed
    /// transaction across a process crash, so nothing was lost.
    ProcessCrash,
    /// The process died and the current boot differs or cannot be identified. Commits
    /// after the drive's last flush may be gone; the reservation bounds the deficit.
    MachineCrash,
    /// The process died and the file identity changed, the store generation went back,
    /// or a clock fell below its last reservation. The reservation bounds the deficit.
    ReplacedAfterCrash,
    /// The store has lived with a sidecar and is now opened without a usable one: it was
    /// restored onto another machine or a fresh data directory, the file was deleted, or
    /// the store was copied without it. Nothing says how much was lost.
    SidecarLost,
    /// A sidecar but no marker: a store older than this check was installed over a newer
    /// one. The sidecar still bounds the loss.
    PreFeatureStore,
}

impl Case {
    pub fn code(self) -> &'static str {
        match self {
            Self::FirstRun => "first_run",
            Self::CleanRestart => "clean_restart",
            Self::Replaced => "replaced",
            Self::ProcessCrash => "process_crash",
            Self::MachineCrash => "machine_crash",
            Self::ReplacedAfterCrash => "replaced_after_crash",
            Self::SidecarLost => "sidecar_lost",
            Self::PreFeatureStore => "pre_feature_store",
        }
    }
}

/// How many numbers a family could have handed out that the store no longer remembers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deficit {
    /// Known exactly, from a clean stop's recorded clock.
    Exact(u64),
    /// At most this many: the reservation's end less the store's clock.
    Bound(u64),
    /// No evidence of the size.
    Unbounded,
}

impl Deficit {
    /// True when the family needs repair.
    pub fn is_loss(self) -> bool {
        !matches!(self, Self::Exact(0) | Self::Bound(0))
    }
}

/// A reason code for the log and the durable scrub record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reason {
    RewindExact,
    RewindBounded,
    RewindUnbounded,
    /// The store is ahead of the sidecar, for example a power loss after a store commit
    /// whose sidecar write the store did not need. Safe; the sidecar is raised.
    SidecarLagged,
    /// The store's writer-fence epoch is below the one the sidecar saw, which says the
    /// store came from an earlier run, while nothing else found a rewind. Only reported.
    LeaseEpochDisagrees,
    /// The store file was replaced by a copy holding the latest state.
    ReplacedNothingLost,
}

impl Reason {
    pub fn code(self) -> &'static str {
        match self {
            Self::RewindExact => "rewind_exact",
            Self::RewindBounded => "rewind_bounded",
            Self::RewindUnbounded => "rewind_unbounded",
            Self::SidecarLagged => "sidecar_lagged",
            Self::LeaseEpochDisagrees => "lease_epoch_disagrees",
            Self::ReplacedNothingLost => "replaced_nothing_lost",
        }
    }
}

/// The store side of the evidence.
pub(crate) struct Observed<'a> {
    /// A sidecar whose digest, format and module matched, and whose store id matches
    /// the marker when the store has one.
    pub sidecar: Option<&'a Body>,
    pub marker: Option<&'a Marker>,
    pub clocks: &'a BTreeMap<String, u64>,
    pub store_file: FileId,
    /// This boot's identity; `None` never equals a recorded one.
    pub boot: Option<&'a str>,
    /// The store's writer-fence epoch before this run wrote anything.
    pub fence_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Classified {
    pub case: Case,
    pub deficits: BTreeMap<&'static str, Deficit>,
    pub reasons: Vec<Reason>,
}

impl Classified {
    pub(crate) fn needs_scrub(&self) -> bool {
        self.deficits.values().any(|deficit| deficit.is_loss())
    }
}

/// The deficit when a clean stop recorded the clock exactly.
fn exact(clock: u64, closed: u64, lagged: &mut bool) -> Deficit {
    if clock < closed {
        return Deficit::Exact(closed - clock);
    }
    *lagged |= clock > closed;
    Deficit::Exact(0)
}

/// The deficit after an unclean stop, when no clean-stop record exists and the latest
/// reservation's end is the only bound on what the run handed out.
fn bounded(clock: u64, reserved_end: u64, lagged: &mut bool) -> Deficit {
    if clock < reserved_end {
        return Deficit::Bound(reserved_end - clock);
    }
    *lagged |= clock > reserved_end;
    Deficit::Bound(0)
}

pub(crate) fn classify(families: &[Family], seen: &Observed<'_>) -> Classified {
    let clock = |name: &str| seen.clocks.get(name).copied().unwrap_or(0);
    let Some(sidecar) = seen.sidecar else {
        let (case, deficit) = match seen.marker {
            None => (Case::FirstRun, Deficit::Exact(0)),
            Some(_) => (Case::SidecarLost, Deficit::Unbounded),
        };
        let reasons = if case == Case::SidecarLost {
            vec![Reason::RewindUnbounded]
        } else {
            Vec::new()
        };
        return Classified {
            case,
            deficits: families.iter().map(|f| (f.name, deficit)).collect(),
            reasons,
        };
    };

    // The marker's generation is written in the store before the sidecar that carries
    // the same generation, so a live store's marker is never behind its sidecar. One
    // that is behind came from an earlier run, even if it was copied into the same file.
    let earlier_run = seen
        .marker
        .is_some_and(|marker| marker.generation < sidecar.generation);
    let same_boot = seen.boot.is_some_and(|boot| boot == sidecar.boot);
    // Unix device numbers can change across boots even when the file is unchanged.
    // Windows volume serial numbers remain meaningful across boots.
    let replaced = sidecar.store_file.ino != seen.store_file.ino
        || ((cfg!(windows) || same_boot) && sidecar.store_file.dev != seen.store_file.dev)
        || earlier_run;
    let closed = sidecar.state == State::Closed;
    let below_reservation = families.iter().any(|family| {
        sidecar
            .families
            .get(family.name)
            .is_some_and(|record| clock(family.name) < record.reserved_at)
    });
    let case = match (seen.marker.is_some(), closed, replaced) {
        (false, _, _) => Case::PreFeatureStore,
        (true, true, false) => Case::CleanRestart,
        (true, true, true) => Case::Replaced,
        (true, false, true) => Case::ReplacedAfterCrash,
        (true, false, false) if below_reservation => Case::ReplacedAfterCrash,
        (true, false, false) if !same_boot => Case::MachineCrash,
        (true, false, false) => Case::ProcessCrash,
    };

    let mut lagged = false;
    let mut deficits = BTreeMap::new();
    for family in families {
        let value = clock(family.name);
        // A family the sidecar does not know is new to this release: nothing was
        // reserved for it, so nothing can be compared.
        let deficit = match sidecar.families.get(family.name) {
            None => Deficit::Exact(0),
            Some(record) => match (closed, record.closed_value) {
                (true, Some(closed_value)) => exact(value, closed_value, &mut lagged),
                _ if case == Case::ProcessCrash => {
                    lagged |= value > record.reserved_end;
                    Deficit::Bound(0)
                }
                _ => bounded(value, record.reserved_end, &mut lagged),
            },
        };
        deficits.insert(family.name, deficit);
    }

    let mut reasons = Vec::new();
    if deficits
        .values()
        .any(|d| matches!(d, Deficit::Exact(n) if *n > 0))
    {
        reasons.push(Reason::RewindExact);
    }
    if deficits
        .values()
        .any(|d| matches!(d, Deficit::Bound(n) if *n > 0))
    {
        reasons.push(Reason::RewindBounded);
    }
    if lagged {
        reasons.push(Reason::SidecarLagged);
    }
    let found_rewind = deficits.values().any(|d| d.is_loss());
    if case == Case::Replaced && !found_rewind {
        reasons.push(Reason::ReplacedNothingLost);
    }
    if !found_rewind && seen.fence_epoch < sidecar.fence_epoch {
        reasons.push(Reason::LeaseEpochDisagrees);
    }
    Classified {
        case,
        deficits,
        reasons,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn classify_identity(state: State, boot: Option<&str>, file: FileId) -> Classified {
        let sidecar = Body {
            format: String::new(),
            module_id: String::new(),
            store_uuid: String::new(),
            store_file: FileId { dev: 1, ino: 10 },
            boot: "old-boot".into(),
            generation: 1,
            fence_epoch: 0,
            state,
            families: BTreeMap::new(),
        };
        let marker = Marker {
            store_uuid: String::new(),
            generation: 1,
        };
        classify(
            &[],
            &Observed {
                sidecar: Some(&sidecar),
                marker: Some(&marker),
                clocks: &BTreeMap::new(),
                store_file: file,
                boot,
                fence_epoch: 0,
            },
        )
    }

    #[cfg(unix)]
    #[test]
    fn identity_clean_new_boot_changed_device_is_clean_restart() {
        let result = classify_identity(State::Closed, Some("new-boot"), FileId { dev: 2, ino: 10 });
        assert_eq!(result.case, Case::CleanRestart);
        assert!(result.reasons.is_empty());
    }

    #[test]
    fn identity_new_boot_changed_inode_is_replaced() {
        let result = classify_identity(State::Closed, Some("new-boot"), FileId { dev: 2, ino: 11 });
        assert_eq!(result.case, Case::Replaced);
    }

    #[test]
    fn identity_same_boot_changed_device_is_replaced() {
        let result = classify_identity(State::Closed, Some("old-boot"), FileId { dev: 2, ino: 10 });
        assert_eq!(result.case, Case::Replaced);
    }

    #[cfg(unix)]
    #[test]
    fn identity_unclean_new_boot_changed_device_is_machine_crash() {
        let result = classify_identity(State::Open, Some("new-boot"), FileId { dev: 2, ino: 10 });
        assert_eq!(result.case, Case::MachineCrash);
    }

    #[cfg(windows)]
    #[test]
    fn identity_new_boot_changed_volume_is_replaced() {
        let result = classify_identity(State::Closed, Some("new-boot"), FileId { dev: 2, ino: 10 });
        assert_eq!(result.case, Case::Replaced);
    }
}
