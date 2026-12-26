use std::{
    fmt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

use jiff::Timestamp;

use super::{
    envelope::{VerifiedEnvelope, MAX_ENVELOPE_BYTES},
    high_water::{read_file, replace_file, Watermark, CACHE_FILE},
    DefaultRefusal, Document, EligibleDefault, Harness, Label, ListedSignIns, Trust,
};

#[derive(Debug)]
pub enum ListError {
    Rejected(String),
    Damaged(String),
    Storage(String),
}

impl fmt::Display for ListError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(why) | Self::Storage(why) => out.write_str(why),
            Self::Damaged(why) => write!(out, "harness version list high-water is damaged: {why}"),
        }
    }
}

impl std::error::Error for ListError {}

struct CachedEnvelope {
    verified: VerifiedEnvelope,
    bytes: Vec<u8>,
}

/// Owns the list files for one module data directory. Refresh and startup share the same
/// acceptance path; each use receives the caller's current authenticated trust list.
pub struct ListState {
    data_dir: PathBuf,
    observed: Option<Watermark>,
    damaged: AtomicBool,
    current: Option<CachedEnvelope>,
    /// The last list that was refused only for its time, for the refusal of an install while
    /// none is held.
    untimely: Option<Document>,
    /// The files weren't read at the start, because the high-water record couldn't be.
    unread: bool,
    /// Lets a read of the high-water record fail as a faulty disk does.
    #[cfg(test)]
    pub(super) unreadable: AtomicBool,
}

#[derive(Clone, Copy)]
enum Source {
    Cache,
    Bundle,
    Fetch,
}

impl Source {
    fn name(self) -> &'static str {
        match self {
            Self::Cache => "disk cache",
            Self::Bundle => "bundled test envelope",
            Self::Fetch => "fetch",
        }
    }
}

impl ListState {
    /// Reads the standalone files in an existing data directory. Production provides no bundle.
    pub fn open(
        data_dir: &Path,
        trust: Option<&Trust>,
        now: Timestamp,
        bundled_test_envelope: Option<&[u8]>,
    ) -> Self {
        let mut state = Self {
            data_dir: data_dir.to_owned(),
            observed: None,
            damaged: AtomicBool::new(false),
            current: None,
            untimely: None,
            unread: true,
            #[cfg(test)]
            unreadable: AtomicBool::new(false),
        };
        state.read_files(trust, now);
        if let Some(bytes) = bundled_test_envelope.filter(|_| !state.unread) {
            let _ = state.consider(bytes, trust, now, Source::Bundle);
        }
        state
    }

    /// As after a start at which the high-water record couldn't be read.
    #[cfg(test)]
    pub(super) fn forget_as_unread(&mut self) {
        self.observed = None;
        self.current = None;
        self.unread = true;
    }

    /// Whether [`Self::read_files`] is still to be done.
    pub(super) fn unread(&self) -> bool {
        self.unread
    }

    /// Read the high-water record, and then the list that was accepted last. Until the record
    /// has been read, no list is used, and the next refresh calls this again.
    pub(super) fn read_files(&mut self, trust: Option<&Trust>, now: Timestamp) {
        match self.read_high_water() {
            Ok(floor) => self.observed = floor,
            Err(error) => {
                warn("startup", &error);
                self.unread = matches!(error, ListError::Storage(_));
                return;
            }
        }
        self.unread = false;
        match read_file(&self.data_dir, CACHE_FILE, MAX_ENVELOPE_BYTES) {
            Ok(Some(bytes)) => {
                let _ = self.consider(&bytes, trust, now, Source::Cache);
            }
            Ok(None) => (),
            Err(error) => warn(Source::Cache.name(), &error),
        }
    }

    pub fn accept(
        &mut self,
        bytes: &[u8],
        trust: Option<&Trust>,
        now: Timestamp,
    ) -> Result<u64, ListError> {
        self.consider(bytes, trust, now, Source::Fetch)
    }

    /// A conditional fetch is possible only while the matching verified body is held.
    /// Transport must still call `revalidate` after a 304.
    pub fn held_seq(&self) -> Option<u64> {
        self.held().ok().flatten().map(|list| list.document.seq())
    }

    /// Recheck the list without network or writes; this also handles a 304 response.
    pub fn revalidate(&self, trust: Option<&Trust>) -> Result<Option<u64>, ListError> {
        Ok(self.current(trust)?.map(Document::seq))
    }

    pub fn label(&self, harness: Harness, version: &str, trust: Option<&Trust>) -> Label<'_> {
        self.current(trust)
            .ok()
            .flatten()
            .map_or(Label::NotVerifiedYet, |doc| doc.label(harness, version))
    }

    /// The list that something may be installed from now, or why there is none.
    pub fn offers(
        &self,
        trust: Option<&Trust>,
        now: Timestamp,
    ) -> Result<&Document, DefaultRefusal> {
        let list = self.current(trust).map_err(|why| match why {
            ListError::Damaged(_) => DefaultRefusal::ListDamaged,
            _ => DefaultRefusal::NoList,
        })?;
        let Some(list) = list else {
            let untimely = self.untimely.as_ref();
            return Err(untimely
                .and_then(|list| list.refused_for_its_time(now))
                .unwrap_or(DefaultRefusal::NoList));
        };
        list.check_offers(now).map(|()| list)
    }

    pub fn eligible_default(
        &self,
        harness: Harness,
        platform: &str,
        trust: Option<&Trust>,
        now: Timestamp,
    ) -> Result<EligibleDefault<'_>, DefaultRefusal> {
        self.offers(trust, now)?
            .eligible_default(harness, platform, now)
    }

    /// [`Document::sign_ins_for`] of the current list.
    pub fn sign_ins_for(
        &self,
        version: &str,
        trust: Option<&Trust>,
        now: Timestamp,
    ) -> Result<ListedSignIns<'_>, DefaultRefusal> {
        self.offers(trust, now)?.sign_ins_for(version, now)
    }

    pub fn update_available(
        &self,
        harness: Harness,
        platform: &str,
        probed: Option<&str>,
        trust: Option<&Trust>,
        now: Timestamp,
    ) -> Option<bool> {
        self.current(trust)
            .ok()
            .flatten()?
            .update_available(harness, platform, probed, now)
    }

    /// Keep a validated document while doing async work without holding the list lock.
    pub(crate) fn snapshot(&self, trust: Option<&Trust>) -> Option<Document> {
        self.current(trust).ok().flatten().cloned()
    }

    fn current(&self, trust: Option<&Trust>) -> Result<Option<&Document>, ListError> {
        let Some(list) = self.held()? else {
            return Ok(None);
        };
        list.revalidate(trust)
            .map_err(ListError::Rejected)
            .inspect_err(|error| warn("list use", error))?;
        Ok(Some(&list.document))
    }

    fn held(&self) -> Result<Option<&VerifiedEnvelope>, ListError> {
        let floor = self
            .read_high_water()
            .inspect_err(|error| warn("list use", error))?;
        if let Some(current) = &self.current {
            if floor == Some(current.verified.watermark()) {
                return Ok(Some(&current.verified));
            }
            warn(
                "list use",
                &"held envelope does not match the durable high-water",
            );
        }
        Ok(None)
    }

    fn read_high_water(&self) -> Result<Option<Watermark>, ListError> {
        if self.damaged.load(Ordering::Relaxed) {
            return Err(ListError::Damaged(
                "a previous read found an invalid record".into(),
            ));
        }
        let read = Watermark::read(&self.data_dir);
        #[cfg(test)]
        let read = match self.unreadable.load(Ordering::Relaxed) {
            // On Unix, the error of a disk that fails while it is read.
            true => Err(std::io::Error::from_raw_os_error(5)),
            false => read,
        };
        let result = match read {
            // The system couldn't read it now, which says nothing about what it holds.
            Err(error) if error.raw_os_error().is_some() => {
                return Err(ListError::Storage(format!(
                    "cannot read list high-water: {error}"
                )));
            }
            read => read.map_err(|error| error.to_string()),
        };
        let result = result.and_then(|floor| {
            if let Some(previous) = self.observed {
                floor
                    .ok_or("the previously accepted record is missing")
                    .map_err(String::from)
                    .and_then(|observed| previous.allows(observed))?;
            }
            Ok(floor)
        });
        result.map_err(|why| {
            self.damaged.store(true, Ordering::Relaxed);
            ListError::Damaged(why)
        })
    }

    fn consider(
        &mut self,
        bytes: &[u8],
        trust: Option<&Trust>,
        now: Timestamp,
        source: Source,
    ) -> Result<u64, ListError> {
        self.consider_inner(bytes, trust, now, source)
            .inspect_err(|error| warn(source.name(), error))
    }

    fn consider_inner(
        &mut self,
        bytes: &[u8],
        trust: Option<&Trust>,
        now: Timestamp,
        source: Source,
    ) -> Result<u64, ListError> {
        let floor = self.read_high_water()?;
        let verified = VerifiedEnvelope::read(bytes, trust).map_err(ListError::Rejected)?;
        let next = verified.watermark();
        if let Some(floor) = floor {
            floor.allows(next).map_err(ListError::Rejected)?;
        }
        // The list that was accepted last stays accepted after its end. Any other one has to be
        // current: whoever stands between this computer and the server could hand out an old
        // one, and with it a version that was found to be broken since.
        if floor != Some(next) {
            if let Err(why) = verified.document.check_current(now) {
                self.untimely = Some(verified.document);
                return Err(ListError::Rejected(why));
            }
        }
        if floor != Some(next) {
            // Advance the durable floor before publishing anything. Losing power between the
            // writes can leave the old cached envelope, but it can no longer be used.
            next.write(&self.data_dir).map_err(|why| {
                ListError::Storage(format!("cannot persist list high-water: {why}"))
            })?;
        }
        self.observed = Some(next);
        self.untimely = None;
        if !matches!(source, Source::Cache) {
            replace_file(&self.data_dir, CACHE_FILE, bytes)
                .map_err(|why| ListError::Storage(format!("cannot persist list cache: {why}")))?;
        }
        if !self
            .current
            .as_ref()
            .is_some_and(|held| held.bytes == bytes)
        {
            self.current = Some(CachedEnvelope {
                verified,
                bytes: bytes.to_vec(),
            });
        }
        Ok(next.seq)
    }
}

impl VerifiedEnvelope {
    fn watermark(&self) -> Watermark {
        Watermark {
            seq: self.document.seq(),
            digest: self.digest,
        }
    }
}

fn warn(source: &str, error: &dyn fmt::Display) {
    tracing::warn!(source, reason = %error, "ignoring harness version list");
}
