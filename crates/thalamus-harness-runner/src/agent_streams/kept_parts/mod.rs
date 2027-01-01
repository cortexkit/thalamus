//! Export a held range without placing it in a running chat's history.

mod cache;
mod markdown;
mod native;
#[cfg(test)]
mod tests;

use super::door::{hex, Door, DoorError, Fragment, SpawnIdentity, Transport, PAYLOAD_CAP};
use crate::private_fs;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use cache::{Cache, Key};
pub use markdown::Transcript;
pub use native::{rebuild_file, rebuild_journal, visit_records};

const SPACE_RESERVE: u64 = 512 << 20;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SavedFile {
    pub name: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Clone, Copy)]
pub struct HeldPart<'a> {
    pub engram: &'a SpawnIdentity,
    pub container: &'a str,
    pub part: &'a str,
    pub lifetime: &'a str,
}

impl HeldPart<'_> {
    fn key(self) -> Key {
        Key::new(self.container, self.part, self.lifetime)
    }
}

/// A library handle for the current module lifetime. It owns a private cache, not a
/// session lock, so the door can be called even while other work on a chat continues.
pub struct KeptParts<T: ?Sized> {
    door: Door<T>,
    root: PathBuf,
    cache: Cache,
    available: fn(&Path) -> io::Result<u64>,
    #[cfg(any(test, feature = "test-seams"))]
    test_zone: Option<jiff::tz::TimeZone>,
}

impl<T: Transport + ?Sized> KeptParts<T> {
    /// Open once at module start. Finished files and spools from the previous process
    /// do not carry over. Only this library's dedicated directory is cleared.
    pub fn open(data: &Path, door: Door<T>) -> io::Result<Self> {
        let root = private_fs::resolve_root(data)?.join("kept-parts");
        if private_fs::directory_chain(&root)? {
            std::fs::remove_dir_all(&root)?;
        }
        private_fs::create_dir(&root)?;
        Ok(Self {
            door,
            root,
            cache: Cache::default(),
            available: thalamus_harness::background::available_bytes,
            #[cfg(any(test, feature = "test-seams"))]
            test_zone: None,
        })
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn with_test_zone(mut self, zone: jiff::tz::TimeZone) -> Self {
        self.test_zone = Some(zone);
        self
    }

    /// Prepare a readable part. The renderer receives only the verified range and a
    /// private workspace. It appends visible messages from the rebuilt native data.
    pub async fn save(
        &self,
        part: HeldPart<'_>,
        harness_title: &str,
        has_sealed_prefix: bool,
        render: impl FnOnce(
                &Path,
                tempfile::NamedTempFile,
                &Fragment,
                &mut Transcript,
            ) -> Result<(), DoorError>
            + Send
            + 'static,
    ) -> Result<SavedFile, DoorError> {
        let key = part.key();
        let pending = self.cache.begin(&key)?;
        let row = tokio::select! {
            () = pending.invalidated() => return Err(gone()),
            row = self.readable_row(part.engram, &key) => row?,
        };
        if let Some(saved) = self.cache.prepared(&key, &row.digest)? {
            return Ok(saved);
        }
        let need = (row.end - row.start)
            .saturating_mul(2)
            .saturating_add(SPACE_RESERVE);
        let free = (self.available)(&self.root).map_err(io_error)?;
        if free < need {
            return Err(no_space(need, free));
        }

        let disk_error = |error| self.with_space(io_error(error), need);
        let scratch = private_fs::temp_dir_in(&self.root, failed_cleanup).map_err(disk_error)?;
        let spool = private_fs::temp_file_in(scratch.path()).map_err(disk_error)?;
        let download = tokio::select! {
            () = pending.invalidated() => return Err(gone()),
            result = self.download(part.engram, &key, &row, spool.as_file()) => result,
        };
        if matches!(&download, Err(why) if why.code == "fragment_gone") {
            self.cache.invalidate(&key)?;
        }
        download.map_err(|why| self.with_space(why, need))?;

        let title = harness_title.to_owned();
        let name = format!("earlier-messages-{}.md", part.part);
        #[cfg(any(test, feature = "test-seams"))]
        let test_zone = self.test_zone.clone();
        let (scratch, staged, saved, digest) = tokio::task::spawn_blocking(move || {
            let mut transcript = Transcript::new(scratch.path()).map_err(io_error)?;
            #[cfg(any(test, feature = "test-seams"))]
            if let Some(zone) = test_zone {
                transcript.set_zone(zone);
            }
            render(scratch.path(), spool, &row, &mut transcript)?;
            let (staged, size, sha256) = transcript
                .finish(scratch.path(), &title, has_sealed_prefix)
                .map_err(io_error)?;
            Ok::<_, DoorError>((
                scratch,
                staged,
                SavedFile { name, size, sha256 },
                row.digest,
            ))
        })
        .await
        .map_err(|why| DoorError::new("unavailable", format!("the file writer stopped: {why}")))?
        .map_err(|why| self.with_space(why, need))?;
        pending.check()?;
        // The backup can lose a part while the native reader is writing the document.
        let current = tokio::select! {
            () = pending.invalidated() => return Err(gone()),
            row = self.readable_row(part.engram, &key) => row?,
        };
        if current.digest != digest {
            return Err(DoorError::new(
                "kept_part_changed",
                "the source of the file changed",
            ));
        }
        let result = pending
            .publish(&self.root, staged, saved, digest)
            .map_err(|why| self.with_space(why, need));
        drop(scratch);
        result
    }

    /// Recheck the part before serving any bytes. An unavailable door cannot certify
    /// the file, but does not tell us that a cached copy should be removed.
    pub async fn read(
        &self,
        part: HeldPart<'_>,
        sha256: &str,
        offset: u64,
        bytes: &mut [u8],
    ) -> Result<usize, DoorError> {
        let key = part.key();
        let row = self.readable_row(part.engram, &key).await?;
        self.read_page(&row, sha256, offset, bytes)
            .map(|(count, _)| count)
    }

    pub(crate) fn read_page(
        &self,
        row: &Fragment,
        sha256: &str,
        offset: u64,
        bytes: &mut [u8],
    ) -> Result<(usize, u64), DoorError> {
        if let Some(code) = row.readable.refusal() {
            return Err(unreadable(code));
        }
        let key = Key::new(
            &row.session_ref,
            &row.part,
            row.lifetime.as_deref().ok_or_else(gone)?,
        );
        self.cache.read(&key, &row.digest, sha256, offset, bytes)
    }

    pub(crate) fn prepared(&self, row: &Fragment) -> Result<Option<SavedFile>, DoorError> {
        self.cache.prepared(
            &Key::new(
                &row.session_ref,
                &row.part,
                row.lifetime.as_deref().ok_or_else(gone)?,
            ),
            &row.digest,
        )
    }

    pub(crate) fn invalidate(
        &self,
        session: &str,
        part: &str,
        lifetime: &str,
    ) -> Result<(), DoorError> {
        self.cache.invalidate(&Key::new(session, part, lifetime))
    }

    pub(crate) fn stop(&self) {
        self.cache.stop();
    }

    fn with_space(&self, why: DoorError, need: u64) -> DoorError {
        if why.code == "storage_full" && why.detail.is_none() {
            let free = (self.available)(&self.root).unwrap_or(0);
            return no_space(need, free);
        }
        why
    }

    pub async fn drop_part(&self, part: HeldPart<'_>) -> Result<bool, DoorError> {
        let key = part.key();
        let answer = self
            .door
            .fragment_drop(part.engram, part.container, part.part)
            .await;
        if answer.is_ok() || matches!(&answer, Err(why) if why.code == "fragment_gone") {
            self.cache.invalidate(&key)?;
        }
        answer
    }

    async fn readable_row(&self, engram: &SpawnIdentity, key: &Key) -> Result<Fragment, DoorError> {
        let mut after = Value::Null;
        let mut seen = BTreeSet::new();
        loop {
            let page = match self.door.fragments(engram, after).await {
                Err(why) if why.code == "fragment_gone" => {
                    self.cache.invalidate(key)?;
                    return Err(why);
                }
                reply => reply?,
            };
            if let Some(row) = page.rows.into_iter().find(|row| key.matches(row)) {
                if let Some(code) = row.readable.refusal() {
                    return Err(unreadable(code));
                }
                return Ok(row);
            }
            after = page.next_after;
            if after.is_null() {
                self.cache.invalidate(key)?;
                return Err(gone());
            }
            if !seen.insert(after.to_string()) {
                return Err(DoorError::malformed("session.fragments", "repeated cursor"));
            }
        }
    }

    async fn download(
        &self,
        engram: &SpawnIdentity,
        key: &Key,
        row: &Fragment,
        mut file: &File,
    ) -> Result<(), DoorError> {
        let mut next = row.start;
        let mut sha = Sha256::new();
        while next < row.end {
            let page = self
                .door
                .fragment_read(engram, key.session(), key.part(), next, PAYLOAD_CAP as u64)
                .await?;
            if page.stream_end != row.end {
                return Err(DoorError::malformed(
                    "session.fragment_read",
                    "the part end changed",
                ));
            }
            sha.update(&page.bytes);
            file.write_all(&page.bytes).map_err(io_error)?;
            next = page.end_offset;
        }
        if hex(&sha.finalize()) != row.digest {
            return Err(DoorError::new(
                "fragment_digest_mismatch",
                "the part's bytes did not match its digest",
            ));
        }
        Ok(())
    }
}

fn gone() -> DoorError {
    DoorError::new("fragment_gone", "the earlier part is no longer available")
}

pub(crate) fn unreadable(code: &str) -> DoorError {
    DoorError {
        code: "kept_part_unreadable".into(),
        message: "Backup and Restore can't read the part now".into(),
        detail: Some(serde_json::json!({"code": code})),
    }
}

fn no_space(need: u64, free: u64) -> DoorError {
    DoorError {
        code: "storage_full".into(),
        message: "not enough space to save the earlier messages".into(),
        detail: Some(serde_json::json!({"needed_bytes": need, "available_bytes": free})),
    }
}

fn io_error(error: io::Error) -> DoorError {
    let code = if matches!(
        error.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    ) {
        "storage_full"
    } else {
        "unavailable"
    };
    DoorError::new(code, error.to_string())
}

fn failed_cleanup(_: &Path, error: &io::Error) {
    log_cleanup(match error.kind() {
        io::ErrorKind::PermissionDenied => "permission_denied",
        _ => "unavailable",
    });
}

fn log_cleanup(code: &str) {
    tracing::warn!(target: "agent_streams", code, "could not remove the earlier-part workspace");
}
