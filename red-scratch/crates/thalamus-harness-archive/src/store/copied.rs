//! Parts that came back from a backup.
//!
//! A backup lists a folder first and then reads each file, while a seal step can end in
//! between. The head is one of the files read late, so a copy can hold a head that names files
//! which the list didn't have yet. The files of the step before are all there: a step replaces
//! none of them for a day, and each head is also kept under its own number.
//!
//! The log that such a head names is written in place, so its copy can hold the start of the
//! later step too, which also names files that aren't there. All that the head's part holds was
//! sealed before the log began, so the log is cut back to its beginning.

use std::fs::File;
use std::path::Path;

use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::head;
use broca_session_store::session::PartSession;

use super::{storage, unreadable, SessionError, Store};
use crate::{ArchiveError, Reader, SealedPart};

/// How many messages a check of a whole part reads at once.
const PAGE: usize = 256;

fn backend(error: BackendError) -> ArchiveError {
    storage(error.into())
}

impl Store {
    /// Open `part`, which can't be read with the head that its files have now, with the newest
    /// earlier head that leads to every message of it. That head becomes the current one, as if
    /// the process had stopped before the later steps ended; a writer goes on from there.
    /// Without one, everything stays as it is.
    pub async fn open_reader_of_copy(&self, part: &SealedPart) -> Result<Reader, ArchiveError> {
        let session = PartSession::of(&part.locator, &part.incarnation)?;
        let (files, addr) = (LocalBackend::new(&self.root), session.addr());
        let found = files.read_stored_head(addr).map_err(backend)?;
        let Some((stored, current)) = found else {
            return self.open_reader(part).await;
        };
        let (named, _) =
            head::open(&stored, &self.key).map_err(|error| storage(SessionError::Head(error)))?;
        let name = &named.triple;
        let scope = [&name.project_root, &name.harness, &name.session].map(String::as_str);
        let _lease = self.acquire(&scope.join("\u{1f}"))?;
        let folder = self.root.join("heads").join(&addr.0);
        let mut versions = files.head_versions(addr).map_err(backend)?;
        versions.retain(|version| *version < current);
        if versions.is_empty() {
            return self.open_reader(part).await;
        }
        let kept = folder.join("v").join(current.to_string());
        if !kept.exists() {
            place(&folder.join("head"), &kept)?;
        }
        for version in versions.into_iter().rev() {
            place(
                &folder.join("v").join(version.to_string()),
                &folder.join("head"),
            )?;
            if self.whole(part).await.is_ok() {
                self.cut_log(&files, addr).await?;
                return self.open_reader(part).await;
            }
        }
        place(&kept, &folder.join("head"))?;
        self.open_reader(part).await
    }

    /// Cut the log of the current head back to what it held when it was created.
    async fn cut_log(&self, files: &LocalBackend, addr: &SessionAddr) -> Result<(), ArchiveError> {
        let Some((stored, version)) = files.read_head(addr).await.map_err(backend)? else {
            return Ok(());
        };
        let (head, _) =
            head::open(&stored, &self.key).map_err(|error| storage(SessionError::Head(error)))?;
        let Some(log) = &head.open_log else {
            return Ok(());
        };
        let end = files.log_end(addr, &log.change).await.map_err(backend)?;
        if end > log.synced_len {
            files
                .truncate_log(addr, &log.change, log.synced_len, end, version)
                .await
                .map_err(backend)?;
        }
        Ok(())
    }

    /// Read every message of `part`.
    async fn whole(&self, part: &SealedPart) -> Result<(), ArchiveError> {
        let reader = self.open_reader(part).await?;
        let mut from = part.first;
        while from <= part.through.ordinal {
            let read = reader.page(from, PAGE).await?.len() as u64;
            if read == 0 {
                return Err(unreadable("a message is missing"));
            }
            from += read;
        }
        Ok(())
    }
}

/// Put a copy of `from` in the place of `to`, which a stop in between leaves as it was.
fn place(from: &Path, to: &Path) -> std::io::Result<()> {
    let temporary = to.with_extension("copied.tmp");
    std::fs::copy(from, &temporary)?;
    File::options().write(true).open(&temporary)?.sync_all()?;
    std::fs::rename(&temporary, to)?;
    #[cfg(unix)]
    if let Some(folder) = to.parent() {
        File::open(folder)?.sync_all()?;
    }
    Ok(())
}
