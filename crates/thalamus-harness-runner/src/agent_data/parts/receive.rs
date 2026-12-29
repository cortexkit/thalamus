//! The computer that a chat comes to: check every part of the cut, let it wait beside the
//! archive, and put it in place once the chat goes live here.
//!
//! Everything that can be wrong with a part is found in `import`, before anything of the chat
//! is live: a file that differs from its digest, a storage key that this computer hasn't got, or a
//! part here that isn't an earlier state of the one that comes. `activate` then only renames
//! files and writes records. The archive counts a part from the moment its head is there, and
//! that goes last, so a stop in between leaves the part as it was.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cortexkit_role_agent_data::{
    errors::{Detail, ErrorBody, IncompatibleVersionDetail},
    import::ImportedItem,
    refs::Refs,
    request::CutRequest,
    step::Step,
};
use rusqlite::Transaction;
use serde_json::json;
use thalamus_harness_archive::{readable_formats, ArchiveError, SealedPart, Standing, HARNESSES};

use super::{send::NOT_CARRIED, stream, Arrived};
use crate::agent_data::{
    self as data, cuts,
    receive::{digest_mismatch, failed, stage, Receiver},
};
use crate::agent_streams::discard;
use crate::runner::closed::files::{blocking, part_name, ClosedFiles};
use crate::runner::Runner;

/// One part that `import` checked.
pub(crate) struct Staged {
    pub container: String,
    pub item: ImportedItem,
    pub arrived: Arrived,
}

fn files_of(runner: &Runner) -> Result<&ClosedFiles, ErrorBody> {
    runner.closed_files().ok_or_else(|| {
        failed(
            "receiver_sealed_history_missing",
            "this computer keeps no sealed history",
        )
    })
}

/// A part's files can't be used now, or `reason` names why they never can.
fn unusable(reason: &str, error: &ArchiveError) -> ErrorBody {
    let why = format!("a sealed part of the chat: {error}");
    if error.passes() {
        data::unavailable(why)
    } else {
        failed(reason, why)
    }
}

/// Whether the live session may arrive with the parts of `refs`, when it needs the one at
/// `needed`.
pub(crate) fn check_own(needed: Option<&str>, refs: &Refs) -> Result<(), ErrorBody> {
    if needed.is_none_or(|needed| super::locators(refs).any(|locator| locator == needed)) {
        return Ok(());
    }
    Err(failed(
        NOT_CARRIED,
        "the move brings the chat without the sealed files that hold its older messages",
    ))
}

impl Runner {
    fn arriving(&self, cut: &str) -> Option<PathBuf> {
        Some(self.closed_files()?.arriving().join(cut))
    }

    /// Let the parts of `req` wait beside the archive, each checked. What is wrong with one
    /// refuses the import, and its caller deletes what waits.
    pub(crate) async fn stage_parts(
        &self,
        receiver: &Receiver,
        req: &CutRequest,
    ) -> Result<Vec<Staged>, ErrorBody> {
        let cut = req.cut_id.as_str();
        let locators: Vec<&str> = super::locators(&req.refs).collect();
        if locators.is_empty() {
            return Ok(Vec::new());
        }
        let files = files_of(self)?;
        let holds = &self.store.cuts.parts;
        for locator in &locators {
            if holds.is_held_beside(cut, locator) {
                return Err(data::unavailable(
                    "another move uses a sealed part of the chat",
                ));
            }
        }
        // Until the cut is over nothing here changes or deletes what `standing` compared.
        holds.hold(cut, locators.iter().copied()).keep();
        self.sweep_arriving().await;
        let mut staged = Vec::with_capacity(locators.len());
        for locator in locators {
            holds.at_rest(locator).await;
            staged.push(self.stage_part(receiver, files, cut, locator).await?);
        }
        Ok(staged)
    }

    async fn stage_part(
        &self,
        receiver: &Receiver,
        files: &ClosedFiles,
        cut: &str,
        locator: &str,
    ) -> Result<Staged, ErrorBody> {
        let container = super::container(locator);
        // Read before anything is written: without the key nothing of the part is of use here.
        let announced = stream::last_header(receiver.door(), cut, &container).await?;
        self.check_header(files, &announced).await?;
        let folder = files.arriving().join(cut);
        let root = folder.join(&container);
        let download = folder.join(format!("{container}.stream"));
        {
            let (folder, root) = (folder.clone(), root.clone());
            stage::blocking(move || {
                let waiting = folder.parent().expect("a cut's folder has a parent");
                let data = waiting
                    .parent()
                    .expect("it lies in the module's data folder");
                if !data.exists() {
                    stage::mkdir(data)?;
                }
                stage::mkdir(waiting)?;
                stage::mkdir(&folder)?;
                // What a stopped call left.
                match std::fs::remove_dir_all(&root) {
                    Err(error) if error.kind() != io::ErrorKind::NotFound => {
                        Err(stage::io_error(error))
                    }
                    _ => Ok(()),
                }
            })
            .await?;
        }
        let digest = stage::download(receiver.door(), cut, &container, &download).await?;
        self.pass_stop("import.downloaded").await;
        let beside = Arc::new(files.beside(&root));
        let header = {
            let (beside, root, locator) = (beside.clone(), root.clone(), locator.to_owned());
            let (path, floor) = (download.clone(), digest.floor);
            stage::blocking(move || {
                stage::mkdir(&root)?;
                let header = stream::unpack(&path, floor, &locator, &beside, &root)?;
                std::fs::remove_file(&path).map_err(stage::io_error)?;
                Ok(header)
            })
            .await?
        };
        if header != announced {
            return Err(stage::malformed("the cut changed while it was read"));
        }
        self.pass_stop("import.unpacked").await;
        let part = header.part.clone();
        let name = {
            let (beside, part) = (beside.clone(), part.clone());
            blocking(move || async move {
                beside.open_reader(&part).await?;
                beside.name_of(&part)
            })
            .await
            .map_err(|error| unusable("sealed_part_invalid", &error))?
        };
        if name != part_name(&name.session) {
            return Err(failed(
                "sealed_part_invalid",
                "the sealed part isn't one that this module writes",
            ));
        }
        let known = self
            .store
            .snapshot("", |tx| tx.closed_part_named(&name.session))
            .map_err(cuts::store_error)?
            .and_then(|known| known.reference);
        let (archive, listed) = (files.archive(), header.files.clone());
        let standing = blocking(move || async move {
            let known = known.as_ref();
            archive.standing(&beside, &part, &listed, known).await
        })
        .await
        .map_err(|error| unusable("sealed_part_invalid", &error))?;
        if standing == Standing::Differs {
            return Err(failed(
                "sealed_part_differs",
                "this computer has other old messages of the chat than the ones that arrive",
            ));
        }
        tracing::info!(target: "closed", cut, container, ?standing, files = header.files.len(),
            "a sealed part from another computer is checked");
        Ok(Staged {
            item: ImportedItem::new(&container, digest.end, &digest.digest),
            container,
            arrived: Arrived {
                awaits_writer: matches!(header.run_by, stream::RunBy::Session(_)),
                header,
                name: name.session,
                started: false,
            },
        })
    }

    async fn check_header(
        &self,
        files: &ClosedFiles,
        header: &stream::Header,
    ) -> Result<(), ErrorBody> {
        let reads = super::read_formats();
        let known = readable_formats();
        let unknown = header.formats.iter().find(|name| !known.contains(name));
        let found = match unknown {
            Some(name) => Some(name.clone()),
            None => {
                (!reads.contains(&header.session_format)).then(|| header.session_format.clone())
            }
        };
        if let Some(found) = found {
            return Err(ErrorBody::with_typed_detail(
                Detail::IncompatibleVersion(IncompatibleVersionDetail::new(
                    &found,
                    super::write_format(),
                )),
                format!(
                    "the chat's sealed files are in format {found}, which this version can't read"
                ),
            ));
        }
        if header.part.store != HARNESSES || header.owner.is_empty() {
            return Err(stage::malformed("the header names no part of this module"));
        }
        if let Some(id) = files.missing_key(&header.keys).await {
            let mut refused = data::unavailable(format!(
                "This computer doesn't have storage key {id}, which the chat's older messages are locked with."
            ));
            refused.detail = Some(json!({"reason": "deployment_key_missing", "key_id": id}));
            return Err(refused);
        }
        Ok(())
    }

    /// Put the files of the parts of `req` in place. Repeating it after a stop goes on where it
    /// was.
    pub(crate) async fn place_parts(
        &self,
        req: &CutRequest,
    ) -> Result<Vec<(String, Arrived)>, ErrorBody> {
        let cut = req.cut_id.as_str();
        let mut placed = Vec::new();
        for locator in super::locators(&req.refs) {
            let files = files_of(self)?;
            let container = super::container(locator);
            let arrived = self
                .store
                .cuts
                .db
                .with_conn_fenced(|tx| {
                    let mut arrived = super::arrived(tx, cut, &container)?;
                    if let Some(arrived) = arrived.as_mut().filter(|arrived| !arrived.started) {
                        arrived.started = true;
                        super::put_arrived(tx, cut, &container, arrived)?;
                    }
                    Ok(arrived)
                })
                .map_err(cuts::store_error)?
                .ok_or_else(|| {
                    failed(
                        "staging_missing",
                        "the cut doesn't hold a sealed part of the request",
                    )
                })?;
            self.pass_stop("activate.started").await;
            // The key was here at the import, and a restart forgets it.
            if let Some(id) = files.missing_key(&arrived.header.keys).await {
                return Err(data::unavailable(format!(
                    "storage key {id} can't be read now"
                )));
            }
            // Placement takes the writer lease. Reading the arriving files doesn't
            // select a writing key on a computer that has never sealed a chat.
            files
                .writing_key()
                .await
                .map_err(|error| data::unavailable(error.to_string()))?;
            self.store.cuts.parts.at_rest(locator).await;
            let beside = files.beside(&files.arriving().join(cut).join(&container));
            let (archive, header) = (files.archive(), arrived.header.clone());
            let stops = self.self_ref.clone();
            blocking(move || async move {
                archive.place(&beside, &header.part, &header.files, &mut |name| {
                    pass_file(&stops, name)
                })
            })
            .await
            .map_err(|error| match error {
                error if error.passes() => data::unavailable(error.to_string()),
                error => digest_mismatch("staging_digest_mismatch", error.to_string()),
            })?;
            files.changed(locator);
            self.pass_stop("activate.placed").await;
            placed.push((container, arrived));
        }
        Ok(placed)
    }

    /// Write the records of the parts that are in place: part of the write that ends `activate`.
    /// Their containers have done their work here too.
    pub(crate) fn record_parts(
        &self,
        tx: &Transaction<'_>,
        cut: &str,
        placed: &[(String, Arrived)],
        now: u64,
    ) -> rusqlite::Result<()> {
        for (container, arrived) in placed {
            let store = self.store.reading(tx, "");
            store.put_arrived_part(&arrived.name, &arrived.header.part, now)?;
            // What an earlier stay of the part left says nothing about it any more.
            super::forget_earlier(tx, container, cut)?;
            discard::owe(tx, container, true, now)?;
        }
        Ok(())
    }

    /// Give the live session `key`, which arrives with the snapshot `bytes`, its place in the
    /// chat's parts: part of the same write.
    pub(crate) fn take_sealed_history(
        &self,
        tx: &Transaction<'_>,
        key: &str,
        bytes: &[u8],
        refs: &Refs,
    ) -> Result<(), crate::runner_snapshot::Error> {
        let Some(history) = crate::runner_snapshot::sealed_history(bytes)? else {
            return Ok(());
        };
        let is_moved = |part: &SealedPart| super::locators(refs).any(|at| at == part.locator);
        let carried = history.own.reference.as_ref().is_some_and(is_moved);
        let store = self.store.reading(tx, key);
        store.take_sealed_history(&history, carried, self.now())?;
        if let Some(own) = history.own.reference.as_ref().filter(|_| carried) {
            super::writer_arrived(tx, &super::container(&own.locator))?;
        }
        Ok(())
    }

    /// Refuse to give up a cut whose parts are being put in place.
    pub(crate) fn check_parts_abort(&self, req: &CutRequest) -> Result<(), ErrorBody> {
        let cut = req.cut_id.as_str();
        let started = self
            .store
            .cuts
            .db
            .with_read(|conn| {
                for locator in super::locators(&req.refs) {
                    let arrived = super::arrived(conn, cut, &super::container(locator))?;
                    if arrived.is_some_and(|arrived| arrived.started) {
                        return Ok(true);
                    }
                }
                Ok(false)
            })
            .map_err(cuts::store_error)?;
        if started {
            return Err(data::unavailable(
                "the chat's sealed parts are being put in place; repeat activate to finish the move",
            ));
        }
        Ok(())
    }

    /// `cut` is over or was refused: delete what it let wait here, and let its parts go.
    pub(crate) async fn drop_arriving(&self, cut: &str) {
        if let Some(folder) = self.arriving(cut) {
            let removed = tokio::task::spawn_blocking(move || remove(&folder)).await;
            if let Err(error) = removed.unwrap_or_else(|error| Err(io::Error::other(error))) {
                tracing::warn!(target: "closed", cut, %error,
                    "the files of a move that is over stay beside the sealed history for now");
            }
        }
        self.store.cuts.parts.end(cut);
    }

    /// Delete what waits for cuts that are over, or that no call works on and no record names.
    pub(crate) async fn sweep_arriving(&self) {
        let Some(files) = self.closed_files() else {
            return;
        };
        let (root, cuts) = (files.arriving(), self.store.cuts.clone());
        let over = move |cut: &str| match cuts.status(cut) {
            Ok(Step::Imported) | Err(_) => false,
            Ok(Step::None) => !cuts.parts.holds_for(cut),
            Ok(_) => true,
        };
        let swept = tokio::task::spawn_blocking(move || sweep(&root, over));
        if let Err(error) = swept
            .await
            .unwrap_or_else(|error| Err(io::Error::other(error)))
        {
            tracing::warn!(target: "closed", %error,
                "old files beside the sealed history couldn't be looked through");
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(super) async fn pass_stop(&self, place: &str) {
        self.part_stops.pass(place).await;
    }

    #[cfg(not(any(test, feature = "test-seams")))]
    #[inline]
    pub(super) async fn pass_stop(&self, _: &str) {}
}

#[cfg(any(test, feature = "test-seams"))]
fn pass_file(runner: &std::sync::Weak<Runner>, name: &str) -> io::Result<()> {
    match runner.upgrade() {
        Some(runner) => runner.part_stops.pass_file(name),
        None => Ok(()),
    }
}

#[cfg(not(any(test, feature = "test-seams")))]
fn pass_file(_: &std::sync::Weak<Runner>, _: &str) -> io::Result<()> {
    Ok(())
}

fn remove(folder: &Path) -> io::Result<()> {
    // A link in the place of the folder could lead anywhere.
    if !crate::private_fs::directory_chain(folder)? {
        return Ok(());
    }
    std::fs::remove_dir_all(folder)
}

fn sweep(root: &Path, over: impl Fn(&str) -> bool) -> io::Result<()> {
    if !crate::private_fs::directory_chain(root)? {
        return Ok(());
    }
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_name().to_str().is_some_and(&over) {
            remove(&entry.path())?;
        }
    }
    Ok(())
}
