//! The computer that a chat leaves: check that a cut has every part its chats need, and fill a
//! container with each part of the cut.
//!
//! Nothing is sealed, collected or deleted here. The freeze that takes the live session takes
//! the parts too ([`super::hold`]), and what a seal step had begun travels as it stands.

use std::sync::atomic::Ordering;

use cortexkit_role_agent_data::{
    errors::{Detail, ErrorBody, UnknownRefDetail},
    prepare::PreparedItem,
    refs::{Ref, Refs},
};
use subc_protocol::Principal;
use thalamus_harness_archive::SealedPart;

use super::{stream, Sent};
use crate::agent_data::{self as data, cuts, receive::failed};
use crate::runner::closed::files::blocking;
use crate::runner::store::closed_parts::carried::Behind;
use crate::runner::store::Tx;
use crate::runner::{Runner, SessionRecord};
use crate::MODULE_ID;

/// The refusal of a chat whose older messages wouldn't come along.
pub(crate) const NOT_CARRIED: &str = "sealed_history_not_carried";

/// Refuse a cut of the session of `tx` that lacks a part the chat needs. `refs` are the
/// request's own references, `others` the rest of the cut.
pub(crate) fn check_complete(
    tx: &Tx<'_>,
    moves: bool,
    refs: &Refs,
    others: Option<&Refs>,
) -> rusqlite::Result<Result<(), ErrorBody>> {
    let refused = |why: &str| Ok(Err(failed(NOT_CARRIED, why)));
    match (tx.parts_behind()?, others) {
        (Behind::Nothing, _) => Ok(Ok(())),
        (Behind::Unknown, _) => refused(
            "This chat's older messages can't be moved: its records don't name all of their files.",
        ),
        (Behind::Parts(_), _) if !moves => {
            refused("This chat's older messages can't be moved to another computer yet.")
        }
        // A caller that doesn't say what else is in the cut is too old to know of parts.
        (Behind::Parts(_), None) => refused(
            "This chat's older messages aren't in the move: Agents and Projects is too old.",
        ),
        (Behind::Parts(parts), Some(others)) => {
            let held = |part: &SealedPart| {
                super::reference(part)
                    .is_some_and(|part| refs.iter().chain(others.iter()).any(|held| *held == part))
            };
            if parts.iter().all(held) {
                Ok(Ok(()))
            } else {
                refused(
                    "This chat's older messages aren't all in the move yet. Try again in a moment.",
                )
            }
        }
    }
}

pub(crate) fn unknown_part(reference: &Ref) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::UnknownRef(UnknownRefDetail::new(&reference.ref_kind, &reference.r#ref)),
        "the runner does not hold this sealed part",
    )
}

impl Runner {
    /// Whether this runner moves sealed parts to and from other computers.
    pub(crate) fn moves_sealed_parts(&self) -> bool {
        self.moves_sealed_parts.load(Ordering::Relaxed) && self.closed_files().is_some()
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_moves_sealed_parts(&self, moves: bool) {
        self.moves_sealed_parts.store(moves, Ordering::Relaxed);
    }

    /// Fill the container of the held part that `reference` names, for `cut`.
    pub(crate) async fn send_part(
        &self,
        cut: &str,
        reference: &Ref,
    ) -> Result<PreparedItem, ErrorBody> {
        let locator = &reference.r#ref;
        let files = self.closed_files().ok_or_else(|| unknown_part(reference))?;
        let door = self
            .move_receiver
            .get()
            .ok_or_else(|| data::unavailable("the move receiver is not running"))?
            .door();
        let (part, owner, run_by) = self.part_to_send(reference)?;
        let holds = &self.store.cuts.parts;
        holds.at_rest(locator).await;
        // Opening it finds out here, and not on the other computer, that it can't be read.
        files.reader(&part).await.map_err(|error| {
            let why = format!("a sealed part of the chat can't be read: {error}");
            if error.passes() {
                data::unavailable(why)
            } else {
                failed("sealed_part_unreadable", why)
            }
        })?;
        let container = super::container(locator);
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| super::sending(tx, cut, &container))
            .map_err(cuts::store_error)?;
        // A discard that the last move of this part still owes doesn't begin from now on.
        drop(self.part_discards.lock().await);
        let (archive, named) = (files.archive(), part.clone());
        let contents = blocking(move || async move { archive.contents(&named) })
            .await
            .map_err(|error| {
                data::unavailable(format!("a sealed part can't be listed: {error}"))
            })?;
        let archive = files.archive();
        let paths = contents.files.iter().map(|file| {
            let path = archive.file(locator, &file.name);
            path.map(|path| (path, file.clone()))
        });
        let paths = paths
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| data::unavailable(error.to_string()))?;
        let header = stream::Header {
            format: stream::STREAM_FORMAT,
            part,
            session_format: super::write_format(),
            formats: contents.formats,
            keys: contents.keys,
            owner,
            run_by,
            pages: 1,
            files: contents.files,
        };
        let digest = stream::fill(door, &container, &header, paths).await?;
        let sent = Sent { digest };
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| super::put_sent(tx, cut, &container, &sent))
            .map_err(cuts::store_error)?;
        tracing::info!(target: "closed", cut, container, files = header.files.len(),
            bytes = header.files.iter().map(|file| file.len).sum::<u64>(),
            "a sealed part is ready to move to another computer");
        Ok(PreparedItem::new(
            &reference.ref_kind,
            locator,
            container,
            format!("reserved:{MODULE_ID}"),
            sent.digest.end,
            sent.digest.digest,
            header.session_format,
            true,
        ))
    }

    /// The part that `reference` names, the module that owns its chat, and who writes it.
    fn part_to_send(
        &self,
        reference: &Ref,
    ) -> Result<(SealedPart, String, stream::RunBy), ErrorBody> {
        let locator = &reference.r#ref;
        let container = super::container(locator);
        self.store
            .snapshot("", |tx| {
                let Some(found) = tx.closed_part_at(locator)? else {
                    return Ok(Err(unknown_part(reference)));
                };
                let Some(part) = found.reference else {
                    return Ok(Err(unknown_part(reference)));
                };
                if let Some(why) = found.damaged {
                    return Ok(Err(failed(
                        "sealed_part_unreadable",
                        format!("a sealed part of the chat is damaged: {why}"),
                    )));
                }
                let arrived = super::arrived_last(tx.tx, &container)?;
                let mut owner = arrived.map(|arrived| arrived.header.owner);
                for session in tx.closed_part_sessions(&found.part)? {
                    let session = self.store.reading(tx.tx, &session);
                    if let Some(session) = session.session::<SessionRecord>()? {
                        if let Principal::Reserved { module_id } = session.owner.principal {
                            owner = Some(module_id);
                        }
                    }
                }
                let Some(owner) = owner else {
                    return Ok(Err(failed(
                        "sealed_part_owner_unknown",
                        "no record says which module owns a sealed part of the chat",
                    )));
                };
                let run_by = match tx.closed_part_writer(&found.part)? {
                    Some(session) => stream::RunBy::Session(session),
                    None => stream::RunBy::Left,
                };
                Ok(Ok((part, owner, run_by)))
            })
            .map_err(cuts::store_error)?
    }

    /// Confirm that Engram still holds what `prepare` wrote for the part, and answer its end.
    pub(crate) async fn confirm_part(&self, cut: &str, container: &str) -> Result<u64, ErrorBody> {
        let sent = self
            .store
            .cuts
            .db
            .with_read(|conn| super::sent(conn, cut, container))
            .map_err(cuts::store_error)?
            .ok_or_else(|| {
                data::unavailable(
                    "prepare did not record a sealed part's container; abort the cut and prepare again",
                )
            })?;
        let door = self
            .move_receiver
            .get()
            .ok_or_else(|| data::unavailable("the move receiver is not running"))?
            .door();
        let digest = door
            .digest(container, Some(sent.digest.end))
            .await
            .map_err(|error| {
                data::unavailable(format!("Engram {}: {}", error.code, error.message))
            })?;
        if digest.digest != sent.digest.digest {
            return Err(failed(
                "sealed_part_stream_changed",
                "Engram holds other bytes than prepare wrote for a sealed part",
            ));
        }
        Ok(digest.end)
    }

    /// A move was called off: the chats go on sealing into the parts it held.
    pub(crate) fn seal_again(
        &self,
        refs: &Refs,
        only: Option<&std::collections::BTreeSet<String>>,
    ) {
        for locator in super::locators(refs) {
            let writer = self.store.read("", |tx| {
                Ok(match tx.closed_part_at(locator)? {
                    Some(part) => tx.closed_part_writer(&part.part)?,
                    None => None,
                })
            });
            if let Ok(Some(session)) = writer {
                if only.is_some_and(|only| !only.contains(&session)) {
                    continue;
                }
                self.queue_sealing(&session, false);
            }
        }
    }
}
