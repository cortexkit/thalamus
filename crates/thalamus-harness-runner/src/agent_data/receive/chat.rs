//! Moves of a chat that its agent keeps in a database of its own
//! ([`crate::agent_streams::journal`]): where a moved-in chat goes, how it is written, and
//! how the written chat is checked against its cut.
//!
//! A moved-in chat gets the folder named by its conversation's id. A copy that this computer
//! closed before stays where it was: a return that brings a longer history sets that folder
//! aside, by a rename, and never deletes it.
use super::{digest_mismatch, failed, host::Connected, spool, stage, ErrorBody, Host, Pending};
use crate::agent_streams::journal::{write, ChatFolders, Facts};
use std::path::PathBuf;
use std::sync::Arc;

pub struct ChatHost(pub Arc<dyn ChatFolders>);

impl ChatHost {
    /// The version a chat would be started with now, when the computer has one.
    pub(super) async fn installed(&self) -> Result<Option<String>, ErrorBody> {
        self.0.version().await.map_err(stage::io_error)
    }
}

#[async_trait::async_trait]
impl Host for ChatHost {
    async fn connect(&self) -> Result<Connected, ErrorBody> {
        let version = self.installed().await?.ok_or_else(|| {
            failed(
                "receiver_harness_missing",
                "the receiver has no program to start the chat's agent with",
            )
        })?;
        self.0.prepare().await?;
        Ok(Connected::Chat(Connection {
            host: self.0.clone(),
            version,
        }))
    }
}

pub struct Connection {
    host: Arc<dyn ChatFolders>,
    pub(super) version: String,
}

impl Connection {
    pub(super) fn target(&self, pending: &Pending) -> Result<Chat, ErrorBody> {
        Ok(Chat {
            place: self.host.root().join(&pending.native),
            host: self.host.clone(),
            native: pending.native.clone(),
            closed: pending.closed_chat.clone(),
        })
    }
}

/// One chat of a move at this computer.
#[derive(Clone)]
pub struct Chat {
    host: Arc<dyn ChatFolders>,
    native: String,
    /// The folder the move gives it.
    place: PathBuf,
    /// The database of the copy this computer closed.
    closed: Option<PathBuf>,
}

impl Chat {
    #[cfg(test)]
    pub(crate) fn for_test(
        host: Arc<dyn ChatFolders>,
        native: &str,
        closed: Option<PathBuf>,
    ) -> Self {
        Self {
            place: host.root().join(native),
            host,
            native: native.into(),
            closed,
        }
    }

    /// The database of the chat in the folder the move gives it.
    pub(super) fn place_file(&self) -> Result<PathBuf, ErrorBody> {
        self.host
            .journal(&self.place, &self.native)
            .map_err(|why| failed("invalid_cut_stream", why))
    }

    fn occupied(&self) -> Result<bool, ErrorBody> {
        match self.place.symlink_metadata() {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(stage::io_error(error)),
        }
    }

    /// Whether the chat is here: moved in, or still as this computer closed it.
    pub(crate) fn present(&self) -> Result<bool, ErrorBody> {
        self.place_file()?;
        if self.occupied()? {
            return Ok(true);
        }
        let Some(file) = &self.closed else {
            return Ok(false);
        };
        match file.metadata() {
            Ok(metadata) => Ok(metadata.is_file()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(stage::io_error(error)),
        }
    }

    pub(crate) fn write(
        &self,
        info: &[u8],
        records: &spool::RecordSpool,
        replace: bool,
    ) -> Result<(), ErrorBody> {
        if self.occupied()? && !replace {
            return Err(super::journal::occupied());
        }
        let earlier = self
            .closed
            .as_ref()
            .filter(|_| replace)
            .and_then(|file| self.host.folder(file))
            .filter(|folder| *folder != self.place);
        write::write(
            &write::Order {
                host: self.host.as_ref(),
                native: &self.native,
                place: &self.place,
                earlier: earlier.as_deref(),
                info,
            },
            &mut spool::lock(records),
        )
        .map(|_| ())
        .map_err(refused)
    }

    /// Check the chat that is here against `records`: the moved-in one once it is written,
    /// before that the copy this computer closed.
    pub(crate) fn verify(
        &self,
        info: &[u8],
        records: &spool::RecordSpool,
        newest: Option<&str>,
    ) -> Result<(), ErrorBody> {
        let folder = match &self.closed {
            Some(file) if !self.occupied()? => self
                .host
                .folder(file)
                .ok_or_else(super::journal::occupied)?,
            _ => self.place.clone(),
        };
        let bad = |why: String| failed("invalid_cut_stream", why);
        let facts = Facts::decode(info).map_err(bad)?;
        let source = self
            .host
            .source(&folder, &self.native, &facts.host)
            .map_err(bad)?;
        write::matches(self.host.as_ref(), &source, records).map_err(refused)?;
        let Some(newest) = newest else {
            return Ok(());
        };
        let held = match self.host.step(&self.native, newest) {
            Some(key) => spool::lock(records)
                .contains(&crate::agent_streams::journal::record_id(
                    self.host.steps(),
                    &key,
                ))
                .map_err(stage::io_error)?,
            None => false,
        };
        if !held {
            return Err(digest_mismatch(
                "native_digest_mismatch",
                "the chat does not hold the cut's newest indexed entry",
            ));
        }
        Ok(())
    }
}

pub(super) fn refused(why: write::Refused) -> ErrorBody {
    match why.code {
        write::DIFFERS => digest_mismatch("native_digest_mismatch", why.message),
        write::IO => stage::io_error(why.message),
        _ => failed(why.code, why.message),
    }
}
