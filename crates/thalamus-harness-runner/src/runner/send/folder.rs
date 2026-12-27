//! A message to a chat whose project folder isn't on this computer: the person renamed or moved
//! it, or the drive it lies on isn't connected.
//!
//! No harness can run a turn there. The message is refused before anything of it is stored, so
//! it stays with whoever sent it, and the chat goes on once the folder is back.

use super::*;

/// The refusal of a message, or of a chat's start, because `folder` isn't there.
pub(super) fn missing(message: &str, folder: Option<&str>) -> Refusal {
    let mut detail = json!({"field": "scope", "problem": "workdir_missing"});
    if let Some(folder) = folder {
        detail["path"] = json!(folder);
    }
    Refusal::new(errors::INVALID_PARAMS, message, Some(detail))
}

/// [`missing`] for a chat that is there already, or was imported, and works in `folder`.
pub(in crate::runner) fn chat_folder_missing(folder: &str) -> Refusal {
    missing(
        &format!("This chat's folder isn't on this computer: {folder}"),
        Some(folder),
    )
}

/// How a runner looks whether a folder isn't there ([`not_there`]). Tests whose chats have
/// made-up folders set their own ([`Runner::look_for_folders`]).
pub(in crate::runner) type FolderLook = fn(&str) -> bool;

/// How long a look waits for a drive.
pub(in crate::runner) const LOOK_TIME: std::time::Duration = std::time::Duration::from_secs(2);

/// Whether `folder` isn't there, or is no folder. One that can't be looked into counts as there:
/// a turn in it then says what is wrong.
pub(in crate::runner) fn not_there(folder: &str) -> bool {
    use std::io::ErrorKind::{NotADirectory, NotFound};
    match std::fs::metadata(folder) {
        Ok(found) => !found.is_dir(),
        Err(error) => matches!(error.kind(), NotFound | NotADirectory),
    }
}

/// `look`, off the runtime's threads. A drive that doesn't answer in time counts as there.
async fn is_gone(folder: &str, look: FolderLook) -> bool {
    let folder = folder.to_owned();
    let looked = tokio::task::spawn_blocking(move || look(&folder));
    matches!(tokio::time::timeout(LOOK_TIME, looked).await, Ok(Ok(true)))
}

impl Runner {
    pub(super) async fn direct_workdir(
        &self,
        reference: &str,
        guard: &mut Option<super::super::session_lock::SessionGuard>,
        binding: Option<&Binding>,
        session: &SessionRecord,
    ) -> Result<Option<Box<SessionRecord>>, Refusal> {
        use super::super::follows_folder::FolderStart;
        match Box::pin(self.prepare_workdir(reference, guard, binding, session, true)).await? {
            FolderStart::Ready(placed) => Ok(placed),
            FolderStart::NoRule => {
                let gone = self
                    .session_io_host(reference, guard, self.gone_folder(Some(session)))
                    .await?;
                check(reference, session, gone.as_deref())?;
                Ok(None)
            }
            FolderStart::Ended => Err(super::super::unowned::not_registered()),
            FolderStart::Unknown => Err(Refusal::transient(
                "the scope's working folder isn't known yet",
            )),
            FolderStart::Waiting => Err(Refusal::transient(
                "the session isn't ready to start work in its folder",
            )),
        }
    }

    #[cfg(any(test, feature = "test-seams", feature = "test-support"))]
    pub fn look_for_folders(&self, look: fn(&str) -> bool) {
        *self.folder_look.write().unwrap() = look;
    }

    /// The folder of the chat `session`, if there is a chat and its folder is gone. A drive can
    /// take its time to answer, so this is asked without the chat's lock.
    pub(super) async fn gone_folder(&self, session: Option<&SessionRecord>) -> Option<String> {
        let folder = &session?.launch.project_root;
        if folder.is_empty() {
            return None;
        }
        self.folder_is_gone(folder).await.then(|| folder.clone())
    }

    /// Whether `folder` isn't on this computer, or is no folder. Asked without a chat's lock too.
    pub(in crate::runner) async fn folder_is_gone(&self, folder: &str) -> bool {
        let look = *self.folder_look.read().unwrap_or_else(|p| p.into_inner());
        is_gone(folder, look).await
    }
}

/// Refuse a new message to `session` when its folder is `gone`.
///
/// A chat's first message is left to its launch, which looks for the folder too.
pub(super) fn check(
    reference: &str,
    session: &SessionRecord,
    gone: Option<&str>,
) -> Result<(), Refusal> {
    let folder = &session.launch.project_root;
    if gone != Some(folder) {
        return Ok(());
    }
    tracing::info!(target: "runner", session = %reference, folder = %folder,
        "a message is refused: the chat's folder isn't on this computer");
    Err(chat_folder_missing(folder))
}
