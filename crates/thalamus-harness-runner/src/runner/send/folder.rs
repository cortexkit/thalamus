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
    #[cfg(any(test, feature = "test-seams", feature = "test-support"))]
    pub fn look_for_folders(&self, look: fn(&str) -> bool) {
        *self.folder_look.write().unwrap() = look;
    }

    /// The folder of the chat that `binding` names, if this runner has the chat and the folder is
    /// gone. A drive can take its time to answer, so this is asked without the chat's lock.
    pub(super) async fn gone_folder(&self, binding: &Binding) -> Result<Option<String>, Refusal> {
        let session = self.session(&binding.session_ref()?)?;
        let folder = session.map(|session| session.launch.project_root.clone());
        let Some(folder) = folder.filter(|folder| !folder.is_empty()) else {
            return Ok(None);
        };
        Ok(self.folder_is_gone(&folder).await.then_some(folder))
    }

    /// Whether `folder` isn't on this computer, or is no folder. Asked without a chat's lock too.
    pub(in crate::runner) async fn folder_is_gone(&self, folder: &str) -> bool {
        let look = *self.folder_look.read().unwrap_or_else(|p| p.into_inner());
        is_gone(folder, look).await
    }

    /// Refuse a new message to `session` when its folder is `gone`, unless it steers a turn that
    /// runs (`active`): that turn started in the folder. One that only may ride on that turn's
    /// tool results starts a turn of its own when there are none.
    ///
    /// A chat's first message is left to its launch, which looks for the folder too.
    pub(super) fn check_folder(
        &self,
        reference: &str,
        session: &SessionRecord,
        gone: Option<&str>,
        active: bool,
        delivery: &str,
        ordered: Option<&delivery::OrderedSend>,
    ) -> Result<(), Refusal> {
        let folder = &session.launch.project_root;
        if gone != Some(folder) {
            return Ok(());
        }
        use cortexkit_role_llm_runner::delivery_order::Mode;
        let steers = ordered.map_or(delivery == "steer", |order| {
            order.modes.contains(&Mode::Steer)
        });
        if active && steers {
            return Ok(());
        }
        tracing::info!(target: "runner", session = %reference, folder = %folder,
            "a message is refused: the chat's folder isn't on this computer");
        Err(chat_folder_missing(folder))
    }
}
