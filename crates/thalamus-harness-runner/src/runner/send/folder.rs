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

impl Runner {
    /// Refuse a new message to a chat that this runner already has if the chat's folder is gone.
    ///
    /// A chat's first message is left to its launch, which looks for the folder too. A send that
    /// was recorded before is answered from its record. A message that joins a running turn goes
    /// out: that turn started in the folder.
    pub(super) async fn check_folder(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<(), Refusal> {
        let reference = binding.session_ref()?;
        let Some(session) = self.session(&reference)?.map(Box::new) else {
            return Ok(());
        };
        let folder = &session.launch.project_root;
        if folder.is_empty() || session.expired_at.is_some() {
            return Ok(());
        }
        match self.host_for(&session) {
            Ok(host) if host.folder_is_gone(folder).await => {}
            _ => return Ok(()),
        }
        // Everything below is only asked when the folder is gone.
        session.check_released()?;
        // A chat that is being moved or brought back from the backup has a reason of its own, and
        // still names the other computer's folder.
        drop(self.move_activity(&reference, crate::agent_data::freeze::Work::Write)?);
        if self.admitted_run(&reference)?.is_some() {
            return Ok(());
        }
        if let Some(send_id) = params["send_id"].as_str() {
            if self
                .existing_send(binding, Some(&session), send_id)?
                .is_some()
            {
                return Ok(());
            }
        }
        tracing::info!(target: "runner", session = %reference, folder = %folder,
            "a message is refused: the chat's folder isn't on this computer");
        Err(missing(
            &format!("This chat's folder isn't on this computer: {folder}"),
            Some(folder),
        ))
    }
}
