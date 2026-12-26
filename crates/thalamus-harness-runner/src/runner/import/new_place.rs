//! The first start of an imported chat in another folder than it was installed in.
//!
//! A chat is installed under the folder that its source names. That folder can have been renamed
//! or moved since, be a subfolder or a git worktree of the project, or the person puts the chat
//! into another project on the import page. Nobody has worked in the chat before its first start,
//! and only prefrontal can start it, so the folder that the start's scope names is the right one.
//! The host puts the chat there first, and then the runner records it. A start that was cut off
//! in between does both again.

use crate::runner::{
    host::same_folder,
    send::{folder::chat_folder_missing, launch_refusal},
    session_lock::SessionGuard,
    Binding, Refusal, Runner,
};

use super::admission::NewPlace;

#[cfg(test)]
mod tests;

impl Runner {
    /// Put the imported chat `reference`, if it waits for its first start in another folder than
    /// `binding` names, into that one. The host isn't asked when both name the same folder, one
    /// of them through a symbolic link; the runner then records only the new name. The folders
    /// are looked at, and the host asked, without the session's lock.
    pub(in crate::runner) async fn put_import_in_place(
        &self,
        binding: &Binding,
        reference: &str,
        guard: &mut Option<SessionGuard>,
    ) -> Result<(), Refusal> {
        let place = self
            .unadopted_import(reference)?
            .and_then(|imported| imported.new_place(binding));
        let Some(NewPlace { native, from, to }) = place else {
            return Ok(());
        };
        let host = self.host_for_harness(binding.harness())?;
        self.session_io_host(reference, guard, async {
            if self.folder_is_gone(&to).await {
                return Err(chat_folder_missing(&to));
            }
            if same_folder(&from, &to).await {
                return Ok(());
            }
            host.move_unstarted(reference, &native, &to)
                .await
                .map_err(|reply| launch_refusal(reply, &[]))
        })
        .await??;
        // The chat can have been deleted while the lock was released.
        let recorded = self.store.write(reference, |tx| {
            tx.tx.execute(
                "UPDATE thalamus_import_installed SET folder=?2 WHERE session_ref_new=?1
                 AND EXISTS (SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
                [reference, &to],
            )
        })?;
        if recorded == 0 {
            return Err(Refusal::transient(
                "the imported chat changed while it was put into its folder",
            ));
        }
        tracing::info!(target: "runner", session = %reference, %from, %to,
            "an imported chat starts in another folder than it was imported from");
        Ok(())
    }
}
