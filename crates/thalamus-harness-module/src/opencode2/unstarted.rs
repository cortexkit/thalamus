//! Putting an imported chat into the person's project folder before its first start.

use super::*;
use crate::runner::host::same_folder;

impl Opencode2Host {
    pub(super) async fn move_recorded_session(
        &self,
        session: &crate::runner::SessionRecord,
        folder: &std::path::Path,
    ) -> Result<crate::runner::host::FolderPlacement, crate::Error> {
        use crate::runner::{host::FolderPlacement, store::harness_content::ContentLocator};
        let Some(ContentLocator::Opencode2 {
            session: native, ..
        }) = &session.content
        else {
            return Err("the record names no OpenCode session".into());
        };
        let folder = folder.to_str().ok_or("the working folder isn't UTF-8")?;
        self.server_for_content(session.content.as_ref())?
            .put_in_folder(native, folder)
            .await
            .map_err(|why| why.to_string())?;
        Ok(FolderPlacement {
            place: None,
            journal_header_bytes: None,
            after_commit: None,
        })
    }

    /// Move the idle session `native` to `folder` on the server. The move
    /// stores a message that the model sees, so a session that is there already isn't moved.
    pub(super) async fn put_in_folder(&self, native: &str, folder: &str) -> Result<(), Value> {
        let _activity = self.activity();
        let client = self.client().await?;
        if same_folder(&directory(&client, native).await?, folder).await {
            return Ok(());
        }
        client
            .move_session(native, folder)
            .await
            .map_err(|error| refusal("host_unavailable", error))?;
        // A session that is busy after all is moved later, or never.
        if !same_folder(&directory(&client, native).await?, folder).await {
            return Err(refusal(
                "host_unavailable",
                "OpenCode 2 left the imported chat in its old folder",
            ));
        }
        Ok(())
    }
}

async fn directory(client: &Client, native: &str) -> Result<String, Value> {
    client
        .session(native)
        .await
        .map_err(|error| refusal("host_unavailable", error))?
        .and_then(|info| Some(info["location"]["directory"].as_str()?.to_owned()))
        .ok_or_else(|| {
            refusal(
                "host_unavailable",
                "OpenCode 2 doesn't have the imported chat",
            )
        })
}
