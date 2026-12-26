//! Putting an imported chat into the person's project folder before its first start.
//!
//! Pi works in the folder that the first line of its session file names. The imported chat's
//! file lies in the module's own data folder, and nothing keeps a place in it by bytes before a
//! Pi has opened it.

use super::*;
use crate::{agent_data::receive::journal::pi_header, pi_hosted::sessions::plan_paths, private_fs};
use std::io::{self, BufRead, BufReader, Write};

impl PiHeadHost {
    /// Make the session file of the chat `reference`, which has never run here, name `folder`.
    pub(super) async fn put_journal_in_folder(
        &self,
        reference: &str,
        folder: &str,
    ) -> Result<(), Value> {
        let unavailable =
            |why: String| json!({"ok": false, "error": "host_unavailable", "message": why});
        let supervisor = self
            .session_supervisor()
            .ok_or_else(|| unavailable("no Pi can be started for the imported chat".into()))?;
        supervisor.await_startup().await?;
        let paths = plan_paths(supervisor.data(), reference)
            .map_err(|error| unavailable(error.to_string()))?;
        // A Pi of a start that was refused must not write to the file while it is replaced.
        supervisor
            .settle_unstarted(&paths)
            .await
            .map_err(unavailable)?;
        let folder = folder.to_owned();
        tokio::task::spawn_blocking(move || name_folder(&paths.session_file, &folder))
            .await
            .map_err(|error| error.to_string())
            .and_then(|written| written.map_err(|error| error.to_string()))
            .map_err(|why| {
                unavailable(format!(
                    "the imported chat's session file couldn't be put into its folder: {why}"
                ))
            })
    }
}

/// Make the first line of the session file `journal` name `folder`. All other bytes stay as they
/// are, and a file that names the folder already isn't written.
fn name_folder(journal: &Path, folder: &str) -> io::Result<()> {
    let mut source = BufReader::new(private_fs::open_regular(journal)?);
    let mut header = Vec::new();
    source.read_until(b'\n', &mut header)?;
    let before = header.clone();
    pi_header(&before, folder)
        .map_err(|error| io::Error::other(error.message))?
        .apply(&mut header);
    if header == before {
        return Ok(());
    }
    let parent = journal.parent().expect("a planned journal has a folder");
    let mut staged = private_fs::temp_file_in(parent)?;
    staged.write_all(&header)?;
    io::copy(&mut source, &mut staged)?;
    staged.as_file().sync_all()?;
    // Windows doesn't replace a file that is open.
    drop(source);
    staged.persist(journal).map_err(|error| error.error)?;
    thalamus_harness::files::sync_dir(parent)
}

#[cfg(test)]
mod tests {
    use super::*;

    const REST: &str = "{\"id\":\"a\",  \"cwd\":\"/made-up/old\"}\n{\"torn";

    #[test]
    fn only_the_folder_in_the_first_line_of_an_imported_journal_changes() {
        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("session.jsonl");
        let header = |folder: &str| {
            format!(
                "{{\"type\":\"session\", \"z\":1,\"version\":3,\"id\":\"n\",\"cwd\":\"{folder}\",\"a\":2}}\n"
            )
        };
        std::fs::write(&journal, header("/made-up/old") + REST).unwrap();
        name_folder(&journal, "/made-up/a longer new folder").unwrap();
        let moved = header("/made-up/a longer new folder") + REST;
        assert_eq!(std::fs::read_to_string(&journal).unwrap(), moved);

        // Asked again, it leaves the file alone.
        let mut permissions = std::fs::metadata(&journal).unwrap().permissions();
        let written = std::fs::metadata(&journal).unwrap().modified().unwrap();
        permissions.set_readonly(true);
        std::fs::set_permissions(&journal, permissions).unwrap();
        name_folder(&journal, "/made-up/a longer new folder").unwrap();
        let after = std::fs::metadata(&journal).unwrap();
        assert_eq!(after.modified().unwrap(), written);
        assert!(after.permissions().readonly(), "the file was replaced");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn a_file_without_pis_first_line_is_left_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("session.jsonl");
        for bytes in [
            "",
            REST,
            "{\"type\":\"session\",\"version\":3,\"cwd\":\"/old\"}",
        ] {
            std::fs::write(&journal, bytes).unwrap();
            assert!(name_folder(&journal, "/new").is_err(), "{bytes}");
            assert_eq!(std::fs::read_to_string(&journal).unwrap(), bytes);
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        }
    }
}
