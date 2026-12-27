use super::{Journal, JournalError, Span};
use serde_json::Value;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

const CHUNK: usize = 64 * 1024;
// A single message can contain inline media. Leave room for the journal's JSON framing
// and escaping over the gateway's 64 MiB request limit.
pub(super) const LINE_LIMIT: usize = 128 * 1024 * 1024;

pub(super) fn unreadable(error: io::Error) -> JournalError {
    JournalError::Unreadable(error.to_string())
}

fn not_regular() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "journal_file_not_regular: session_file must be a regular file without links",
    )
}

pub(super) fn open_regular(path: &Path) -> io::Result<File> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if let Some(folder) = crate::claude_code::process::session_folder(path) {
        use rustix::fs::{open, openat, statat, AtFlags, FileType, Mode, OFlags};

        // The host writes below its private session folder. Open each of those
        // directories relative to the previous descriptor, without following links.
        let dir_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let dir_error = |error| match error {
            rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR => not_regular(),
            other => io::Error::from(other),
        };
        let mut dir = open(&folder, dir_flags, Mode::empty()).map_err(dir_error)?;
        let relative = path
            .strip_prefix(&folder)
            .expect("session folder is a prefix");
        for parent in relative
            .parent()
            .expect("session file has a project directory")
            .components()
        {
            dir = openat(&dir, parent.as_os_str(), dir_flags, Mode::empty()).map_err(dir_error)?;
        }
        let name = relative.file_name().expect("session file has a name");
        let stat = statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
            return Err(not_regular());
        }
        let flags = OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let file = File::from(openat(&dir, name, flags, Mode::empty()).map_err(dir_error)?);
        return check_regular(file);
    }

    // Also used for fixtures whose paths don't use Claude Code's directory layout.
    let metadata = path.symlink_metadata()?;
    if !is_regular(&metadata) {
        return Err(not_regular());
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    check_regular(options.open(path)?)
}

fn is_regular(metadata: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return false;
        }
    }
    metadata.is_file()
}

fn check_regular(file: File) -> io::Result<File> {
    if !is_regular(&file.metadata()?) {
        return Err(not_regular());
    }
    Ok(file)
}

/// A provider reply has the same id in the native file and in the runner. User
/// entries, in contrast, are named by their merged body's hash and repeat number;
/// a native row's UUID does not identify that runner entry.
pub(in crate::claude_code) fn restored_tail_id(
    path: &Path,
    excluded: &std::collections::BTreeSet<String>,
) -> Result<Option<String>, thalamus_harness::read_surface::ReadError> {
    use thalamus_harness::read_surface::ReadError;
    let passing = |_| ReadError::TransportUnavailable;
    let mut file = open_regular(path).map_err(passing)?;
    let length = file.metadata().map_err(passing)?.len();
    if length == 0 {
        return Ok(None);
    }
    let mut bytes = 256 << 10;
    const LIMIT: u64 = 32 << 20;
    loop {
        let start = length.saturating_sub(bytes);
        file.seek(SeekFrom::Start(start)).map_err(passing)?;
        let mut tail = vec![0; (length - start) as usize];
        file.read_exact(&mut tail).map_err(passing)?;
        if !tail.ends_with(b"\n") {
            return Err(ReadError::TransportUnavailable);
        }
        let complete = if start == 0 {
            tail.as_slice()
        } else {
            tail.iter()
                .position(|&byte| byte == b'\n')
                .map_or(&[][..], |at| &tail[at + 1..])
        };
        for line in complete
            .rsplit(|&byte| byte == b'\n')
            .filter(|line| !line.is_empty())
        {
            let row: Value = serde_json::from_slice(line).map_err(|_| ReadError::Unsupported)?;
            let kind = row["type"].as_str();
            if !matches!(kind, Some("user" | "assistant"))
                || row["isSidechain"] == true
                || row["isMeta"] == true
            {
                continue;
            }
            let message = &row["message"];
            if kind != Some("assistant") || message["model"] == "<synthetic>" {
                return Err(ReadError::Unsupported);
            }
            let id = message["id"]
                .as_str()
                .filter(|id| id.starts_with("msg_"))
                .ok_or(ReadError::Unsupported)?;
            if !excluded.contains(id) {
                return Ok(Some(id.to_owned()));
            }
        }
        if start == 0 || bytes == LIMIT {
            return Err(ReadError::Unsupported);
        }
        bytes *= 2;
    }
}

impl Journal {
    pub(super) fn read_appended(&mut self) -> Result<bool, JournalError> {
        let mut file = match open_regular(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(unreadable(error)),
        };
        let size = file.metadata().map_err(unreadable)?.len();
        let start = self.read_to;
        if size < start {
            return Err(JournalError::Changed(format!(
                "the file is {size} bytes, shorter than the {start} already read"
            )));
        }
        if size == start {
            return Ok(false);
        }

        file.seek(SeekFrom::Start(start)).map_err(unreadable)?;
        // Read only the snapshot visible at open. A writer appending faster than the
        // reader cannot extend this pass, and an incomplete row is revisited next time.
        let mut reader = BufReader::with_capacity(CHUNK, file.take(size - start));
        let mut partial = Vec::new();
        loop {
            let bytes = reader.fill_buf().map_err(unreadable)?;
            if bytes.is_empty() {
                break;
            }
            for part in bytes.split_inclusive(|byte| *byte == b'\n') {
                let complete = part.strip_suffix(b"\n");
                let payload = complete.unwrap_or(part);
                let len = partial.len() + payload.len();
                if len > LINE_LIMIT {
                    return Err(JournalError::Unreadable(format!(
                        "journal_line_too_large: session_file line at byte {} exceeds {LINE_LIMIT} bytes",
                        self.read_to
                    )));
                }
                if complete.is_none() {
                    if partial.capacity() == 0 {
                        partial.reserve_exact(CHUNK);
                    }
                    partial.extend_from_slice(payload);
                    continue;
                }
                let span = Span {
                    offset: self.read_to,
                    len: len as u32,
                };
                if partial.is_empty() {
                    self.take_line(payload, span);
                } else {
                    partial.extend_from_slice(payload);
                    self.take_line(&partial, span);
                    partial.clear();
                }
                self.lines += 1;
                self.read_to += len as u64 + 1;
                self.grown = true;
            }
            let read = bytes.len();
            reader.consume(read);
        }
        Ok(self.read_to != start)
    }

    /// Run a refresh on the blocking pool without releasing the journal lock between
    /// indexing the new rows and the caller's use of them.
    pub(crate) async fn refresh_locked(
        mut journal: tokio::sync::OwnedMutexGuard<Self>,
    ) -> Result<
        (
            tokio::sync::OwnedMutexGuard<Self>,
            Result<bool, JournalError>,
        ),
        JournalError,
    > {
        tokio::task::spawn_blocking(move || {
            let refreshed = journal.refresh();
            (journal, refreshed)
        })
        .await
        .map_err(|_| JournalError::Unreadable("journal_refresh_failed: session_file".into()))
    }

    pub(crate) async fn refreshed(
        journal: tokio::sync::OwnedMutexGuard<Self>,
    ) -> Result<tokio::sync::OwnedMutexGuard<Self>, JournalError> {
        let (journal, refreshed) = Self::refresh_locked(journal).await?;
        refreshed.map(|_| journal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::Arc;

    #[test]
    fn restored_tail_finds_a_provider_reply_behind_long_metadata_but_not_behind_a_prompt() {
        use thalamus_harness::read_surface::ReadError;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let mut file = File::create(&path).unwrap();
        // A bad line before the tail must not be read. The metadata after the reply
        // is longer than the initial read, so the scan needs to widen once.
        writeln!(file, "{}", "x".repeat(1 << 20)).unwrap();
        writeln!(
            file,
            "{}",
            serde_json::json!({"type":"assistant","message":{"id":"msg_reply"}})
        )
        .unwrap();
        writeln!(
            file,
            "{}",
            serde_json::json!({"type":"system","opaque":"x".repeat(300 << 10)})
        )
        .unwrap();
        let excluded = Default::default();
        assert_eq!(
            restored_tail_id(&path, &excluded).unwrap().as_deref(),
            Some("msg_reply")
        );
        writeln!(file, "{}", serde_json::json!({"type":"user","uuid":"not-the-runner-id","message":{"content":"new prompt"}})).unwrap();
        assert_eq!(
            restored_tail_id(&path, &excluded),
            Err(ReadError::Unsupported)
        );
    }

    #[test]
    fn journal_refuses_an_oversized_line_without_advancing_past_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let mut file = File::create(&path).unwrap();
        file.write_all(b"{}\n").unwrap();
        // An unfinished row must also stay within the limit, even in a sparse file.
        file.set_len(3 + LINE_LIMIT as u64 + 1).unwrap();
        let mut journal = Journal::new(path);
        let error = journal.refresh().unwrap_err().to_string();
        assert!(
            error.contains("journal_line_too_large: session_file line at byte 3"),
            "{error}"
        );
        assert_eq!(journal.read_through(), 3);
        assert_eq!(journal.lines, 1);
    }

    #[test]
    fn journal_joins_rows_across_chunks_and_waits_for_the_newline() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let mut file = File::create(&path).unwrap();
        let row = serde_json::to_vec(&serde_json::json!({
            "type": super::super::PROMPT_SNAPSHOT,
            "systemPrompt": ["a".repeat(CHUNK * 2)],
        }))
        .unwrap();
        file.write_all(&row).unwrap();
        let mut journal = Journal::new(path);
        assert!(!journal.refresh().unwrap());
        assert_eq!(journal.read_through(), 0);
        file.write_all(b"\n{}\n").unwrap();
        assert!(journal.refresh().unwrap());
        assert_eq!(journal.lines, 2);
        assert_eq!(journal.read_through(), row.len() as u64 + 4);
    }

    #[test]
    fn journal_refuses_a_link_at_the_session_file_for_refresh_and_readback() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let target = dir.path().join("other.jsonl");
        std::fs::write(&target, b"{}\n").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(target, &path).unwrap();
        #[cfg(windows)]
        std::os::windows::fs::symlink_file(target, &path).unwrap();

        let mut journal = Journal::new(path);
        for error in [journal.refresh().unwrap_err(), journal.open().unwrap_err()] {
            assert!(
                error
                    .to_string()
                    .contains("journal_file_not_regular: session_file"),
                "{error}"
            );
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn journal_refuses_a_link_in_the_host_owned_project_path() {
        let dir = tempfile::tempdir().unwrap();
        let path =
            crate::claude_code::process::session_file(dir.path(), dir.path(), uuid::Uuid::nil());
        let project = path.parent().unwrap();
        std::fs::create_dir_all(project.parent().unwrap()).unwrap();
        let other = tempfile::tempdir().unwrap();
        std::fs::write(other.path().join(path.file_name().unwrap()), b"{}\n").unwrap();
        std::os::unix::fs::symlink(other.path(), project).unwrap();
        let error = Journal::new(path).refresh().unwrap_err().to_string();
        assert!(
            error.contains("journal_file_not_regular: session_file"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn journal_refresh_runs_off_the_async_executor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        std::fs::write(&path, b"{}\n").unwrap();
        let caller = std::thread::current().id();
        let journal = Journal::new(path).noting_reads(Arc::new(move || {
            assert_ne!(
                std::thread::current().id(),
                caller,
                "journal refresh ran on the executor"
            );
            None
        }));
        let journal = Arc::new(tokio::sync::Mutex::new(journal));
        assert_eq!(
            Journal::refreshed(journal.lock_owned().await)
                .await
                .unwrap()
                .read_through(),
            3
        );
    }
}
