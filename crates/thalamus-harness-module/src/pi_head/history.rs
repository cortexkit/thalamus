//! Pi's native history positions and raw entries. The shared runner history
//! adapter must carry these positions opaquely rather than invent OpenCode rows.
use super::*;
use std::path::PathBuf;
use thalamus_harness_pi::history::{self as journal, Cursor, Entry, HistoryReader, Page};

#[derive(Clone)]
pub(super) struct Binding {
    path: PathBuf,
    first_entry_id: String,
}

#[derive(Debug)]
pub enum Error {
    Read(ReadError),
    Journal(journal::Error),
    Task(tokio::task::JoinError),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read(error) => write!(f, "Pi history unavailable: {error:?}"),
            Self::Journal(error) => error.fmt(f),
            Self::Task(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for Error {}
impl From<journal::Error> for Error {
    fn from(error: journal::Error) -> Self {
        Self::Journal(error)
    }
}
impl From<tokio::task::JoinError> for Error {
    fn from(error: tokio::task::JoinError) -> Self {
        Self::Task(error)
    }
}

pub(super) fn read_error(error: Error) -> ReadError {
    match error {
        Error::Read(error) => error,
        Error::Journal(journal::Error::InvalidLimit) => ReadError::InvalidLimit,
        Error::Journal(journal::Error::EntryTooLarge) => ReadError::EntryTooLarge,
        // The legacy Host trait has no cursor-expired variant. Native callers
        // retain that distinction through read_history_page's typed error.
        _ => ReadError::TransportUnavailable,
    }
}

fn anchor(reader: &mut HistoryReader, binding: &Binding) -> Result<Cursor, journal::Error> {
    reader
        .cursor(&binding.first_entry_id)?
        .ok_or(journal::Error::CursorExpired)
}

impl PiHeadHost {
    /// Bind the extension-reported journal and the first entry of its retained
    /// window. Update the anchor when compaction drops the window's prefix or Pi
    /// switches branches. Only the path and id are stored in memory; no file is
    /// opened for writing and no history cache is built.
    /// Reattachment clears the binding; the open route must supply it again.
    pub fn bind_history_file(
        &self,
        key: &str,
        session: &SessionId,
        path: impl Into<PathBuf>,
        first_entry_id: impl Into<String>,
    ) -> Result<(), ReadError> {
        let mut attached = self.attached.lock().unwrap();
        let current = attached
            .get_mut(key)
            .filter(|current| &current.session == session)
            .ok_or(ReadError::SessionGone)?;
        let first_entry_id = first_entry_id.into();
        if first_entry_id.is_empty() {
            return Err(ReadError::TransportUnavailable);
        }
        current.history = Some(Binding {
            path: path.into(),
            first_entry_id,
        });
        Ok(())
    }

    fn history_binding(&self, key: &str, session: &SessionId) -> Result<Binding, Error> {
        let attached = self.attached.lock().unwrap();
        let current = attached
            .get(key)
            .filter(|current| &current.session == session)
            .ok_or(Error::Read(ReadError::SessionGone))?;
        current
            .history
            .clone()
            .ok_or(Error::Read(ReadError::Unsupported))
    }

    /// Native backward paging with raw Pi rows and serializable offset cursors.
    /// File I/O is off the async runtime and never on the model-step path.
    pub async fn read_history_page(
        &self,
        key: &str,
        session: &SessionId,
        before: Option<&str>,
        limit: usize,
    ) -> Result<Page, Error> {
        let binding = self.history_binding(key, session)?;
        let session = session.0.clone();
        let before = before.map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            let mut reader = HistoryReader::open(&binding.path, &session)?;
            let cursor = match before {
                Some(before) => serde_json::from_str::<Cursor>(&before)
                    .map_err(|_| journal::Error::CursorExpired)?,
                None => anchor(&mut reader, &binding)?,
            };
            reader.page(&cursor, limit)
        })
        .await?
        .map_err(Error::from)
    }

    pub async fn read_history_message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Entry>, Error> {
        let binding = self.history_binding(key, session)?;
        let session = session.0.clone();
        let mid = mid.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut reader = HistoryReader::open(&binding.path, &session)?;
            let anchor = anchor(&mut reader, &binding)?;
            reader.message(&anchor, &mid)
        })
        .await?
        .map_err(Error::from)
    }

    /// Resolve a surviving message to the native cursor accepted by history_page.
    pub async fn history_position(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<String>, Error> {
        self.read_history_message(key, session, mid)
            .await?
            .map(|entry| {
                serde_json::to_string(&entry.cursor)
                    .map_err(|_| Error::Journal(journal::Error::InvalidEntry))
            })
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    const KEY: &str = "pi-history-host-key";
    const REFERENCE: &str = "pi-history-runner-ref";
    struct Fixture {
        dir: tempfile::TempDir,
        host: PiHeadHost,
        session: SessionId,
    }
    fn model() -> Model {
        Model {
            model: OpenModel {
                provider: "test".into(),
                id: "reported".into(),
            },
            context_window: 1000,
            max_output_tokens: Some(200),
        }
    }
    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let (_, ledger) = crate::tests::open(&dir.path().join("store.db"));
        let host = PiHeadHost::new(ledger).unwrap();
        let session = SessionId("person-started-pi".into());
        host.attach(KEY, REFERENCE, session.clone(), model())
            .unwrap();
        Fixture { dir, host, session }
    }

    fn body(session: &SessionId) -> String {
        format!(
            "{}\n{}\n{}\n{}\n{}\n",
            json!({"type":"session","id":session.0,"version":3}),
            json!({"type":"message","id":"root","parentId":null,"message":{"role":"user","content":"raw root"}}),
            json!({"type":"message","id":"abandoned","parentId":"root","message":{"role":"assistant","content":"wrong branch"}}),
            json!({"type":"message","id":"older","parentId":"root","message":{"role":"assistant","content":[{"type":"text","text":"raw older"}]}}),
            json!({"type":"message","id":"window","parentId":"older","message":{"role":"user","content":"window"}})
        )
    }

    #[tokio::test]
    async fn host_pages_and_point_reads_use_raw_pi_ancestors_without_writing() {
        let f = fixture();
        let path = f.dir.path().join("pi.jsonl");
        let original = body(&f.session);
        fs::write(&path, &original).unwrap();
        f.host
            .bind_history_file(KEY, &f.session, &path, "window")
            .unwrap();
        let (page, more) = f.host.history_page(KEY, &f.session, None, 1).await.unwrap();
        assert!(more);
        let row: Value = serde_json::from_str(page[0].get()).unwrap();
        assert_eq!(row["id"], "older");
        assert!(row.get("info").is_none());
        let position = f
            .host
            .history_position(KEY, &f.session, "older")
            .await
            .unwrap()
            .unwrap();
        let (page, more) = f
            .host
            .history_page(KEY, &f.session, Some(&position), 1)
            .await
            .unwrap();
        assert!(!more);
        assert_eq!(
            serde_json::from_str::<Value>(page[0].get()).unwrap()["id"],
            "root"
        );
        assert!(f
            .host
            .history_message(KEY, &f.session, "abandoned")
            .await
            .unwrap()
            .is_none());
        assert!(f
            .host
            .history_position(KEY, &f.session, "abandoned")
            .await
            .unwrap()
            .is_none());
        let raw = f
            .host
            .history_message(KEY, &f.session, "older")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(raw.get(), original.lines().nth(3).unwrap());
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
    }

    #[tokio::test]
    async fn native_history_retains_cursor_expired_on_rewrite() {
        let f = fixture();
        let path = f.dir.path().join("pi.jsonl");
        let original = body(&f.session);
        fs::write(&path, &original).unwrap();
        f.host
            .bind_history_file(KEY, &f.session, &path, "window")
            .unwrap();
        let position = f
            .host
            .history_position(KEY, &f.session, "older")
            .await
            .unwrap()
            .unwrap();
        fs::write(&path, original.replace("\"version\":3", "\"version\":4")).unwrap();
        let error = f
            .host
            .read_history_page(KEY, &f.session, Some(&position), 1)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::Journal(journal::Error::CursorExpired)
        ));
        assert_eq!(error.to_string(), "cursor_expired");
    }

    #[tokio::test]
    async fn history_requires_the_attached_session_and_binding() {
        let f = fixture();
        assert_eq!(
            f.host
                .history_page(KEY, &f.session, None, 1)
                .await
                .unwrap_err(),
            ReadError::Unsupported
        );
        let wrong = SessionId("other".into());
        assert_eq!(
            f.host.bind_history_file(KEY, &wrong, "unused", "window"),
            Err(ReadError::SessionGone)
        );
        assert_eq!(
            f.host
                .history_message(KEY, &wrong, "root")
                .await
                .unwrap_err(),
            ReadError::SessionGone
        );
        let path = f.dir.path().join("pi.jsonl");
        fs::write(&path, body(&f.session)).unwrap();
        f.host
            .bind_history_file(KEY, &f.session, &path, "window")
            .unwrap();
        assert_eq!(
            f.host
                .history_page(KEY, &f.session, None, 0)
                .await
                .unwrap_err(),
            ReadError::InvalidLimit
        );
        f.host.stop(KEY, &f.session).await.unwrap();
        assert_eq!(
            f.host
                .history_page(KEY, &f.session, None, 1)
                .await
                .unwrap_err(),
            ReadError::SessionGone
        );
        f.host
            .attach(KEY, REFERENCE, f.session.clone(), model())
            .unwrap();
        assert_eq!(
            f.host
                .history_page(KEY, &f.session, None, 1)
                .await
                .unwrap_err(),
            ReadError::Unsupported
        );
    }
}
