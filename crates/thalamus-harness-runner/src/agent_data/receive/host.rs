use super::{digest_mismatch, failed, spool, stage, unavailable, ErrorBody};
use serde_json::{value::RawValue, Value};
use std::{collections::BTreeMap, fs::File, path::PathBuf, sync::Arc};

#[async_trait::async_trait]
pub trait Host: Send + Sync {
    async fn connect(&self) -> Result<Connected, ErrorBody>;

    fn stream_database(&self) -> Option<PathBuf> {
        None
    }

    /// The version the host program runs now, or `None` when it isn't running.
    async fn running_version(&self) -> Result<Option<String>, ErrorBody> {
        self.connect().await?.version().await.map(Some)
    }

    /// The version the configured executable reports, asked the way a launch asks it.
    async fn probe_version(&self) -> Result<String, ErrorBody> {
        Err(unavailable(
            "this host reports its version only while it runs",
        ))
    }
}

pub enum Connected {
    OpenCode(Arc<dyn Server>),
    File(super::journal::FileConnection),
    Chat(super::chat::Connection),
}

pub enum Target<'a> {
    OpenCode(&'a dyn Server, &'a str),
    File(PathBuf, Arc<dyn super::journal::JournalHost>),
    Chat(super::chat::Chat),
}

impl Connected {
    pub(super) async fn version(&self) -> Result<String, ErrorBody> {
        match self {
            Self::OpenCode(server) => server.version().await,
            Self::File(host) => Ok(host.version.clone()),
            Self::Chat(host) => Ok(host.version.clone()),
        }
    }

    pub(super) fn target<'a>(
        &'a self,
        key: &str,
        pending: &'a super::Pending,
    ) -> Result<Target<'a>, ErrorBody> {
        match self {
            Self::OpenCode(server) => Ok(Target::OpenCode(server.as_ref(), &pending.native)),
            Self::File(host) => host
                .target(key, pending)
                .map(|path| Target::File(path, host.host().clone())),
            Self::Chat(host) => host.target(pending).map(Target::Chat),
        }
    }
}

impl Target<'_> {
    pub(super) async fn present(&self) -> Result<bool, ErrorBody> {
        match self {
            Self::OpenCode(server, native) => Ok(server.session_info(native).await?.is_some()),
            Self::File(path, _) => super::journal::present(path),
            Self::Chat(chat) => chat.present(),
        }
    }

    pub async fn rebuild(
        &self,
        loaded: &super::Loaded,
        pending: &super::Pending,
        replace: bool,
        record_intent: impl FnOnce() -> Result<(), ErrorBody>,
    ) -> Result<(), ErrorBody> {
        match self {
            Self::OpenCode(server, native) => {
                let info = loaded.stream.info.clone().expect("validated session info");
                let records = loaded.records().clone();
                let folder = pending.folder.path.clone();
                let (body, file) = stage::blocking(move || {
                    let body = spool::lock(&records).import_body(&info, &folder)?;
                    let file = body.open().map_err(stage::io_error)?;
                    Ok((body, file))
                })
                .await?;
                record_intent()?;
                if replace {
                    server.remove(native).await?;
                }
                let reply = server.import(file, body.len()).await?;
                if reply["id"].as_str() != Some(native) {
                    return Err(failed(
                        "opencode_import_identity",
                        "OpenCode imported a different session id",
                    ));
                }
                Ok(())
            }
            Self::Chat(chat) => {
                record_intent()?;
                let info = loaded.stream.info.clone().expect("validated session info");
                let (chat, records) = (chat.clone(), loaded.records().clone());
                stage::blocking(move || chat.write(&info, &records, replace)).await
            }
            Self::File(path, _) => {
                record_intent()?;
                let path = path.clone();
                let file = loaded.journal().clone();
                stage::blocking(move || super::journal::write(&path, &file, replace)).await
            }
        }
    }

    pub async fn verify(
        &self,
        loaded: &super::Loaded,
        pending: &super::Pending,
    ) -> Result<(), ErrorBody> {
        match self {
            Self::OpenCode(server, native) => {
                verify(*server, &loaded.stream, native, &pending.folder.path).await
            }
            Self::Chat(chat) => {
                let info = loaded.stream.info.clone().expect("validated session info");
                let (chat, records) = (chat.clone(), loaded.records().clone());
                let newest = loaded.newest.clone();
                stage::blocking(move || chat.verify(&info, &records, newest.as_deref())).await
            }
            Self::File(path, host) => {
                let path = path.clone();
                let file = loaded.journal().clone();
                let newest = loaded.newest.clone();
                let host = host.clone();
                let native = pending.native.clone();
                stage::blocking(move || {
                    super::journal::verify(&path, &file, host.as_ref(), &native, newest.as_deref())
                })
                .await
            }
        }
    }
}

#[async_trait::async_trait]
pub trait Server: Send + Sync {
    async fn version(&self) -> Result<String, ErrorBody>;
    async fn session_info(&self, native: &str) -> Result<Option<Value>, ErrorBody>;
    async fn import(&self, body: File, len: u64) -> Result<Value, ErrorBody>;
    async fn remove(&self, native: &str) -> Result<(), ErrorBody>;
    async fn messages(
        &self,
        native: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Box<RawValue>>, Option<String>), ErrorBody>;
}

/// Compare the restored session and message records. The receiver has not yet been
/// given its execution plan, so it cannot render a provider request at this stage.
pub(super) async fn verify(
    server: &dyn Server,
    stream: &stage::Stream,
    native: &str,
    folder: &str,
) -> Result<(), ErrorBody> {
    let mismatch = |reason| digest_mismatch("native_digest_mismatch", reason);
    let read = server
        .session_info(native)
        .await?
        .ok_or_else(|| mismatch("the imported OpenCode session was not found"))?;
    let expected: Value =
        serde_json::from_slice(stream.info.as_deref().expect("validated session info"))
            .map_err(|why| failed("invalid_cut_stream", why.to_string()))?;
    if read["location"]["directory"].as_str() != Some(folder)
        || normalize_info(read) != normalize_info(expected)
    {
        return Err(mismatch(
            "the imported OpenCode session info or folder differs from the cut",
        ));
    }
    let records = stream.records.as_ref().expect("record stream");
    let mut after = 0;
    let mut cursor = None;
    loop {
        let (rows, next) = server.messages(native, cursor.as_deref()).await?;
        if next.is_some() && (rows.is_empty() || next == cursor) {
            return Err(mismatch(
                "the imported OpenCode history has a different length or invalid cursor",
            ));
        }
        let records = records.clone();
        let last = next.is_none();
        after = stage::blocking(move || {
            let mut index = spool::lock(&records);
            let count = rows.len();
            let mut rows = rows.into_iter();
            let read = index.visit(&mut after, count, |expected| {
                let actual = rows.next().expect("one comparison per server row");
                let expected = std::str::from_utf8(expected)
                    .map_err(|why| stage::malformed(why.to_string()))?;
                let expected = crate::agent_streams::records::portable_row(expected)
                    .map_err(|why| stage::malformed(why.to_string()))?;
                if !same_message(&expected, actual.get())
                    .map_err(|why| stage::malformed(why.to_string()))?
                {
                    return Err(mismatch(
                        "the imported OpenCode message or its tool input differs from the cut",
                    ));
                }
                Ok(())
            })?;
            if read != count {
                return Err(mismatch(
                    "the imported OpenCode history has a different length or invalid cursor",
                ));
            }
            if last && index.has_after(after).map_err(stage::io_error)? {
                return Err(mismatch(
                    "the imported OpenCode history ended before the cut's newest message",
                ));
            }
            Ok(after)
        })
        .await?;
        if last {
            break;
        }
        cursor = next;
    }
    Ok(())
}

fn normalize_info(mut info: Value) -> Value {
    if let Some(fields) = info.as_object_mut() {
        for key in ["slug", "projectID", "location", "subpath"] {
            fields.remove(key);
        }
    }
    normalize_time(&mut info);
    info
}

fn normalize_time(value: &mut Value) {
    if let Some(time) = value.get_mut("time").and_then(Value::as_object_mut) {
        time.remove("updated");
    }
}

pub(crate) fn same_message(left: &str, right: &str) -> serde_json::Result<bool> {
    // The host may renumber seq and stamp time.updated. Neither changes the message
    // rendered to the model. Compare tool inputs before Value sorts their object keys.
    fn body(text: &str) -> serde_json::Result<Value> {
        let mut body: Value = serde_json::from_str(text)?;
        if let Some(fields) = body.as_object_mut() {
            fields.remove("seq");
        }
        normalize_time(&mut body);
        Ok(body)
    }
    let mut left_inputs = Vec::new();
    let mut right_inputs = Vec::new();
    inputs(left, &mut left_inputs)?;
    inputs(right, &mut right_inputs)?;
    Ok(left_inputs == right_inputs && body(left)? == body(right)?)
}

fn inputs<'a>(text: &'a str, out: &mut Vec<&'a str>) -> serde_json::Result<()> {
    match text.trim_start().as_bytes().first() {
        Some(b'{') => {
            for (key, value) in serde_json::from_str::<BTreeMap<String, &RawValue>>(text)? {
                if key == "input" {
                    out.push(value.get());
                } else {
                    inputs(value.get(), out)?;
                }
            }
        }
        Some(b'[') => {
            for value in serde_json::from_str::<Vec<&RawValue>>(text)? {
                inputs(value.get(), out)?;
            }
        }
        _ => {}
    }
    Ok(())
}
