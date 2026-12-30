use super::{scopes, Apps, Receipt, Sealed};
use crate::{
    private_fs,
    runner::{harness_move, route_session_ref, Refusal},
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{self, BufWriter, Seek, Write},
    path::PathBuf,
};
use tempfile::NamedTempFile;

#[derive(Deserialize)]
struct DropRequest {
    sessions: Vec<String>,
}

#[derive(Deserialize)]
struct Page {
    list_id: String,
    offset: u64,
    limit: u64,
}

impl Apps {
    fn list_root(&self) -> PathBuf {
        self.root.join("personal").join("chat-lists")
    }

    pub(super) fn list_path(&self, id: &str) -> PathBuf {
        self.list_root().join(format!("{id}.json"))
    }

    pub(super) fn sweep_lists(&self, reference: &str, keep: Option<&str>) {
        let Ok(files) = fs::read_dir(self.list_root()) else {
            return;
        };
        for file in files.flatten() {
            let name = file.file_name();
            if let Some(id) = name.to_str().and_then(|name| name.strip_suffix(".json")) {
                if list_reference(id) == Some(reference) && Some(id) != keep {
                    let _ = private_fs::remove_regular(&file.path());
                }
            }
        }
    }

    pub(crate) async fn chat_list_page(&self, params: Value) -> Result<Value, Refusal> {
        let page: Page = serde_json::from_value(params).map_err(|_| Refusal::invalid("list_id"))?;
        let reference = list_reference(&page.list_id).ok_or_else(list_gone)?;
        let receipt = self
            .runner
            .personal_list_receipt(reference)?
            .ok_or_else(list_gone)?;
        let sealed: Sealed = serde_json::from_value(receipt).map_err(|_| list_gone())?;
        if sealed.list.id != page.list_id {
            return Err(list_gone());
        }
        let path = self.list_path(&page.list_id);
        tokio::task::spawn_blocking(move || {
            let file = private_fs::open_regular(&path).map_err(|_| list_gone())?;
            harness_move::app::personal_list_page(
                file,
                page.list_id,
                page.offset,
                page.limit,
                sealed.list.bytes,
            )
        })
        .await
        .map_err(|_| scopes::unavailable())?
    }

    pub(crate) async fn chat_list_drop(&self, params: Value) -> Result<Value, Refusal> {
        let request: DropRequest =
            serde_json::from_value(params).map_err(|_| Refusal::invalid("sessions"))?;
        if request.sessions.len() > 1000
            || request.sessions.iter().any(|session| {
                !session.starts_with("own-") || session.len() > 165 || !session.is_ascii()
            })
        {
            return Err(Refusal::invalid("sessions"));
        }
        let mut dropped = Vec::new();
        let mut kept = Vec::new();
        for session in request.sessions {
            // The profile's store id is unique across apps. Either reference can be
            // computed without going back to the app (the person may have removed it).
            let opencode = route_session_ref("opencode2", &session);
            let pi = route_session_ref("pi", &session);
            let _opencode = self.runner.lock_personal_listing(&opencode).await;
            let _pi = self.runner.lock_personal_listing(&pi).await;
            let mut opened = false;
            for reference in [&opencode, &pi] {
                match self.runner.personal_listing_floor(reference) {
                    Err(error) if error.code == "already_open" => opened = true,
                    result => {
                        result?;
                    }
                }
            }
            if opened {
                kept.push(json!({"session":session,"reason":"already_open"}));
                continue;
            }
            for reference in [&opencode, &pi] {
                self.runner
                    .drop_personal_listing(reference, &session)
                    .await?;
                self.sweep_lists(reference, None);
            }
            dropped.push(session);
        }
        Ok(json!({"dropped":dropped,"kept":kept}))
    }
}

fn list_reference(id: &str) -> Option<&str> {
    let token = id.strip_prefix("own_")?;
    (token.len() == 64 && token.bytes().all(|c| c.is_ascii_hexdigit())).then(|| &token[..32])
}

fn list_gone() -> Refusal {
    Refusal::new(
        "harness_move_list_gone",
        "that list isn't kept any more",
        None,
    )
}

pub(super) struct Output {
    path: PathBuf,
    id: String,
    file: Option<BufWriter<NamedTempFile>>,
    newest: Option<Value>,
    messages: u64,
    published: bool,
}

impl Output {
    pub(super) fn new(apps: &Apps, reference: &str) -> Result<Self, Refusal> {
        let directory = apps.list_root();
        match private_fs::create_dir(&directory) {
            Ok(()) => (),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
            Err(_) => return Err(scopes::unavailable()),
        }
        let tempfile = private_fs::temp_file_in(&directory).map_err(|_| scopes::unavailable())?;
        let id = format!("own_{reference}{}", uuid::Uuid::new_v4().simple());
        let mut file = BufWriter::new(tempfile);
        file.write_all(b"{\"messages\":[")
            .map_err(|_| scopes::unavailable())?;
        Ok(Self {
            path: apps.list_path(&id),
            id,
            file: Some(file),
            newest: None,
            messages: 0,
            published: false,
        })
    }

    pub(super) fn page(&mut self, rows: Vec<Value>) -> Result<(), Refusal> {
        let file = self.file.as_mut().expect("file not published");
        for row in rows {
            if self.messages != 0 {
                file.write_all(b",").map_err(|_| scopes::unavailable())?;
            }
            serde_json::to_writer(&mut *file, &row).map_err(|_| scopes::unavailable())?;
            self.messages += 1;
            self.newest = Some(json!({"entry":row["entry"],"mid":row["mid"]}));
        }
        Ok(())
    }

    pub(super) fn finish(
        &mut self,
        parts_from: Option<&str>,
        numbers_before: Option<u64>,
        floor: u64,
    ) -> Result<(), Refusal> {
        #[derive(serde::Serialize)]
        struct Tail<'a> {
            newest: &'a Option<Value>,
            #[serde(skip_serializing_if = "Option::is_none")]
            parts_from: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            numbers_before: Option<u64>,
            source_runner_entries: bool,
            tag_floor: u64,
        }
        let tail = serde_json::to_vec(&Tail {
            newest: &self.newest,
            parts_from,
            numbers_before,
            source_runner_entries: false,
            tag_floor: floor,
        })
        .map_err(|_| scopes::unavailable())?;
        let file = self.file.as_mut().expect("file not published");
        file.write_all(b"],")
            .and_then(|()| file.write_all(&tail[1..]))
            .map_err(|_| scopes::unavailable())
    }

    pub(super) fn publish(&mut self) -> Result<Receipt, Refusal> {
        let io = |_| scopes::unavailable();
        let mut file = self
            .file
            .take()
            .expect("file not published")
            .into_inner()
            .map_err(|_| scopes::unavailable())?;
        file.as_file().sync_all().map_err(io)?;
        file.as_file_mut().rewind().map_err(io)?;
        let mut digest = Sha256::new();
        let bytes = io::copy(file.as_file_mut(), &mut digest).map_err(io)?;
        let sha256 = format!("{:x}", digest.finalize());
        file.persist_noclobber(&self.path)
            .map_err(|_| scopes::unavailable())?;
        self.published = true;
        #[cfg(unix)]
        fs::File::open(self.path.parent().expect("list has a parent"))
            .and_then(|dir| dir.sync_all())
            .map_err(io)?;
        Ok(Receipt {
            id: self.id.clone(),
            bytes,
            messages: self.messages,
            sha256,
        })
    }

    pub(super) fn keep(&mut self) {
        self.published = false;
    }
}

impl Drop for Output {
    fn drop(&mut self) {
        if self.published {
            let _ = private_fs::remove_regular(&self.path);
        }
    }
}
