//! One exchange with a person's app, away from its route's lock: some take minutes, and the
//! app's other chats go on meanwhile.
use super::{
    intake::pi::PiChat,
    live::{Live, Store},
    Apps,
};
use crate::runner::{person_store::OpenCodeStore, store::harness_content::ContentLocator, Refusal};
use serde_json::Value;

pub(super) struct Chat {
    pub(super) session: String,
    pub(super) reference: String,
}

pub(super) async fn answer(
    apps: &Apps,
    chat: Chat,
    path: &str,
    body: Value,
) -> Result<Value, Refusal> {
    let content = apps
        .runner
        .session(&chat.reference)?
        .and_then(|session| session.content);
    apps.asked(&chat.session, chat.reference, move || {
        Ok(Live::new(match content {
            Some(ContentLocator::PersonOpencode2 {
                database,
                blobs,
                session,
            }) => {
                let store = OpenCodeStore::open_with_blob_directory(&database, &blobs)?;
                Store::OpenCode(store.chat(session))
            }
            Some(ContentLocator::Pi { file, session }) => Store::Pi(PiChat::new(&file, &session)),
            _ => return Err("the chat has no file".into()),
        }))
    })?
    .answer(path, body)
    .await
}
