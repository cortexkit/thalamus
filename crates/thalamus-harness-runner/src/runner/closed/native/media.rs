use super::{
    before, message_refusal, Entry, Refusal, Runner, SessionRecord, Value, ANTIGRAVITY,
    CLAUDE_CODE, OPENCODE2, PI,
};
use crate::{neutral::media::decode, runner::media_limits::anthropic_bytes};
use cortexkit_role_compaction::part::{AttachmentItem, FileMedia, PartBody};
use cortexkit_role_llm_runner::errors;
use thalamus_harness_archive::{Medium, MediumBytes};

fn at<'a>(content: &'a Value, part: &str) -> Option<&'a Value> {
    content.as_array()?.get(part.parse::<usize>().ok()?)
}

fn file_block<'a>(harness: &str, row: &'a Value, part: &str) -> Option<&'a Value> {
    match harness {
        OPENCODE2 => at(&row["files"], part.strip_prefix("file:")?),
        PI if row["type"] == "custom_message" => at(&row["content"], part),
        PI | CLAUDE_CODE => at(&row["message"]["content"], part),
        ANTIGRAVITY => Some(at(&row["parts"], part)?.get("inlineData")?),
        _ => None,
    }
}

/// Walk the already mapped file parts and result attachments. The harness's native
/// positions only locate bytes; they do not decide which parts the message exposes.
pub(super) async fn collect(
    runner: &Runner,
    reference: &str,
    session: &SessionRecord,
    entry: &Entry,
    row: &Value,
    results: &before::Results<'_>,
) -> Result<Vec<Medium>, Refusal> {
    let harness = session.harness.as_str();
    let mut media = Vec::new();
    for part in &entry.parts {
        match &part.body {
            PartBody::File(file) => media.push(
                load(
                    runner,
                    reference,
                    session,
                    entry,
                    &part.id,
                    None,
                    file,
                    file_block(harness, row, &part.id),
                )
                .await?,
            ),
            PartBody::Tool(tool) => {
                let result = if harness == OPENCODE2 {
                    at(&row["content"], &part.id).map(|block| &block["state"])
                } else {
                    results.block(&entry.mid, &tool.call_id)
                };
                for attachment in tool.attachments() {
                    if let AttachmentItem::File(file) = &attachment.item {
                        media.push(
                            load(
                                runner,
                                reference,
                                session,
                                entry,
                                &part.id,
                                Some(&attachment.id),
                                file,
                                result.and_then(|result| match harness {
                                    ANTIGRAVITY => {
                                        at(&result["parts"], &attachment.id)?.get("inlineData")
                                    }
                                    _ => at(&result["content"], &attachment.id),
                                }),
                            )
                            .await?,
                        );
                    }
                }
            }
            _ => {}
        }
    }
    Ok(media)
}

#[allow(clippy::too_many_arguments)]
async fn load(
    runner: &Runner,
    reference: &str,
    session: &SessionRecord,
    entry: &Entry,
    part: &str,
    attachment: Option<&str>,
    file: &FileMedia,
    native: Option<&Value>,
) -> Result<Medium, Refusal> {
    let missing = || {
        let name = file
            .name
            .as_deref()
            .or_else(|| native.and_then(|block| block["name"].as_str()));
        let mut refusal = message_refusal(
            entry.ordinal,
            &entry.mid,
            "the message's media bytes are not available",
        );
        refusal.detail = Some(
            serde_json::json!({"ordinal": entry.ordinal, "mid": entry.mid,
            "part": part, "attachment": attachment, "name": name}),
        );
        refusal
    };
    let native = native.ok_or_else(missing)?;
    let bytes = if session.harness == CLAUDE_CODE {
        anthropic_bytes(native)
    } else {
        native["uri"]
            .as_str()
            .filter(|uri| uri.starts_with("data:"))
            .or_else(|| native["data"].as_str())
            .and_then(decode)
    };
    let bytes: MediumBytes = match bytes {
        Some(bytes) => bytes.into(),
        None => {
            let sha256 = [native, &native["data"], &native["uri"], &native["source"]]
                .into_iter()
                .find_map(|value| value["sha256"].as_str())
                .ok_or_else(missing)?;
            let (mime, bytes) = runner
                .closed_media_bytes(reference, session, sha256)
                .await
                .map_err(|refusal| match refusal.code.as_ref() {
                    // Tried again later: a message that is stored without its picture never
                    // gets it back.
                    errors::TRANSIENT => refusal,
                    _ => missing(),
                })?;
            if mime != file.mime {
                return Err(missing());
            }
            bytes
        }
    };
    if file.mime.is_empty() || file.size.is_some_and(|size| size != bytes.size()) {
        return Err(missing());
    }
    Ok(Medium {
        part: part.into(),
        attachment: attachment.map(str::to_owned),
        mime: file.mime.clone(),
        bytes,
    })
}
