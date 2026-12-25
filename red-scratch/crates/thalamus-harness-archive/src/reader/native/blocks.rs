//! What the blocks of Model Runner's own messages say. The shared converter reads the rows that it
//! wrote itself. Model Runner's own rows have kinds of blocks that it doesn't know, and results
//! that the storage library has joined to their calls.

use broca_protocol::content::{MediaRef, Message, ToolOutput, ToolOutputPart, ToolResult};
use broca_protocol::tags::compaction::{numbered_parts_of, NumberingKind};
use broca_session_store::record::{EntryFacts, StepUsage};
use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, OutputFormat, ToolStatus, Transport,
};
use serde_json::Value;

use crate::{unsupported, ArchiveError};

/// The part number of each stored block. Without stored numbers every text and call takes the next
/// one after the row's checkpoint, as the storage library counts them.
pub(super) fn numbers(
    ordinal: u64,
    message: &Message,
    facts: &EntryFacts,
) -> Result<Vec<Option<u64>>, ArchiveError> {
    let stored = facts.imported_display.as_deref().map(|marks| marks.parse());
    if let Some(stored) = &stored {
        if let Some(numbers) = stored.get("part_numbers").and_then(Value::as_array) {
            return Ok(numbers.iter().map(Value::as_u64).collect());
        }
        if stored.get("numbers_unknown").is_some() {
            return Ok(vec![None; message.content.len()]);
        }
    }
    let mut high = facts.tag_base;
    let blocks = message.content.iter();
    blocks
        .map(|block| {
            if numbered_parts_of(message.role, [NumberingKind::of(block)]) == 0 {
                return Ok(None);
            }
            high = high
                .checked_add(1)
                .ok_or_else(|| unsupported(ordinal, "part number overflow"))?;
            Ok(Some(high))
        })
        .collect()
}

/// What a stored result says, whoever wrote it.
pub(super) struct Output<'a> {
    pub status: ToolStatus,
    pub text: String,
    pub format: OutputFormat,
    /// The files, each with its position in the result.
    files: Vec<(usize, &'a MediaRef)>,
}

impl Output<'_> {
    pub fn attachments(&self) -> Vec<Attachment> {
        let files = self.files.iter();
        files
            .map(|(at, reference)| {
                let file = AttachmentItem::File(project_file(reference));
                Attachment::new(at.to_string(), file)
            })
            .collect()
    }
}

pub(super) fn output_of(ordinal: u64, result: &ToolResult) -> Result<Output<'_>, ArchiveError> {
    let mut format = OutputFormat::Text;
    let mut files = Vec::new();
    let (status, text) = match &result.output {
        ToolOutput::Text { text } => (ToolStatus::Completed, text.to_string()),
        ToolOutput::Json { value } => {
            format = OutputFormat::Json;
            let text = serde_jcs::to_string(value)
                .map_err(|_| unsupported(ordinal, "stored result is not canonicalizable JSON"))?;
            (ToolStatus::Completed, text)
        }
        ToolOutput::Denied { reason } => (ToolStatus::Denied, reason.clone()),
        ToolOutput::Error {
            message,
            module,
            code,
            detail,
            nothing_sent,
            retry,
        } => (
            ToolStatus::Error,
            ToolOutput::error_model_text(
                message,
                module.as_deref(),
                code.as_deref(),
                detail.as_deref(),
                *nothing_sent,
                retry.as_deref(),
            ),
        ),
        ToolOutput::Parts { parts } => {
            let mut text = Vec::new();
            for (at, part) in parts.iter().enumerate() {
                match part {
                    ToolOutputPart::Text { text: part } => text.push(part.as_str()),
                    ToolOutputPart::Media { media } => files.push((at, media)),
                }
            }
            (ToolStatus::Completed, text.join("\n"))
        }
    };
    Ok(Output {
        status,
        text,
        format,
        files,
    })
}

pub(super) fn project_file(reference: &MediaRef) -> FileMedia {
    let mut file = FileMedia::inline(&reference.mime, Some(reference.byte_size));
    file.transport = Transport::Reference;
    file.width = reference.width.map(u64::from);
    file.height = reference.height.map(u64::from);
    file
}

pub(super) fn usage(stored: StepUsage) -> cortexkit_role_compaction::read::StepUsage {
    let mut usage = cortexkit_role_compaction::read::StepUsage::new();
    usage.prompt_tokens = stored.prompt_tokens;
    usage.cache_read_tokens = stored.cache_read_tokens;
    usage.cache_write_tokens = stored.cache_write_tokens;
    usage.output_tokens = stored.output_tokens;
    usage.reasoning_tokens = stored.reasoning_tokens;
    usage
}
