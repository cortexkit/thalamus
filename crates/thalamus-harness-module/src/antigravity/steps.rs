//! Encode a moved chat's steps the way the pinned agent stores its own, with the field
//! numbers the executable's descriptors give. The history reader ([`super::history`])
//! reads each step back to the same parts, so the runner's numbering of a moved chat
//! matches what intake later indexes.

use super::descriptor::{Decoder, STEP};
use super::history::{STEP_DONE, STEP_ERROR};
use super::prompt_text;
use crate::runner::move_hosts::{AntigravityCall, AntigravityMedia, AntigravityStep};
use base64::{engine::general_purpose::STANDARD, Engine as _};

/// The agent's step types (its `CortexStepType`), as the history reader maps them.
const PROMPT: u64 = 14;
const MODEL: u64 = 15;
const TOOL: u64 = 132;
const TIMESTAMP: &str = ".google.protobuf.Timestamp";

/// One encoded step and the columns the agent's `steps` table keeps beside it.
pub(super) struct Encoded {
    pub kind: u64,
    pub status: u64,
    pub metadata: Vec<u8>,
    /// A failed call's error message, as the step's `error` field holds it.
    pub error: Option<Vec<u8>>,
    pub payload: Vec<u8>,
}

pub(super) fn encode(decoder: &Decoder, step: &AntigravityStep) -> Result<Encoded, String> {
    let (kind, status, at_ms) = match step {
        AntigravityStep::Prompt { at_ms, .. } => (PROMPT, STEP_DONE, *at_ms),
        AntigravityStep::Model { at_ms, .. } => (MODEL, STEP_DONE, *at_ms),
        AntigravityStep::Tool { error, at_ms, .. } => (
            TOOL,
            if error.is_some() {
                STEP_ERROR
            } else {
                STEP_DONE
            },
            *at_ms,
        ),
    };
    let metadata_kind = message_kind(decoder, STEP, "metadata")?;
    let mut metadata = Message::new(decoder, metadata_kind);
    metadata = metadata.child("created_at", TIMESTAMP, |time| timestamp(time, at_ms))?;
    metadata = metadata.child("completed_at", TIMESTAMP, |time| timestamp(time, at_ms))?;
    if let AntigravityStep::Tool { call, .. } = step {
        metadata = metadata.child("tool_call", "", |message| call_fields(message, call))?;
    }
    let metadata = metadata.out;
    let mut payload = Message::new(decoder, STEP)
        .number("type", kind)?
        .number("status", status)?
        .bytes("metadata", &metadata)?;
    let mut error_bytes = None;
    payload = match step {
        AntigravityStep::Prompt { text, media, .. } => {
            payload.child("user_input", "", |mut prompt| {
                if !text.is_empty() {
                    prompt = prompt.text("user_response", &prompt_text::to_agent(text))?;
                }
                with_media(prompt, media)
            })?
        }
        AntigravityStep::Model { text, calls, .. } => {
            payload.child("planner_response", "", |mut reply| {
                if !text.is_empty() {
                    reply = reply.text("response", text)?;
                }
                for call in calls {
                    reply = reply.child("tool_calls", "", |message| call_fields(message, call))?;
                }
                Ok(reply)
            })?
        }
        AntigravityStep::Tool {
            output,
            error,
            media,
            ..
        } => match error {
            Some(error) => {
                let kind = message_kind(decoder, STEP, "error")?;
                let message = Message::new(decoder, kind)
                    .text("full_error", error)?
                    .text("short_error", error)?;
                error_bytes = Some(message.out.clone());
                payload.bytes("error", &message.out)?
            }
            None => payload.child("generic", "", |generic| {
                generic.child("result", "", |result| {
                    let result = result.text("result", output.as_deref().unwrap_or_default())?;
                    with_media(result, media)
                })
            })?,
        },
    };
    Ok(Encoded {
        kind,
        status,
        metadata,
        error: error_bytes,
        payload: payload.out,
    })
}

/// `message` with `items` in its `media` field, each holding its bytes: nothing else of the
/// chat has them.
fn with_media<'d>(
    mut message: Message<'d>,
    items: &[AntigravityMedia],
) -> Result<Message<'d>, String> {
    for item in items {
        let data = STANDARD
            .decode(&item.data)
            .map_err(|error| format!("moved media isn't base64: {error}"))?;
        message = message.child("media", "", |media| {
            media
                .text_or("mime_type", 1, &item.mime)?
                .bytes_or("inline_data", 2, &data)
        })?;
    }
    Ok(message)
}

fn message_kind<'d>(decoder: &'d Decoder, kind: &str, name: &str) -> Result<&'d str, String> {
    decoder
        .field(kind, name)
        .and_then(|(_, message)| message)
        .ok_or_else(|| format!("Antigravity's {kind} describes no {name} message"))
}

fn timestamp(time: Message<'_>, at_ms: u64) -> Result<Message<'_>, String> {
    time.number_or("seconds", 1, at_ms / 1000)?
        .number_or("nanos", 2, (at_ms % 1000) * 1_000_000)
}

fn call_fields<'d>(message: Message<'d>, call: &AntigravityCall) -> Result<Message<'d>, String> {
    let arguments = serde_json::to_string(&call.args).map_err(|error| error.to_string())?;
    message
        .text_or("id", 1, &call.id)?
        .text_or("name", 2, &call.name)?
        .text_or("arguments_json", 3, &arguments)
}

/// A protobuf message under construction. A field is named as the executable describes
/// it; where the reader falls back to a fixed tag for a message the executable doesn't
/// describe, the writer uses the same tag.
struct Message<'d> {
    decoder: &'d Decoder,
    kind: String,
    out: Vec<u8>,
}

impl<'d> Message<'d> {
    fn new(decoder: &'d Decoder, kind: &str) -> Self {
        Self {
            decoder,
            kind: kind.to_owned(),
            out: Vec::new(),
        }
    }

    fn number_of(
        &self,
        name: &str,
        fallback: Option<u32>,
    ) -> Result<(u32, Option<&'d str>), String> {
        if let Some((number, message)) = self.decoder.field(&self.kind, name) {
            return Ok((number, message));
        }
        match fallback {
            Some(tag) if !self.decoder.describes(&self.kind) => Ok((tag, None)),
            _ => Err(format!("Antigravity's {} has no field {name}", self.kind)),
        }
    }

    fn number(self, name: &str, value: u64) -> Result<Self, String> {
        self.put_number(name, None, value)
    }

    fn number_or(self, name: &str, tag: u32, value: u64) -> Result<Self, String> {
        self.put_number(name, Some(tag), value)
    }

    fn put_number(mut self, name: &str, fallback: Option<u32>, value: u64) -> Result<Self, String> {
        let (number, _) = self.number_of(name, fallback)?;
        key(&mut self.out, number, 0);
        varint(&mut self.out, value);
        Ok(self)
    }

    fn text(self, name: &str, value: &str) -> Result<Self, String> {
        self.bytes(name, value.as_bytes())
    }

    fn text_or(self, name: &str, tag: u32, value: &str) -> Result<Self, String> {
        self.put_bytes(name, Some(tag), value.as_bytes())
    }

    fn bytes(self, name: &str, value: &[u8]) -> Result<Self, String> {
        self.put_bytes(name, None, value)
    }

    fn bytes_or(self, name: &str, tag: u32, value: &[u8]) -> Result<Self, String> {
        self.put_bytes(name, Some(tag), value)
    }

    fn put_bytes(
        mut self,
        name: &str,
        fallback: Option<u32>,
        value: &[u8],
    ) -> Result<Self, String> {
        let (number, _) = self.number_of(name, fallback)?;
        key(&mut self.out, number, 2);
        varint(&mut self.out, value.len() as u64);
        self.out.extend_from_slice(value);
        Ok(self)
    }

    /// Append the message field `name`, built by `build`. `known` names the child's type
    /// when the descriptor doesn't (a well-known type such as a timestamp); empty when the
    /// descriptor must name it.
    fn child(
        self,
        name: &str,
        known: &str,
        build: impl FnOnce(Message<'d>) -> Result<Message<'d>, String>,
    ) -> Result<Self, String> {
        let (_, kind) = self.number_of(name, None)?;
        let kind = match kind {
            Some(kind) => kind.to_owned(),
            None if !known.is_empty() => known.to_owned(),
            None => {
                return Err(format!(
                    "Antigravity's {} field {name} isn't a message",
                    self.kind
                ))
            }
        };
        let child = build(Message::new(self.decoder, &kind))?;
        self.bytes(name, &child.out)
    }
}

pub(super) fn key(out: &mut Vec<u8>, number: u32, wire: u8) {
    varint(out, (u64::from(number) << 3) | u64::from(wire));
}

pub(super) fn varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varints_round_trip_through_the_reader_encoding() {
        let mut out = Vec::new();
        varint(&mut out, 300);
        assert_eq!(out, [0xac, 0x02]);
        out.clear();
        key(&mut out, 5, 2);
        assert_eq!(out, [(5 << 3) | 2]);
    }
}
