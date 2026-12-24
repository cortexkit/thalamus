//! The pictures of an Antigravity step, as readers get them.
//!
//! The agent keeps a step's pictures outside the body that the runner indexes: a tool's in the
//! step itself, a person's as files of the chat's folder. A step's digest was always taken
//! without them, so they can't be added to that body without changing steps that readers have.
//! Instead the runner writes one row per picture when it takes the step in
//! ([`super::store::step_pictures`]). A read first checks the body against its digest, as it
//! always did, and then puts the pictures on its own copy ([`show`]). A step without rows is
//! served as it always was.
//!
//! That copy names each picture by a reference and never holds its bytes, which only
//! `media: "blocks"`, `session.media_read` and a chat that leaves the harness ask for
//! ([`with_bytes`]). The digests that readers get cover the body with the bytes, so they are
//! taken once, when the step comes in, and stay in the rows.
//!
//! The agent also names its own copy of each picture by a line at the end of a tool's text.
//! Such a line holds a path of this computer and is nobody's words. The rows say which lines
//! are the agent's by its own record, because a tool can print a line that looks the same.

use super::descriptor::{self, media_kind, Described, Payload, Reference};
use super::media::StoredPart;
use cortexkit_role_llm_runner::content_digest::{content_digest, sha256_hex};
use serde_json::{json, Value};

/// Whose picture it is, which decides where its step holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owner {
    /// Sent with a message: a part of the prompt step, after its text.
    Person,
    /// Returned by a tool: an element of the result's `parts`.
    Tool,
}

impl Owner {
    pub(crate) fn stored(self) -> &'static str {
        match self {
            Self::Person => "person",
            Self::Tool => "tool",
        }
    }

    pub(crate) fn from_stored(owner: &str) -> Option<Self> {
        match owner {
            "person" => Some(Self::Person),
            "tool" => Some(Self::Tool),
            _ => None,
        }
    }
}

/// A picture as the harness's store holds it.
pub struct Held {
    pub mime: String,
    pub bytes: Vec<u8>,
    /// The line of the step's text, counted from 0, in which the agent names its own copy.
    pub line: Option<usize>,
}

/// What the runner keeps of one picture.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepPicture {
    pub mime: String,
    pub size: u64,
    pub sha256: String,
    pub width: Option<u64>,
    pub height: Option<u64>,
    pub line: Option<usize>,
    /// The digest of the top-level part that holds the picture, bytes included.
    pub part_digest: String,
}

/// The pictures of one step, in the order the agent stored them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepPictures {
    pub owner: Owner,
    /// The digest of the step's body with its pictures, bytes included.
    pub body_digest: String,
    pub pictures: Vec<StepPicture>,
}

impl StepPictures {
    /// What to keep of `held`, the pictures of `step`. The module puts no note of its own into a
    /// result with pictures, so the text without the agent's lines is the tool's.
    pub fn of(step: &Value, owner: Owner, held: &[Held]) -> Option<Self> {
        if held.is_empty() {
            return None;
        }
        let mut full = step.clone();
        leave_out_lines(
            &mut full,
            owner,
            held.iter().filter_map(|picture| picture.line),
        );
        place(
            &mut full,
            owner,
            held.iter()
                .map(|picture| inline(&picture.mime, &picture.bytes))
                .collect(),
        );
        let parts = full["parts"].as_array()?;
        let first = match owner {
            Owner::Person => parts.len() - held.len(),
            Owner::Tool => 0,
        };
        let part_digest = |at: usize| {
            content_digest(match owner {
                Owner::Person => &parts[first + at],
                Owner::Tool => &parts[0],
            })
        };
        Some(Self {
            owner,
            body_digest: content_digest(&full),
            pictures: held
                .iter()
                .enumerate()
                .map(|(at, picture)| {
                    let (width, height) = crate::neutral::media::dimensions(&picture.bytes).unzip();
                    StepPicture {
                        mime: picture.mime.clone(),
                        size: picture.bytes.len() as u64,
                        sha256: sha256_hex(&picture.bytes),
                        width,
                        height,
                        line: picture.line,
                        part_digest: part_digest(at),
                    }
                })
                .collect(),
        })
    }

    /// Put the pictures on `step`, a body checked against its digest, and take the agent's
    /// lines off it.
    pub(crate) fn show(&self, step: &mut Value) {
        self.leave_out_lines(step);
        place(
            step,
            self.owner,
            self.pictures
                .iter()
                .map(|picture| json!({"inlineData": picture.reference()}))
                .collect(),
        );
    }

    /// Take the lines in which the agent names its copies of the pictures off `step`.
    pub fn leave_out_lines(&self, step: &mut Value) {
        let lines = self.pictures.iter().filter_map(|picture| picture.line);
        leave_out_lines(step, self.owner, lines);
    }

    /// The descriptor record of `shown`, a step that [`Self::show`] put these pictures on.
    pub(crate) fn describe(&self, shown: &Value) -> Result<(Described, Vec<StoredPart>), String> {
        let mut payloads = Vec::new();
        let mut parts = Vec::new();
        let mut places = self.pictures.iter();
        for (at, part) in shown["parts"].as_array().into_iter().flatten().enumerate() {
            let pointer = format!("/parts/{at}");
            let mut picture = |pointer: String| {
                let picture = places
                    .next()
                    .ok_or("a step shows a picture it has no row of")?;
                payloads.push(Payload {
                    pointer,
                    required: true,
                    reference: picture.reference(),
                });
                Ok::<_, String>(picture.part_digest.clone())
            };
            let digest = if part.get("inlineData").is_some() {
                picture(format!("{pointer}/inlineData"))?
            } else if let Some(elements) = part["functionResponse"]["parts"].as_array() {
                let mut digest = String::new();
                for at in 0..elements.len() {
                    digest = picture(format!("{pointer}/functionResponse/parts/{at}/inlineData"))?;
                }
                let response = &part["functionResponse"]["response"];
                descriptor::strings(
                    response,
                    &format!("{pointer}/functionResponse/response"),
                    &|_| false,
                    &mut payloads,
                );
                digest
            } else {
                descriptor::strings(part, &pointer, &|_| false, &mut payloads);
                content_digest(part)
            };
            parts.push(StoredPart {
                part: at.to_string(),
                digest,
                tag_kind: None,
            });
        }
        let mut described = Described::intake(shown, &[], payloads)?;
        described.digest.clone_from(&self.body_digest);
        Ok((described, parts))
    }
}

impl StepPicture {
    fn reference(&self) -> Reference {
        Reference::MediaRef {
            part: None,
            kind: media_kind(&self.mime).to_owned(),
            mime: self.mime.clone(),
            byte_size: self.size,
            sha256: self.sha256.clone(),
            width: self.width,
            height: self.height,
        }
    }
}

/// The part of a step that holds a picture with its bytes.
pub fn inline(mime: &str, bytes: &[u8]) -> Value {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    json!({"inlineData": {"mimeType": mime, "data": STANDARD.encode(bytes)}})
}

/// The text in which the agent can name its copies of the pictures.
fn text_of(step: &mut Value, owner: Owner) -> Option<&mut Value> {
    let part = step.get_mut("parts")?.get_mut(0)?;
    match owner {
        Owner::Person => part.get_mut("text"),
        Owner::Tool => {
            let response = part.get_mut("functionResponse")?.get_mut("response")?;
            let field = if response["output"].is_string() {
                "output"
            } else {
                "error"
            };
            response.get_mut(field)
        }
    }
}

/// Take the lines at the positions `lines` out of the step's text.
fn leave_out_lines(step: &mut Value, owner: Owner, lines: impl Iterator<Item = usize>) {
    let lines: std::collections::BTreeSet<usize> = lines.collect();
    if lines.is_empty() {
        return;
    }
    let Some(Value::String(text)) = text_of(step, owner) else {
        return;
    };
    let own: Vec<&str> = text
        .split('\n')
        .enumerate()
        .filter(|(at, _)| !lines.contains(at))
        .map(|(_, line)| line)
        .collect();
    *text = own.join("\n");
}

/// Make `pictures` the step's only ones: a person's follow the text, a tool's stand in the
/// result. A prompt that a move wrote holds its pictures already, and they become these.
fn place(step: &mut Value, owner: Owner, pictures: Vec<Value>) {
    let Some(parts) = step.get_mut("parts").and_then(Value::as_array_mut) else {
        return;
    };
    match owner {
        Owner::Person => {
            parts.retain(|part| part.get("inlineData").is_none());
            parts.extend(pictures);
        }
        Owner::Tool => {
            if let Some(result) = parts
                .first_mut()
                .and_then(|part| part.get_mut("functionResponse"))
            {
                result["parts"] = Value::Array(pictures);
            }
        }
    }
}

/// Every `inlineData` of a step: a person's and those of a tool's result.
pub(crate) fn inline_data(step: &Value) -> impl Iterator<Item = &Value> {
    step["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|part| {
            let nested = part["functionResponse"]["parts"].as_array();
            part.get("inlineData").into_iter().chain(
                nested
                    .into_iter()
                    .flatten()
                    .filter_map(|part| part.get("inlineData")),
            )
        })
}

/// Whether `step` names a picture by reference, as only a step with rows does.
pub(crate) fn names_pictures(step: &Value) -> bool {
    inline_data(step).any(|data| data["type"] == "media_ref")
}

/// `step` with the bytes of each picture it names, which `load` gives by the picture's place
/// and digest. A picture whose bytes `load` can't give
/// stays a reference, so that a read of the chat never fails for it.
pub(crate) fn with_bytes(
    step: &Value,
    mut load: impl FnMut(usize, &str) -> Option<Vec<u8>>,
) -> Value {
    let mut full = step.clone();
    let mut place = 0;
    let mut fill = |part: &mut Value| {
        let data = &part["inlineData"];
        if data["type"] != "media_ref" {
            return;
        }
        let bytes = data["sha256"]
            .as_str()
            .and_then(|sha256| load(place, sha256));
        place += 1;
        if let (Some(bytes), Some(mime)) = (bytes, data["mime"].as_str()) {
            *part = inline(mime, &bytes);
        }
    };
    for part in full["parts"].as_array_mut().into_iter().flatten() {
        if part.get("inlineData").is_some() {
            fill(part);
        } else if let Some(nested) = part
            .get_mut("functionResponse")
            .and_then(|result| result.get_mut("parts"))
            .and_then(Value::as_array_mut)
        {
            nested.iter_mut().for_each(&mut fill);
        }
    }
    full
}

/// `step` as an inline read serves it: each picture is a line of text that says what isn't
/// shown. A person's becomes a text part in its place. A tool's lines follow the result's own
/// text, whose `parts` can hold nothing but pictures and so are left out. `None` for a step
/// that names no picture. One that holds a picture's bytes itself, as a move wrote it before the
/// runner kept rows, is served as it always was.
pub(crate) fn without_pictures(step: &Value) -> Option<Value> {
    if !names_pictures(step) {
        return None;
    }
    let mut shown = step.clone();
    for part in shown["parts"].as_array_mut().into_iter().flatten() {
        if let Some(line) = part.get("inlineData").and_then(marker) {
            *part = json!({"text": line});
            continue;
        }
        let Some(result) = part
            .get_mut("functionResponse")
            .and_then(Value::as_object_mut)
        else {
            continue;
        };
        let Some(Value::Array(pictures)) = result.remove("parts") else {
            continue;
        };
        let lines = pictures
            .iter()
            .filter_map(|picture| marker(&picture["inlineData"]));
        let response = &mut result["response"];
        let field = if response["output"].is_string() {
            "output"
        } else {
            "error"
        };
        let own = response[field]
            .as_str()
            .filter(|text| !text.is_empty())
            .map(str::to_owned);
        let texts: Vec<String> = own.into_iter().chain(lines).collect();
        response[field] = json!(cortexkit_role_llm_runner::attachments::join_tool_result(
            &texts
        ));
    }
    Some(shown)
}

fn marker(data: &Value) -> Option<String> {
    if data["type"] != "media_ref" {
        return None;
    }
    let mime = data["mime"].as_str()?;
    Some(cortexkit_role_llm_runner::attachments::marker(
        media_kind(mime),
        mime,
        data["byte_size"].as_u64()?,
        data["sha256"].as_str()?,
        "not_requested",
    ))
}

#[cfg(test)]
mod tests;
