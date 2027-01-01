//! The pictures the agent keeps with a step.
//!
//! A person's picture is a file that the agent wrote into the chat's own folder, and the step
//! names the file. A tool's small picture stands in the step of the tool's result, with its
//! bytes. A picture that came with a chat from another harness stands in its step the same way,
//! because the module wrote that step itself ([`crate::antigravity::steps`]).
//!
//! The agent also writes a file for each picture of a tool, and names it in a line at the end
//! of the result's text. A large picture has only that file: the agent stores no record of it
//! and sends the model nothing but the line. The step's record of a picture proves that a line
//! is the agent's, and for a large one the folder does: only the agent writes to the folder of
//! this step in this conversation. A path is never opened as it stands. It is from when the step
//! was written, and the chat can have moved since, also to another computer. So a name counts
//! from the agent's `brain` folder on, and the file is looked for in this chat's own.

use super::{descriptor::Message, Journal, CONVERSATIONS};
use crate::runner::step_pictures::{Held, Owner, StepPictures};
use serde_json::{json, Value};
use std::path::{Component, Path, PathBuf};

/// The most bytes read from a picture's file. An upload can't be larger.
const MAX_FILE: u64 = 64 * 1024 * 1024;
/// The folder below the agent's own where it keeps each conversation's files.
const FILES: &str = "/brain/";
/// The folder in a conversation's that has a folder for the files of each step.
const STEP_FILES: &str = ".system_generated/steps";
const LINE_START: &str = "[Resource offloaded to ";
const LINE_END: char = ']';

/// A picture that a step names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mark {
    /// The line of the result's text, counted from 0, in which the agent names its file.
    pub line: Option<usize>,
    /// The agent's name of its file, as the step holds it.
    pub file: Option<String>,
    /// Whether the agent sends the picture to the model by itself.
    pub sent: bool,
}

struct Recorded<'a> {
    mime: &'a str,
    bytes: Option<&'a [u8]>,
    /// The agent's names for its file, as the step holds them.
    names: Vec<&'a str>,
    line: Option<usize>,
    /// Whether the step has a record of the picture, and not just a line.
    recorded: bool,
}

impl Recorded<'_> {
    fn mark(&self) -> Mark {
        Mark {
            line: self.line,
            file: self.names.first().map(|name| (*name).to_owned()),
            sent: self.recorded,
        }
    }
}

/// The file that `line` of a result's text names, if it is written the way the agent does it.
fn named(line: &str) -> Option<&str> {
    line.strip_prefix(LINE_START)?.strip_suffix(LINE_END)
}

/// The pictures of `step`, in the order the agent stored them.
fn recorded<'a>(step: &Message<'a>, idx: i64) -> Option<(Owner, Vec<Recorded<'a>>)> {
    let (owner, holder) = match step.number("type")? {
        super::PROMPT_STEP => (Owner::Person, step.named("user_input")?),
        super::TOOL_STEP => (Owner::Tool, step.named("generic")?.named("result")?),
        _ => return None,
    };
    let mut found: Vec<_> = holder
        .repeated("media")
        .filter_map(|media| {
            let bytes = media
                .bytes_or_tag("inline_data", 2)
                .filter(|bytes| !bytes.is_empty());
            let mut names: Vec<_> = ["uri", "source_uri"]
                .into_iter()
                .filter_map(|name| media.text(name))
                .filter(|name| !name.is_empty())
                .collect();
            names.dedup();
            // One that has neither can never be shown.
            (bytes.is_some() || !names.is_empty()).then_some(())?;
            Some(Recorded {
                mime: media.text_or_tag("mime_type", 1)?,
                bytes,
                names,
                line: None,
                recorded: true,
            })
        })
        .collect();
    if owner == Owner::Tool {
        if let Some(text) = holder.text("result") {
            // The agent names the conversation in the path of the step's full output.
            let conversation = holder.text("full_output_uri").and_then(|output| {
                let (conversation, rest) = below_files(output)?.split_once('/')?;
                (rest == format!("{STEP_FILES}/{idx}/output.txt")).then_some(conversation)
            });
            let folder = conversation.map(|own| format!("{own}/{STEP_FILES}/{idx}/"));
            find_lines(text, folder.as_deref(), &mut found);
        }
    }
    (!found.is_empty()).then_some((owner, found))
}

/// Give each of `found` the line of `text` that names it, and add the pictures that only a line
/// names, whose files stand in `folder`. The agent writes its lines at the end, so they are
/// looked for from there: a line of the tool's own that names the same file stands before them.
fn find_lines<'a>(text: &'a str, folder: Option<&str>, found: &mut Vec<Recorded<'a>>) {
    if !text.contains(LINE_START) {
        return;
    }
    let mut large = Vec::new();
    for (at, line) in text
        .split('\n')
        .enumerate()
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
    {
        let Some(name) = named(line) else { break };
        if large
            .iter()
            .any(|picture: &Recorded<'_>| picture.names.contains(&name))
        {
            break;
        }
        let own = found
            .iter_mut()
            .rev()
            .find(|picture| picture.line.is_none() && picture.names.contains(&name));
        if let Some(own) = own {
            own.line = Some(at);
        } else if found.iter().any(|picture| picture.names.contains(&name)) {
            break;
        } else if let Some(mime) = folder.and_then(|folder| large_picture(folder, name)) {
            large.push(Recorded {
                mime,
                bytes: None,
                names: vec![name],
                line: Some(at),
                recorded: false,
            });
        } else {
            break;
        }
    }
    found.extend(large);
    found.sort_by_key(|picture| picture.line);
}

/// `path` from the folder on that holds a folder for each of the agent's conversations.
fn below_files(path: &str) -> Option<&str> {
    path.rsplit_once(FILES).map(|(_, below)| below)
}

/// The type of the picture that the agent wrote as `name` into `folder`, the step's own below
/// the agent's files, by the ending it gave the file. `None` for any other name.
fn large_picture(folder: &str, name: &str) -> Option<&'static str> {
    let file = below_files(name)?.strip_prefix(folder)?;
    let (number, ending) = file.strip_prefix("media_")?.split_once('.')?;
    if number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some(match ending {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "bmp" => "image/bmp",
        "svg" => "image/svg+xml",
        "heic" => "image/heic",
        "tif" | "tiff" => "image/tiff",
        _ => return None,
    })
}

/// A kept transcript needs only a marker for a prompt's externally stored image.
fn external_prompt_images(owner: Owner, found: &[Recorded<'_>]) -> usize {
    if owner != Owner::Person {
        return 0;
    }
    found
        .iter()
        .filter(|image| {
            image.bytes.is_none() && !image.names.is_empty() && image.mime.starts_with("image/")
        })
        .count()
}

/// The pictures a step names and the number its prompt holds only by reference.
pub(super) fn marks(step: &Message<'_>, idx: i64) -> (Vec<Mark>, usize) {
    recorded(step, idx).map_or_else(
        || (Vec::new(), 0),
        |(owner, found)| {
            (
                found.iter().map(Recorded::mark).collect(),
                external_prompt_images(owner, &found),
            )
        },
    )
}

#[cfg(test)]
#[test]
fn kept_part_counts_a_prompt_image_reference_without_opening_its_file() {
    let found = [
        Recorded {
            mime: "image/png",
            bytes: None,
            names: vec!["missing.png"],
            line: None,
            recorded: true,
        },
        Recorded {
            mime: "image/png",
            bytes: Some(b"inline"),
            names: vec!["inline.png"],
            line: None,
            recorded: true,
        },
        Recorded {
            mime: "text/plain",
            bytes: None,
            names: vec!["missing.txt"],
            line: None,
            recorded: true,
        },
    ];
    assert_eq!(external_prompt_images(Owner::Person, &found), 1);
    assert_eq!(external_prompt_images(Owner::Tool, &found), 0);
}

/// Take the lines that name `marks` out of `text`, a result's text as the agent sends it.
pub(in crate::antigravity) fn without_lines(text: &str, marks: &[Mark]) -> String {
    let mut lines: Vec<&str> = text.split('\n').collect();
    for mark in marks.iter().rev().filter(|mark| mark.line.is_some()) {
        let own = lines
            .iter()
            .rposition(|line| named(line).is_some() && named(line) == mark.file.as_deref());
        if let Some(own) = own {
            lines.remove(own);
        }
    }
    lines.join("\n")
}

impl Journal {
    /// What the runner keeps of the pictures of step `body`, read as it is stored now. `None`
    /// for a step without any, or one whose pictures can't be read: it is then served as the
    /// agent stored it.
    pub(in crate::antigravity) fn pictures(
        &self,
        body: &Value,
    ) -> Result<Option<StepPictures>, String> {
        let idx = body["id"].as_str().and_then(|mid| self.names.index(mid));
        let (Some(idx), Some(digest)) = (idx, body["stepDigest"].as_str()) else {
            return Ok(None);
        };
        if !matches!(body["kind"].as_str(), Some("prompt" | "tool")) {
            return Ok(None);
        }
        let Some(payload) = self.sealed_payload(idx, digest)? else {
            return Ok(None);
        };
        let step = self.decoder.step(&payload)?;
        let Some((owner, found)) = recorded(&step, idx) else {
            return Ok(None);
        };
        let mut held = Vec::with_capacity(found.len());
        for picture in &found {
            let Some(bytes) = self.bytes_of(picture)? else {
                if !picture.recorded {
                    // Without the file nothing proves that the line isn't the tool's.
                    continue;
                }
                // The rows would name a picture whose digest nobody knows.
                tracing::warn!(target: "antigravity", step = idx,
                    "a picture of the chat has no readable file, so readers get its message without pictures");
                return Ok(None);
            };
            held.push(Held {
                mime: picture.mime.to_owned(),
                bytes,
                line: picture.line,
            });
        }
        Ok(StepPictures::of(body, owner, &held))
    }

    /// Add to `body`, a step as it is stored, the pictures that the agent sends with it. One
    /// whose file is gone has no bytes.
    pub(in crate::antigravity) fn add_sent_pictures(
        &self,
        idx: i64,
        body: &mut Value,
    ) -> Result<(), String> {
        let Some(payload) = self.newest_payload(idx)? else {
            return Ok(());
        };
        let step = self.decoder.step(&payload)?;
        let Some((owner, found)) = recorded(&step, idx) else {
            return Ok(());
        };
        let mut sent = Vec::new();
        for picture in found.iter().filter(|picture| picture.recorded) {
            let bytes = self.bytes_of(picture)?.unwrap_or_default();
            sent.push(crate::runner::step_pictures::inline(picture.mime, &bytes));
        }
        let Some(parts) = body["parts"].as_array_mut().filter(|_| !sent.is_empty()) else {
            return Ok(());
        };
        match owner {
            Owner::Person => {
                parts.retain(|part| part.get("inlineData").is_none());
                parts.extend(sent);
            }
            Owner::Tool => {
                if let Some(result) = parts
                    .first_mut()
                    .and_then(|p| p.get_mut("functionResponse"))
                {
                    result["parts"] = json!(sent);
                }
            }
        }
        Ok(())
    }

    /// The bytes of picture `place` of step `idx`, `None` when they are gone.
    pub(in crate::antigravity) fn picture(
        &self,
        idx: i64,
        place: usize,
    ) -> Result<Option<Vec<u8>>, String> {
        let Some(payload) = self.newest_payload(idx)? else {
            return Ok(None);
        };
        let step = self.decoder.step(&payload)?;
        match recorded(&step, idx).and_then(|(_, found)| found.into_iter().nth(place)) {
            Some(picture) => self.bytes_of(&picture),
            None => Ok(None),
        }
    }

    fn bytes_of(&self, picture: &Recorded<'_>) -> Result<Option<Vec<u8>>, String> {
        if let Some(bytes) = picture.bytes {
            return Ok(Some(bytes.to_vec()));
        }
        for name in &picture.names {
            let Some(file) = own_file(&self.file, name) else {
                continue;
            };
            if let Some(bytes) = read(&file)? {
                return Ok(Some(bytes));
            }
        }
        Ok(None)
    }
}

/// The file of the chat whose step database is `journal` that the agent named `name`. Nothing
/// outside the chat's own folder is read.
fn own_file(journal: &Path, name: &str) -> Option<PathBuf> {
    let name = name.replace('\\', "/");
    let below = Path::new(below_files(&name)?);
    let agent = journal
        .parent()
        .filter(|folder| folder.ends_with(CONVERSATIONS))?
        .parent()?;
    below
        .components()
        .all(|part| matches!(part, Component::Normal(_)))
        .then(|| agent.join("brain").join(below))
}

fn read(file: &Path) -> Result<Option<Vec<u8>>, String> {
    use std::io::Read as _;
    #[cfg(test)]
    super::tests::FILES_READ.with(|reads| reads.set(reads.get() + 1));
    match std::fs::symlink_metadata(file) {
        Ok(found) if !crate::private_fs::regular(&found) => return Ok(None),
        _ => {}
    }
    let opened = match crate::private_fs::open_regular(file) {
        Ok(opened) => opened,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("a picture of the chat can't be opened: {error}")),
    };
    let mut bytes = Vec::new();
    opened
        .take(MAX_FILE + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("a picture of the chat can't be read: {error}"))?;
    Ok((bytes.len() as u64 <= MAX_FILE).then_some(bytes))
}

#[cfg(test)]
mod tests;
