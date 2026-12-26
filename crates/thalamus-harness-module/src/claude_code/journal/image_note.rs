//! The note Claude Code 2.1.318 adds to a user message for each image it is sent, naming
//! the copy it saved in the session's private folder, and the rule that takes it out of
//! what the model and readers see.
//!
//! Claude Code saves each image of a prompt under its TMPDIR, which is inside the
//! session's private folder (`<folder>/tmp/claude-<uid>/<project>/<session id>/images/
//! <n>.<ext>`). After all of the prompt's media blocks (images and documents) it adds one
//! text block per image naming that copy. The block takes one of three forms, read from
//! the 2.1.318 binary (the function that writes them) and measured on its session files:
//!
//! - [`SOURCE`]`<path>]`, when the image went to the model at its own size;
//! - [`SOURCE`]`<path>, original WxH, displayed at wxh. Multiply coordinates by F to map to
//!   original image.]`, when Claude Code shrank the image;
//! - [`SOURCE_UNSIZED`]`<path>]`, when Claude Code couldn't tell the image's size.
//!
//! The path names the session's private folder, and the apps would show the block as the
//! person's own words. On a session whose host-text rules are at least [`SINCE`], the
//! gateway takes the notes out of every model request it forwards and the session-file
//! reader out of every message it reads, both by [`Notes::plan`], so the model and every
//! reader see the same messages. The first and third forms go whole. The second keeps its
//! size sentence, which the model needs to map coordinates on the shrunk image, rebuilt
//! from the parsed numbers in Claude Code's own wording ([`RESIZED`]) without the path.
//!
//! Claude Code writes the same notes inside a tool's result, after the result's images,
//! as blocks of the `tool_result`'s content. From host-text rules
//! [`IN_TOOL_RESULTS_SINCE`] on, those are taken out the same way, each `tool_result`'s
//! content read as a message's blocks are.
//!
//! A block is taken only when all of these hold:
//! - it is a whole text block (members `type` and `text`, and the `cache_control` Claude
//!   Code puts on a request's last block) whose text is one of the forms, character for
//!   character;
//! - it is in a user message, among the text blocks right after a run of media blocks,
//!   and no more of them than the run has images: where Claude Code puts its notes. A
//!   person's own text comes before the files it was sent with;
//! - its path is under the session's own private folder, with no `.`, `..` or empty step.
//!   The folder can be the one this chat had on another computer, before a move or before the
//!   backup was taken into use here: `<data folder>/claude-code/sessions/<its name>`, whose
//!   name is the chat's own everywhere.
//!
//! Everything else stays as Claude Code wrote it, including the same text typed by the
//! person.
use serde_json::Value;
use std::path::Path;

/// How Claude Code 2.1.318 starts the note for an image it sent at its own size, and for
/// one it shrank; the path follows.
pub const SOURCE: &str = "[Image: source: ";

/// How Claude Code 2.1.318 starts the note for an image whose size it couldn't tell; the
/// path follows, then `]`.
pub const SOURCE_UNSIZED: &str = "[Image source: ";

/// The note Claude Code 2.1.318 writes for an image it shrank, with no path: the original
/// width and height, the width and height sent, and the scale between them with two
/// decimals, each in place of a `{}`. A shrunk image's note with a path is [`SOURCE`], the
/// path, `, `, and this text after its `[Image: `. It is also the text such a note keeps.
pub const RESIZED: &str = "[Image: original {}x{}, displayed at {}x{}. Multiply coordinates by {} to map to original image.]";

/// The host-text rules version (`runner::host::Launch::host_text_rules`) from which a
/// Claude Code session's image notes are taken out. A session recorded with an earlier
/// version, or with none, keeps them.
pub const SINCE: u32 = 1;

/// The host-text rules version from which the notes Claude Code writes inside a tool's
/// result, after the result's images, are taken out too, by the same rule: a session
/// recorded with an earlier version keeps them there.
pub const IN_TOOL_RESULTS_SINCE: u32 = 2;

// Crate split compatibility: use the runner codec when Claude Code is a crate.
pub use crate::runner::store::entry_codec::anthropic_formats::{Block, TEXT_MEMBERS};

/// What becomes of a note.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// The block goes.
    Remove,
    /// The block stays with this text.
    Text(String),
}

/// The image-note rule of one session: its private folder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notes {
    /// The folder as the host names it, and its canonical form when that differs, each
    /// without a trailing `/`. A note's path is taken in either form.
    folders: Vec<String>,
    /// The folder's name, when it is where the host keeps its sessions' folders.
    name: Option<String>,
    /// Whether the notes inside a `tool_result` block's content are taken out too
    /// ([`IN_TOOL_RESULTS_SINCE`]).
    in_tool_results: bool,
}

impl Notes {
    /// The rule for the session whose private folder is `folder`, for a user message's own
    /// blocks only.
    pub fn new(folder: &Path) -> Self {
        let mut folders = Vec::new();
        for form in [
            Some(folder.to_path_buf()),
            std::fs::canonicalize(folder).ok(),
        ]
        .into_iter()
        .flatten()
        {
            if let Some(text) = form.to_str() {
                let text = text.trim_end_matches('/').to_owned();
                if !text.is_empty() && !folders.contains(&text) {
                    folders.push(text);
                }
            }
        }
        let name = |at: Option<&Path>| at?.file_name()?.to_str().map(str::to_owned);
        let hosted = name(folder.parent()).as_deref() == Some("sessions")
            && name(folder.parent().and_then(Path::parent)).as_deref() == Some("claude-code");
        Self {
            folders,
            name: name(Some(folder)).filter(|_| hosted),
            in_tool_results: false,
        }
    }

    /// This rule, taking the notes inside a `tool_result` block's content out too.
    pub fn in_tool_results(mut self) -> Self {
        self.in_tool_results = true;
        self
    }

    /// Whether the notes inside a `tool_result` block's content are taken out too.
    pub fn takes_tool_results(&self) -> bool {
        self.in_tool_results
    }

    /// The rule for the session whose Claude Code session file is `file`, when the session
    /// was recorded with host-text rules `rules` (0 when it was recorded with none):
    /// `None` before [`SINCE`], and when `file` isn't where Claude Code keeps a session's
    /// file in a private folder ([`super::super::process::session_folder`]). The host and
    /// every reader of the session's history decide by this one call.
    pub fn for_session(file: &Path, rules: u32) -> Option<Self> {
        if rules < SINCE {
            return None;
        }
        let notes = Self::new(&super::super::process::session_folder(file)?);
        Some(if rules >= IN_TOOL_RESULTS_SINCE {
            notes.in_tool_results()
        } else {
            notes
        })
    }

    /// What becomes of each note among `blocks`, a user message's blocks in order, by
    /// position. Blocks not named stay as they are.
    pub fn plan(&self, blocks: &[Block<'_>]) -> Vec<(usize, Change)> {
        let mut changes = Vec::new();
        // The images of the run of media blocks before the notes being read, how many
        // notes followed it so far, and whether only notes stand between it and here.
        let (mut images, mut notes, mut after_media) = (0usize, 0usize, false);
        for (at, block) in blocks.iter().enumerate() {
            match block {
                Block::Image | Block::Document => {
                    if notes > 0 {
                        images = 0;
                        notes = 0;
                    }
                    if *block == Block::Image {
                        images += 1;
                    }
                    after_media = true;
                }
                Block::Text(text) if after_media && notes < images => match self.change(text) {
                    Some(change) => {
                        notes += 1;
                        changes.push((at, change));
                    }
                    None => (images, notes, after_media) = (0, 0, false),
                },
                _ => (images, notes, after_media) = (0, 0, false),
            }
        }
        changes
    }

    /// What becomes of a whole text block holding `text` where a note may stand: `None`
    /// unless `text` is one of the note's forms naming a path in this session's folder. A
    /// text after [`SOURCE`] that holds `, original ` is read only as a shrunk image's
    /// note: a path holding those words couldn't be told from one.
    pub fn change(&self, text: &str) -> Option<Change> {
        if let Some(rest) = text.strip_prefix(SOURCE) {
            if rest.contains(&format!(", {}", resized_opening())) {
                let (path, sizes) = resized(rest)?;
                return self
                    .private(path)
                    .then(|| Change::Text(fill(RESIZED, &sizes)));
            }
            let path = rest.strip_suffix(']')?;
            return self.private(path).then_some(Change::Remove);
        }
        let path = text.strip_prefix(SOURCE_UNSIZED)?.strip_suffix(']')?;
        self.private(path).then_some(Change::Remove)
    }

    /// Whether `path` names something under the session's folder, step by plain step.
    fn private(&self, path: &str) -> bool {
        self.elsewhere(path)
            || self.folders.iter().any(|folder| {
                path.strip_prefix(folder.as_str())
                    .and_then(|rest| rest.strip_prefix('/'))
                    .is_some_and(|rest| {
                        !rest.chars().any(char::is_control)
                            && rest.split('/').all(|step| !matches!(step, "" | "." | ".."))
                    })
            })
    }

    /// Whether `path` names something under the folder that this session has, or had, on any
    /// computer. Windows writes its paths with `\`.
    fn elsewhere(&self, path: &str) -> bool {
        let Some(name) = self.name.as_deref() else {
            return false;
        };
        let steps: Vec<&str> = path.split(['/', '\\']).collect();
        let absolute = steps[0].is_empty() || steps[0].ends_with(':');
        let own = ["claude-code", "sessions", name];
        let Some(at) = steps.windows(3).position(|three| three == own) else {
            return false;
        };
        let below = &steps[at + 3..];
        absolute
            && !below.is_empty()
            && !below.iter().any(|step| matches!(*step, "" | "." | ".."))
            && !path.chars().any(char::is_control)
    }

    /// Take the notes out of `message`, a Messages API message read from Claude Code's
    /// session file, by [`Self::plan`]: a note in the first or third form goes, a shrunk
    /// image's note keeps its size sentence, and a cache marker on a note that goes moves
    /// to the nearest block kept before it, as the gateway moves it. With
    /// [`Self::takes_tool_results`], the content of each `tool_result` block is planned and
    /// changed the same way. Answers whether the message changed.
    pub fn strip_message(&self, message: &mut Value) -> bool {
        if message["role"] != "user" {
            return false;
        }
        let Some(blocks) = message.get_mut("content").and_then(Value::as_array_mut) else {
            return false;
        };
        let mut changed = false;
        if self.in_tool_results {
            for block in blocks.iter_mut() {
                if block["type"] != "tool_result" {
                    continue;
                }
                if let Some(nested) = block.get_mut("content").and_then(Value::as_array_mut) {
                    changed |= self.strip_blocks(nested);
                }
            }
        }
        self.strip_blocks(blocks) || changed
    }

    /// [`Self::strip_message`] on one list of blocks.
    fn strip_blocks(&self, blocks: &mut Vec<Value>) -> bool {
        let changes = {
            let kinds: Vec<Block<'_>> = blocks.iter().map(block_of).collect();
            self.plan(&kinds)
        };
        if changes.is_empty() {
            return false;
        }
        let removed: Vec<usize> = changes
            .iter()
            .filter(|(_, change)| *change == Change::Remove)
            .map(|(at, _)| *at)
            .collect();
        for (at, change) in &changes {
            if let Change::Text(text) = change {
                blocks[*at]["text"] = Value::String(text.clone());
            }
        }
        for &at in &removed {
            let Some(marker) = blocks[at].get("cache_control").cloned() else {
                continue;
            };
            if let Some(kept) = (0..at).rev().find(|before| !removed.contains(before)) {
                if let Some(block) = blocks[kept].as_object_mut() {
                    block.entry("cache_control").or_insert(marker);
                }
            }
        }
        for &at in removed.iter().rev() {
            blocks.remove(at);
        }
        true
    }
}

// Crate split compatibility: use the runner codec when Claude Code is a crate.
pub use crate::runner::store::entry_codec::anthropic_formats::block_of;

/// [`RESIZED`]'s text after its `[Image: `: what follows the path and `, ` in a shrunk
/// image's note.
fn resized_tail() -> &'static str {
    RESIZED.strip_prefix("[Image: ").unwrap_or(RESIZED)
}

/// The words a shrunk image's note puts right after the path and `, `: `original `.
fn resized_opening() -> &'static str {
    resized_tail().split("{}").next().unwrap_or_default()
}

/// The path and the sizes of a shrunk image's note, `rest` being its text after
/// [`SOURCE`]: the path, `, `, then [`RESIZED`]'s text after its `[Image: ` with each `{}`
/// filled. The sizes are the four dimensions, whole numbers without leading zeros, of
/// which the original and the sent differ, then the scale with two decimals.
fn resized(rest: &str) -> Option<(&str, Vec<&str>)> {
    let at = rest.rfind(&format!(", {}", resized_opening()))?;
    let sizes = parse(resized_tail(), &rest[at + 2..])?;
    let [width, height, shown_width, shown_height, scale] = sizes[..] else {
        return None;
    };
    let whole = |text: &str| {
        !text.is_empty() && !text.starts_with('0') && text.bytes().all(|b| b.is_ascii_digit())
    };
    let decimal = scale.split_once('.').is_some_and(|(units, cents)| {
        (units == "0" || whole(units))
            && cents.len() == 2
            && cents.bytes().all(|b| b.is_ascii_digit())
    });
    let shrunk = (width, height) != (shown_width, shown_height);
    ([width, height, shown_width, shown_height]
        .into_iter()
        .all(whole)
        && decimal
        && shrunk)
        .then(|| (&rest[..at], sizes))
}

/// The values standing in each `{}` of `template` in `text`, when `text` is the template
/// with every `{}` filled by text that holds no part of the template after it.
fn parse<'a>(template: &str, text: &'a str) -> Option<Vec<&'a str>> {
    let mut pieces = template.split("{}");
    let mut rest = text.strip_prefix(pieces.next()?)?;
    let mut values = Vec::new();
    for piece in pieces {
        let end = if piece.is_empty() {
            rest.len()
        } else {
            rest.find(piece)?
        };
        values.push(&rest[..end]);
        rest = &rest[end + piece.len()..];
    }
    rest.is_empty().then_some(values)
}

/// `template` with each `{}` filled by the next of `values`.
fn fill(template: &str, values: &[&str]) -> String {
    let mut out = String::with_capacity(template.len() + 16);
    let mut pieces = template.split("{}");
    out.push_str(pieces.next().unwrap_or_default());
    for (piece, value) in pieces.zip(values) {
        out.push_str(value);
        out.push_str(piece);
    }
    out
}

#[cfg(test)]
mod tests;
