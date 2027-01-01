//! A chat's messages in use as a move package: the contract's `harness-move/v1` form, JSON
//! lines with a header first and one message per line, and the photos and files beside them.
//!
//! [`write`] reads the messages after the chat's border in bounded pages from the producer
//! that also serves closed messages ([`crate::runner::closed`]). The header comes first and
//! names the totals, which are known only at the end. So the messages go to a private file
//! first, one line each, and are then copied behind the header through the contract's
//! `Encoder`, one line at a time. Neither pass holds more than a page.
//!
//! A package has a folder of its own:
//!
//! - `package.jsonl`: the package. It gets its name last, so a folder with this file holds a
//!   whole package.
//! - `media.jsonl`: one line per media reference the package uses. Only these are served.
//! - `media/<sha256>`: the bytes, each content once, also when several messages show it. An empty
//!   `media/<sha256>.gone` instead says that nobody has them any more.
//!
//! What can't be expressed refuses the whole package and names the message. Nothing is left
//! out silently, except what [`entry`] lists.

mod entry;
pub(super) mod facts;
mod pages;
mod signatures;
#[cfg(test)]
mod tests;

pub(super) use pages::media_gone;
#[cfg(test)]
use pages::Page;
pub use pages::{media_page, medium, page, remove, PAGE_MAX};
pub(super) use pages::{MEDIA, PACKAGE};

use super::{border, files, unavailable, Refusal, Runner};
use crate::private_fs;
use crate::runner::closed::{message_refusal, ClosedBase, ClosedHistory, InUse, LaterResult};
use cortexkit_role_llm_runner::errors::HARNESS_MOVE_SOURCE_ADVANCED;
use cortexkit_role_llm_runner::harness_move::{
    CodecError, Compaction, Decoder, Encoder, Entry, Header, MediaRef, MediaTotals, Model, Source,
    Through,
};
use cortexkit_role_llm_runner::sealed::SealedParts;
use pages::{Listed, LIST};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thalamus_harness_archive::{Medium, ResultPlace, SealedThrough as Border};

/// The bounds of one page read from the harness.
const PAGE: usize = 64;
const PAGE_BYTES: usize = 64 << 20;

#[cfg(test)]
tokio::task_local! {
    pub(super) static SAMPLE_PACKAGE_ID: &'static str;
}

fn package_id() -> String {
    #[cfg(test)]
    if let Ok(id) = SAMPLE_PACKAGE_ID.try_with(|id| (*id).to_owned()) {
        return id;
    }
    format!("pkg_{}", uuid::Uuid::new_v4().simple())
}

/// What the caller knows about the package and the source can't tell itself.
#[derive(Clone, Debug)]
pub struct HeaderFacts {
    /// The module id of this runner.
    pub runner_module: String,
    /// The model the chat runs on now.
    pub model: Model,
    /// The newest message as the caller knows it. Another one refuses the package.
    pub through: Through,
    /// The chat's sealed parts, `None` for a package without sealed history. Their last message
    /// is the border. An empty list says that nothing of the chat is closed yet.
    pub sealed: Option<SealedParts>,
    /// Only with `sealed`: an importer needs it to number and list what it writes.
    pub list: Option<ListTold>,
    /// The compaction provider's newest summary, for display only.
    pub summary: Option<Value>,
    pub created_at_ms: i64,
}

/// What the header of a package after a border says about numbers and compaction.
#[derive(Clone, Debug, PartialEq)]
pub struct ListTold {
    /// The highest part number that the chat ever gave, also to messages that are gone.
    pub tag_floor: u64,
    pub compaction: Option<Compaction>,
}

pub(super) fn tell(header: &mut Header, told: Option<ListTold>) {
    if let Some(told) = told {
        header.tag_floor = Some(told.tag_floor);
        header.compaction = told.compaction;
    }
}

/// A finished package.
#[derive(Clone, Debug, PartialEq)]
pub struct Written {
    pub package_id: String,
    /// Size and SHA-256 of `package.jsonl`.
    pub bytes: u64,
    pub sha256: String,
    /// The number of messages, one line each.
    pub entries: u64,
    /// The distinct media references of the messages and the sum of their sizes.
    pub media: MediaTotals,
}

/// Write the messages of `reference` after the border `after`, all of them when there is
/// none, as a package into `folder`, which belongs to this package alone. A package that a
/// stop left there before the caller recorded it is replaced.
///
/// Refuses `harness_move_source_advanced` when the newest message isn't `facts.through`,
/// `history_changed` when the chat's messages changed while they were read, and
/// `closed_message_unavailable` with the message's number when one can't be carried. After a
/// refusal the folder holds nothing of the package.
pub async fn write(
    runner: &Runner,
    reference: &str,
    after: Option<&Border>,
    facts: HeaderFacts,
    folder: &Path,
) -> Result<Written, Refusal> {
    let history = runner.closed_history(reference).await?;
    let harness = history.current(runner)?.harness;
    let hosts = runner.move_hosts.clone();
    let plan_name: PlanName =
        Arc::new(move |name| entry::plan_name(&harness, name, hosts.as_ref()).to_owned());
    write_from(runner, reference, &history, after, facts, plan_name, folder).await
}

/// Gives the plan's own name of a tool for the name the harness stores.
type PlanName = Arc<dyn Fn(&str) -> String + Send + Sync>;

async fn write_from(
    runner: &Runner,
    reference: &str,
    history: &ClosedHistory,
    after: Option<&Border>,
    facts: HeaderFacts,
    plan_name: PlanName,
    folder: &Path,
) -> Result<Written, Refusal> {
    let session = history.current(runner)?;
    check_after(runner, reference, history, &session.lineage, after, &facts)?;
    let newest = history
        .newest(runner)?
        .filter(|(last, _)| after.is_none_or(|border| *last > border.ordinal))
        .or_else(|| after.map(|border| (border.ordinal, border.mid.clone())));
    let Some(newest) = newest.clone().filter(|(last, mid)| {
        (*last, mid.as_str()) == (facts.through.source_entry, facts.through.mid.as_str())
    }) else {
        return Err(Refusal::new(
            HARNESS_MOVE_SOURCE_ADVANCED,
            "the chat's newest message isn't the one the move was asked for",
            Some(json!({"newest_mid": newest.map(|(_, mid)| mid)})),
        ));
    };

    let owned = folder.to_path_buf();
    let mut draft = blocking(move || Draft::start(owned)).await?;
    let mut base = after.map(|border| ClosedBase {
        ordinal: border.ordinal,
        tag: border.tag_checkpoint,
    });
    let mut from = after.map_or(1, |border| border.ordinal + 1);
    let stamps = runner.serves_turn_end_stamps();
    while from <= newest.0 {
        let mut page = runner
            .in_use_page(history, from, PAGE, PAGE_BYTES, base)
            .await?;
        leave_out_carried_notes(runner, reference, &mut page.messages)?;
        if !stamps {
            for message in &mut page.messages {
                message.message.facts.remove("turn_end_word");
            }
        }
        base = page.next;
        from = page
            .next
            .map_or(newest.0.saturating_add(1), |next| next.ordinal + 1);
        let harness = session.harness.clone();
        let plan_name = plan_name.clone();
        draft = blocking(move || {
            let mut draft = draft;
            for message in page.messages {
                draft.add(&harness, message, plan_name.as_ref())?;
            }
            Ok(draft)
        })
        .await?;
    }
    let mut source = Source::new(
        facts.runner_module,
        session.harness.clone(),
        reference.to_owned(),
        facts.model,
    );
    // Only an importer of a chat with sealed parts needs it, and older ones refuse a member
    // that they don't know.
    if facts.sealed.is_some() {
        source = source.with_session(&session.session);
    }
    let mut header = Header::new(
        package_id(),
        source,
        facts.through,
        draft.count,
        draft.media.totals.clone(),
        facts.created_at_ms,
    );
    header.summary = facts.summary;
    header.sealed = facts.sealed;
    tell(&mut header, facts.list);
    let (draft, written) = blocking(move || {
        let mut draft = draft;
        let written = draft.encode(header)?;
        Ok((draft, written))
    })
    .await?;
    // The last look, right before the package gets its name.
    history.still_newest(runner)?;
    blocking(move || draft.publish()).await?;
    Ok(written)
}

/// Leave out the notices of the messages that an earlier change of harness brought here. That
/// change wrote each note into the result's own text. A reader takes a notice for a note beside
/// the result, and would show it to the model a second time.
fn leave_out_carried_notes(
    runner: &Runner,
    reference: &str,
    messages: &mut [InUse],
) -> Result<(), Refusal> {
    let mids: Vec<&str> = messages
        .iter()
        .map(|message| message.message.entry.mid.as_str())
        .collect();
    let moved = runner
        .store
        .read(reference, |tx| tx.moved_messages(&mids))?;
    for message in messages {
        if moved.contains_key(&message.message.entry.mid) {
            message.message.facts.remove("notices");
        }
    }
    Ok(())
}

/// Check that `after` is the border the caller's parts end at and a message of this chat.
fn check_after(
    runner: &Runner,
    reference: &str,
    history: &ClosedHistory,
    lineage: &str,
    after: Option<&Border>,
    facts: &HeaderFacts,
) -> Result<(), Refusal> {
    let first = runner
        .store
        .read(reference, |tx| tx.entry_bounds(lineage))?
        .map(|(first, _)| first);
    // An index that holds nothing yet can still have a border.
    let own = runner.border_of(reference, first.unwrap_or(u64::MAX))?;
    let last = facts
        .sealed
        .as_ref()
        .map(|sealed| sealed.parts.last().map(|part| &part.through));
    let Some(after) = after else {
        return match (own, last) {
            (Some(_), _) => Err(border::required()),
            (None, Some(Some(_))) => Err(border::mismatch()),
            // Without a part, or with none asked for, the package holds the chat from its start.
            (None, Some(None) | None) => Ok(()),
        };
    };
    let named = last.flatten().is_some_and(|through| {
        (
            through.ordinal,
            through.mid.as_str(),
            through.tag_checkpoint,
        ) == (after.ordinal, after.mid.as_str(), after.tag_checkpoint)
    });
    let known = match &own {
        Some(own) if own.ordinal >= after.ordinal => own == after,
        _ => history
            .mids(runner, after.ordinal, after.ordinal)?
            .is_some_and(|mids| mids == [after.mid.as_str()]),
    };
    if named && known {
        Ok(())
    } else {
        Err(border::mismatch())
    }
}

/// Run file work where it may block. When the caller goes away meanwhile, the work's result is
/// dropped, and with it a draft and its files.
pub(super) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, Refusal> + Send + 'static,
) -> Result<T, Refusal> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(unavailable)?
}

/// A package being written, in a private folder inside the package's folder. Dropping it
/// deletes everything it wrote.
struct Draft {
    folder: PathBuf,
    staging: private_fs::TempDir,
    /// The messages, one line each, until the header is known.
    lines: BufWriter<File>,
    count: u64,
    media: Media,
    /// Results that later messages have to hold, by message.
    awaited: BTreeMap<u64, Vec<Awaited>>,
    /// Lets a test change the package file before it is read back.
    #[cfg(test)]
    before_read_back: Option<fn(&Path)>,
}

/// A result that a call took from a later message: the call's message and id, and the place.
type Awaited = (u64, String, usize);

const LINES: &str = "messages.jsonl";

impl Draft {
    fn start(folder: PathBuf) -> Result<Self, Refusal> {
        files::parents(&folder.join(PACKAGE))?;
        remove(&folder)?;
        let staging = private_fs::temp_dir_in(&folder, |path, error| {
            tracing::warn!(path = %path.display(), %error, "an unfinished move package couldn't be deleted");
        })
        .map_err(unavailable)?;
        let lines = private_fs::create_file(&staging.path().join(LINES)).map_err(unavailable)?;
        Ok(Self {
            media: Media::new(staging.path().join(MEDIA)),
            folder,
            staging,
            lines: BufWriter::new(lines),
            count: 0,
            awaited: BTreeMap::new(),
            #[cfg(test)]
            before_read_back: None,
        })
    }

    fn add(
        &mut self,
        harness: &str,
        message: InUse,
        plan_name: &dyn Fn(&str) -> String,
    ) -> Result<(), Refusal> {
        self.expect(&message)?;
        let entry = entry::entry(harness, &message, plan_name, |medium| {
            self.media.keep(medium)
        })?;
        serde_json::to_writer(&mut self.lines, &entry).map_err(unavailable)?;
        self.lines.write_all(b"\n").map_err(unavailable)?;
        self.count += 1;
        Ok(())
    }

    /// A call names the message that stores its result, and that message names the call. Both
    /// are found on their own, so they must agree. A result whose call isn't in the package
    /// would be lost, and a call without its result would look open.
    fn expect(&mut self, message: &InUse) -> Result<(), Refusal> {
        let ordinal = message.message.entry.ordinal;
        let mut awaited = self.awaited.remove(&ordinal).unwrap_or_default();
        let mut held: Vec<Awaited> = message
            .message
            .results
            .iter()
            .map(
                |ResultPlace {
                     call,
                     call_id,
                     index,
                 }| (*call, call_id.clone(), *index),
            )
            .collect();
        awaited.sort();
        held.sort();
        if awaited != held {
            return Err(message_refusal(
                ordinal,
                &message.message.entry.mid,
                "the results stored in this message don't answer the calls in the package",
            ));
        }
        for LaterResult {
            call_id,
            ordinal: at,
            index,
            ..
        } in &message.later
        {
            self.awaited
                .entry(*at)
                .or_default()
                .push((ordinal, call_id.clone(), *index));
        }
        Ok(())
    }

    /// Write the package file behind `header` and read it back.
    fn encode(&mut self, header: Header) -> Result<Written, Refusal> {
        self.lines.flush().map_err(unavailable)?;
        let path = self.staging.path().join(PACKAGE);
        let file = private_fs::create_file(&path).map_err(unavailable)?;
        let out = Counted::new(BufWriter::new(file));
        let package_id = header.package_id.clone();
        let media = header.media.clone();
        let invalid = |error| codec_refusal(error, None);
        let mut encoder = Encoder::new(out, header).map_err(invalid)?;
        let lines =
            private_fs::open_regular(&self.staging.path().join(LINES)).map_err(unavailable)?;
        let mut lines = BufReader::new(lines);
        let mut line = Vec::new();
        loop {
            line.clear();
            if lines.read_until(b'\n', &mut line).map_err(unavailable)? == 0 {
                break;
            }
            let entry: Entry = serde_json::from_slice(&line).map_err(unavailable)?;
            encoder
                .write_entry(&entry)
                .map_err(|error| codec_refusal(error, Some(&entry)))?;
        }
        let entries = encoder.entries_written();
        let mut out = encoder.finish().map_err(invalid)?;
        out.flush().map_err(unavailable)?;
        out.inner.get_ref().sync_all().map_err(unavailable)?;
        let (bytes, sha256) = out.digest();

        #[cfg(test)]
        if let Some(change) = self.before_read_back {
            change(&path);
        }
        let file = private_fs::open_regular(&path).map_err(unavailable)?;
        let mut stored = Counted::new(file);
        Decoder::new(BufReader::new(&mut stored))
            .and_then(Decoder::finish)
            .map_err(invalid)?;
        if stored.digest() != (bytes, sha256.clone()) {
            return Err(unavailable(
                "the package read back differs from what was written",
            ));
        }
        self.media.list(&self.staging.path().join(LIST))?;
        Ok(Written {
            package_id,
            bytes,
            sha256,
            entries,
            media,
        })
    }

    /// Give the files their names, the package itself last.
    fn publish(self) -> Result<(), Refusal> {
        let published = self.rename();
        if published.is_err() {
            if let Err(error) = remove(&self.folder) {
                tracing::warn!(path = %self.folder.display(), error = %error.message,
                    "a half-published move package couldn't be deleted");
            }
        }
        published
    }

    fn rename(&self) -> Result<(), Refusal> {
        let sync = |path: &Path| {
            crate::agent_data::receive::stage::sync_directory(path)
                .map_err(|error| unavailable(error.message))
        };
        if self.media.made {
            sync(&self.media.folder)?;
            std::fs::rename(&self.media.folder, self.folder.join(MEDIA)).map_err(unavailable)?;
        }
        for name in [LIST, PACKAGE] {
            std::fs::rename(self.staging.path().join(name), self.folder.join(name))
                .map_err(unavailable)?;
            sync(&self.folder)?;
        }
        Ok(())
    }
}

/// The package's media: which contents are stored, and the references to them.
struct Media {
    folder: PathBuf,
    made: bool,
    /// The types each content is shown as, by digest. A reference names one content with one
    /// type, so the same bytes under two types need two references to one file.
    types: HashMap<String, Vec<String>>,
    listed: Vec<Listed>,
    totals: MediaTotals,
}

impl Media {
    fn new(folder: PathBuf) -> Self {
        Self {
            folder,
            made: false,
            types: HashMap::new(),
            listed: Vec::new(),
            totals: MediaTotals::new(0, 0),
        }
    }

    /// Store the bytes unless they are stored already, and answer the reference to them.
    fn keep(&mut self, medium: &Medium) -> Result<MediaRef, Refusal> {
        let sha256 = medium.bytes.sha256();
        let bytes = medium.bytes.size();
        let types = self.types.entry(sha256.clone()).or_default();
        let known = types.iter().position(|mime| *mime == medium.mime);
        let nth = known.unwrap_or(types.len());
        let media_ref = match nth {
            0 => sha256.clone(),
            n => format!("{sha256}.{n}"),
        };
        if known.is_none() {
            if types.is_empty() {
                if !std::mem::replace(&mut self.made, true) {
                    private_fs::create_dir(&self.folder).map_err(unavailable)?;
                }
                let gone = medium.bytes.is_gone();
                let name = if gone {
                    pages::gone(&sha256)
                } else {
                    sha256.clone()
                };
                let mut file =
                    private_fs::create_file(&self.folder.join(name)).map_err(unavailable)?;
                if !gone {
                    let content = medium.bytes.read().map_err(unavailable)?;
                    file.write_all(&content).map_err(unavailable)?;
                }
                file.sync_all().map_err(unavailable)?;
            }
            types.push(medium.mime.clone());
            self.totals.count += 1;
            self.totals.bytes += bytes;
            self.listed.push(Listed {
                media_ref: media_ref.clone(),
                sha256: sha256.clone(),
                bytes,
            });
        }
        Ok(MediaRef::new(media_ref, medium.mime.clone(), bytes, sha256))
    }

    fn list(&self, path: &Path) -> Result<(), Refusal> {
        let file = private_fs::create_file(path).map_err(unavailable)?;
        let mut out = BufWriter::new(file);
        for listed in &self.listed {
            serde_json::to_writer(&mut out, listed).map_err(unavailable)?;
            out.write_all(b"\n").map_err(unavailable)?;
        }
        out.flush().map_err(unavailable)?;
        out.get_ref().sync_all().map_err(unavailable)
    }
}

/// Counts and digests what passes through.
struct Counted<T> {
    inner: T,
    bytes: u64,
    sha256: Sha256,
}

impl<T> Counted<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            bytes: 0,
            sha256: Sha256::new(),
        }
    }

    fn passed(&mut self, bytes: &[u8]) {
        self.bytes += bytes.len() as u64;
        self.sha256.update(bytes);
    }

    fn digest(&self) -> (u64, String) {
        (self.bytes, format!("{:x}", self.sha256.clone().finalize()))
    }
}

impl<T: Write> Write for Counted<T> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(bytes)?;
        self.passed(&bytes[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<T: Read> Read for Counted<T> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(bytes)?;
        self.passed(&bytes[..read]);
        Ok(read)
    }
}

/// The contract's codec doesn't accept what was to be written. With `entry`, that message is
/// the one it can't express.
fn codec_refusal(error: CodecError, entry: Option<&Entry>) -> Refusal {
    match entry {
        Some(entry) => message_refusal(
            entry.source_entry,
            &entry.source_mid,
            &format!(
                "the move package can't express the message: {}",
                error.reason.as_str()
            ),
        ),
        None => unavailable(error),
    }
}
