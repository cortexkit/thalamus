//! Reading a sealed part, whichever module wrote it.
//!
//! All of it goes through the library's reader of a part: it finds messages by number, id,
//! `§N§` number and call key, and serves nothing that the part's reference doesn't name. It
//! opens no log, takes no lock and writes nothing. What is left here is turning stored messages
//! into closed ones.
//!
//! The library's file access is synchronous under its async interface, like the writer's.

mod display;
mod formats;
mod native;
mod read;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use broca_neutral::{
    carries_results, served_entry, tag_through, MediumBytes, NeutralMessage, Row, RowMedium,
};
use broca_protocol::content::{ContentBlock, MediaRef, ToolOutput, ToolOutputPart};
use broca_records::session_storage::StorageClass;
use broca_session_store::imported_display::Member;
use broca_session_store::record::EntryFacts;
use broca_session_store::session::{
    CallLookup, PageDirection, PartError, PartRef, PartThrough, SealedPart as StoredPart,
    StoredEntry,
};
use cortexkit_role_compaction::read::Entry;
use serde_json::Value;

use crate::store::Files;
use crate::stored::decode;
pub use display::display_row;
pub use formats::{part_formats, readable_formats, written_formats};
pub use read::{part_name, read_row};

use crate::{
    ArchiveError, ClosedMessage, DeploymentKey, SealedPart, SealedThrough, HARNESSES, MODEL_RUNNER,
};

/// The folder in this module's data folder that holds its parts.
const CLOSED_HISTORY: &str = "closed-history";

/// Where the module that `store` names keeps its parts. `data` is this module's own data folder;
/// every module's lies beside it, under the module's name. Nothing for a name that this version
/// doesn't know.
///
/// This is the only place that turns a part's store into a folder.
pub fn part_folders(data: &Path, store: &str) -> Vec<PathBuf> {
    match store {
        HARNESSES => vec![data.join(CLOSED_HISTORY)],
        MODEL_RUNNER => {
            // Model Runner sorts its sessions by how they are backed up, and a reference doesn't
            // say where one went.
            let theirs = data.with_file_name(MODEL_RUNNER);
            let classes = StorageClass::ALL.into_iter();
            classes.map(|class| class.store_root(&theirs)).collect()
        }
        _ => Vec::new(),
    }
}

/// Open `part` in the folder of the module that wrote it, for reading only. `data` is this
/// module's own data folder.
pub async fn open_part(
    data: &Path,
    keys: &DeploymentKey,
    part: &SealedPart,
) -> Result<Reader, ArchiveError> {
    let mut refused = PartError::Unsupported.into();
    for folder in part_folders(data, &part.store) {
        match Reader::open(&folder, keys, part).await {
            Err(error @ ArchiveError::Part(PartError::Missing)) => refused = error,
            found => return found,
        }
    }
    Err(refused)
}

/// How many messages a look for the rest of a tool turn takes at once.
const TURN: usize = 8;
/// How many messages a pass over a whole part takes at once.
const PASS: usize = 512;

/// One part of a chat's closed history, opened as its reference names it.
pub struct Reader {
    part: StoredPart<Files>,
    named: SealedPart,
    /// Where each picture and file is, by digest, once one was asked for.
    media: Mutex<Option<Arc<MediaPlaces>>>,
}

/// The first place of a medium in the part: message, block, and part of the tool result.
type MediaPlaces = HashMap<String, (u64, usize, Option<usize>)>;

/// A closed message without the bytes of its media (`closed.media` is empty), and its body in
/// Model Runner's message schema, where a picture is named by its digest. Its parts have their
/// stored ids here, the positions of their blocks. [`read_row`] and [`display_row`] make the rows
/// that an app gets, with the names it knows. What was cut from a result stands in the body.
#[derive(Clone, Debug, PartialEq)]
pub struct ClosedRow {
    pub closed: NeutralMessage,
    pub message: Value,
}

impl ClosedRow {
    /// The run of this message, when it isn't known here whether the message is the run's last
    /// one: it stands at the end of a part that Model Runner wrote.
    pub fn open_run(&self) -> Option<&str> {
        let run = self.closed.facts.get("run")?;
        run.get("final").map_or(run["run_id"].as_str(), |_| None)
    }

    /// Say whether the message is the last one of its run, by the run of the chat's next
    /// message. `None` when there is no next message, or one outside any run.
    pub fn set_next_run(&mut self, next: Option<&str>) {
        let Some(last) = self.open_run().map(|run| Some(run) != next) else {
            return;
        };
        self.closed.facts["run"]["final"] = Value::Bool(last);
    }

    /// The entry as a compaction provider got it while the message was in use: without the
    /// thinking that its harness showed beside it.
    pub fn provider_entry(self) -> Entry {
        served_entry(self.closed.entry, &self.closed.left_out)
    }
}

/// A picture or file of a closed message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClosedMedium {
    /// The first message of the part that shows it.
    pub ordinal: u64,
    pub mime: String,
    pub bytes: Vec<u8>,
}

/// What a part says about a `§N§` number.
#[derive(Clone, Debug, PartialEq)]
pub enum Numbered {
    /// The message whose part has the number.
    Row(Box<ClosedRow>),
    /// The number lies in a stretch of the chat whose numbers are lost, so nobody can say which
    /// part had it.
    Unknown,
    /// No part of a message has the number.
    Nothing,
}

/// The library's reference of a part, as the contract names it.
pub(crate) fn named(store: &str, part: PartRef) -> SealedPart {
    let identity =
        cortexkit_role_llm_runner::sealed::PartRef::new(store, part.locator, part.incarnation);
    let through = SealedThrough::new(
        part.through.ordinal,
        part.through.mid,
        part.through.tag_checkpoint,
    );
    SealedPart::new(
        identity,
        part.position,
        part.first,
        part.tag_before,
        through,
    )
}

fn reference(part: &SealedPart) -> PartRef {
    PartRef {
        locator: part.locator.clone(),
        incarnation: part.incarnation.clone(),
        position: part.position.clone(),
        first: part.first,
        tag_before: part.tag_before,
        through: PartThrough {
            ordinal: part.through.ordinal,
            mid: part.through.mid.clone(),
            tag_checkpoint: part.through.tag_checkpoint,
        },
    }
}

impl Reader {
    /// Open `part` in the folder `root` of the module that wrote it. The folder is only read.
    pub async fn open(
        root: &Path,
        keys: &DeploymentKey,
        part: &SealedPart,
    ) -> Result<Self, ArchiveError> {
        if part.store != HARNESSES && part.store != MODEL_RUNNER {
            return Err(PartError::Unsupported.into());
        }
        let opened = StoredPart::open(Files::new(root), keys, &reference(part)).await?;
        Ok(Self {
            part: opened,
            named: part.clone(),
            media: Mutex::default(),
        })
    }

    /// The reference this part was opened with.
    pub fn part(&self) -> &SealedPart {
        &self.named
    }

    /// Up to `limit` messages from number `from` on, with the bytes of their media.
    pub async fn page(&self, from: u64, limit: usize) -> Result<Vec<ClosedMessage>, ArchiveError> {
        let rows = self.load(from, limit, true).await?;
        Ok(rows.into_iter().map(|(closed, _)| closed).collect())
    }

    /// Like [`Reader::page`], each message with the form that Model Runner serves it in, and
    /// without reading the bytes of its media.
    pub async fn rows(&self, from: u64, limit: usize) -> Result<Vec<ClosedRow>, ArchiveError> {
        let rows = self.load(from, limit, false).await?.into_iter();
        Ok(rows
            .map(|(closed, message)| ClosedRow { closed, message })
            .collect())
    }

    pub async fn row_by_id(&self, mid: &str) -> Result<Option<ClosedRow>, ArchiveError> {
        match self.part.entry_by_mid(mid).await? {
            Some(entry) => self.row_of(entry).await.map(Some),
            None => Ok(None),
        }
    }

    /// The message whose part has the `§N§` number `tag`.
    pub async fn row_by_tag(&self, tag: u64) -> Result<Numbered, ArchiveError> {
        if let Some(found) = self.part.block_by_number(tag).await? {
            return Ok(Numbered::Row(Box::new(self.row_of(found.entry).await?)));
        }
        let checkpoint = self.named.through.tag_checkpoint;
        // Only an archive can say that numbers are lost.
        if self.named.store != HARNESSES || tag <= self.named.tag_before || tag > checkpoint {
            return Ok(Numbered::Nothing);
        }
        self.unanswered_tag(tag).await
    }

    /// Why no part has number `tag`, which lies between the part's first and last. The last
    /// message that starts below it says so, and where that one has no number, the next one
    /// that does or whose numbers are lost.
    async fn unanswered_tag(&self, tag: u64) -> Result<Numbered, ArchiveError> {
        let starts_below = |entry: &StoredEntry| {
            let facts = entry.state.facts.as_ref();
            facts.is_some_and(|facts| facts.tag_base < tag)
        };
        // `low` starts below the number or is before the part; every message after `high` doesn't.
        let (mut low, mut high) = (self.named.first - 1, self.named.through.ordinal);
        while low < high {
            let middle = low + (high - low).div_ceil(2);
            match self.part.entry(middle).await? {
                Some(entry) if starts_below(&entry) => low = middle,
                Some(_) => high = middle - 1,
                None => return Err(PartError::Damaged.into()),
            }
        }
        let mut from = low.max(self.named.first);
        loop {
            let page = self
                .part
                .compaction_entries(from, PageDirection::Forward, TURN)
                .await?;
            for entry in &page {
                let facts = entry.state.facts.as_ref().ok_or(PartError::Unsupported)?;
                if numbers_lost(facts) {
                    return Ok(Numbered::Unknown);
                }
                // A part's number is always above the ones before its message.
                let numbered = tag_through(&entry.message, facts)? > facts.tag_base;
                if entry.ordinal > low && numbered {
                    return Ok(Numbered::Nothing);
                }
            }
            match page.last() {
                Some(last) if last.ordinal < self.named.through.ordinal => from = last.ordinal + 1,
                _ => return Ok(Numbered::Nothing),
            }
        }
    }

    /// The message that made the call with `key`. Only the runner that made a key, `carrier`,
    /// keeps it unique.
    pub async fn row_by_call_key(
        &self,
        carrier: &str,
        key: &str,
    ) -> Result<Option<ClosedRow>, ArchiveError> {
        // In its own parts Model Runner leaves its name off the calls that it recorded. In parts
        // of this module every call names its runner, Model Runner too.
        let its_own = self.named.store == MODEL_RUNNER && carrier == MODEL_RUNNER;
        let carrier = (!its_own).then_some(carrier);
        let entry = match self.part.entry_by_call_key(key, carrier).await? {
            CallLookup::Found(entry) => Some(*entry),
            CallLookup::NotInPart => None,
            // Model Runner's own index holds the calls that it dispatched itself. One that it
            // took over from another runner is found by reading the part once.
            CallLookup::NotIndexed => {
                self.part
                    .entry_by_call_key_reading_every_message(key, carrier)
                    .await?
            }
        };
        match entry {
            Some(entry) => self.row_of(entry).await.map(Some),
            None => Ok(None),
        }
    }

    /// The picture or file with this digest. The library finds a medium by its place in a
    /// message, so the first question reads every message of the part once for the places.
    pub async fn medium(&self, sha256: &str) -> Result<Option<ClosedMedium>, ArchiveError> {
        let places = self.media_places().await?;
        let Some(&(ordinal, block, part)) = places.get(sha256) else {
            return Ok(None);
        };
        let medium = self.part.media(ordinal, block, part).await?;
        let medium = medium.ok_or(PartError::Damaged)?;
        // Model Runner can have stored a message without the bytes of its picture.
        Ok(medium.bytes.map(|bytes| ClosedMedium {
            ordinal,
            mime: medium.reference.mime,
            bytes,
        }))
    }

    /// Whether `border` is a message of this part, with the highest `§N§` number up to it. The
    /// part can hold more: a chat's own part goes on after the border of its last move.
    pub async fn reaches(&self, border: &SealedThrough) -> Result<bool, ArchiveError> {
        if *border == self.named.through {
            return Ok(true);
        }
        let entries = self
            .part
            .compaction_entries(border.ordinal, PageDirection::Forward, 1)
            .await?;
        let Some(entry) = entries
            .first()
            .filter(|entry| entry.ordinal == border.ordinal)
        else {
            return Ok(false);
        };
        let facts = entry.state.facts.as_ref().ok_or(PartError::Unsupported)?;
        Ok(facts.mid == border.mid && tag_through(&entry.message, facts)? == border.tag_checkpoint)
    }

    async fn media_places(&self) -> Result<Arc<MediaPlaces>, ArchiveError> {
        let kept = self.media.lock().expect("a part's media").clone();
        if let Some(places) = kept {
            return Ok(places);
        }
        let mut places = MediaPlaces::new();
        let mut from = self.named.first;
        while from <= self.named.through.ordinal {
            let page = self
                .part
                .entries(from, PageDirection::Forward, PASS)
                .await?;
            for entry in &page {
                for (block, part, reference) in media_of(entry) {
                    places
                        .entry(reference.sha256.clone())
                        .or_insert((entry.ordinal, block, part));
                }
            }
            from = page.last().ok_or(PartError::Damaged)?.ordinal + 1;
        }
        let places = Arc::new(places);
        *self.media.lock().expect("a part's media") = Some(Arc::clone(&places));
        Ok(places)
    }

    async fn row_of(&self, entry: StoredEntry) -> Result<ClosedRow, ArchiveError> {
        let mut row = self.rows(entry.ordinal, 1).await?;
        row.pop().ok_or_else(|| PartError::Damaged.into())
    }

    async fn load(
        &self,
        from: u64,
        limit: usize,
        bytes: bool,
    ) -> Result<Vec<(ClosedMessage, Value)>, ArchiveError> {
        let from = from.max(self.named.first);
        if from > self.named.through.ordinal || limit == 0 {
            return Ok(Vec::new());
        }
        let forward = PageDirection::Forward;
        let mut entries = self.part.compaction_entries(from, forward, limit).await?;
        let numbers = entries.iter().map(|entry| entry.ordinal);
        if entries.is_empty() || !numbers.eq((from..).take(entries.len())) {
            return Err(PartError::Damaged.into());
        }
        let through = entries.last().map_or(from, |entry| entry.ordinal);
        let theirs = self.named.store == MODEL_RUNNER;
        let mut rows = BTreeMap::new();
        if theirs {
            // The library gives each calling message its results. A run's last message is told
            // by the message after it.
            let after = match through < self.named.through.ordinal {
                true => self.part.entry(through + 1).await?,
                false => None,
            };
            let next = entries.iter().skip(1).chain(after.as_ref());
            let next = next.map(Some).chain(std::iter::repeat(None));
            for (entry, next) in entries.iter().zip(next) {
                if !came_along(entry) {
                    let ClosedRow { closed, message } = native::decode(entry, next)?;
                    rows.insert(entry.ordinal, (closed, message));
                }
            }
            if rows.len() == entries.len() {
                return Ok(rows.into_values().collect());
            }
        }
        self.whole_turns(&mut entries).await?;
        // Each stretch of rows that came from elsewhere is read by the shared rules. A move takes
        // whole tool turns, so no stretch ends inside one.
        let mut stretch = Vec::new();
        let mut entries = entries.into_iter().peekable();
        while let Some(entry) = entries.next() {
            if !theirs || came_along(&entry) {
                // A calling message shows the files of its results, also of those after the page.
                let shown = entry.ordinal >= from;
                stretch.push(self.stored_row(entry, bytes && shown).await?);
            }
            let goes_on = entries
                .peek()
                .is_some_and(|next| !theirs || came_along(next));
            if goes_on || stretch.is_empty() {
                continue;
            }
            for (mut closed, row) in decode(&stretch)?.into_iter().zip(&stretch) {
                if !(from..=through).contains(&row.facts.ordinal) {
                    continue;
                }
                if !bytes {
                    closed.media.clear();
                }
                let message = serde_json::to_value(&*row.message)
                    .map_err(|_| ArchiveError::Part(PartError::Unsupported))?;
                rows.insert(row.facts.ordinal, (closed, message));
            }
            stretch.clear();
        }
        Ok(rows.into_values().collect())
    }

    /// Add the rows that a tool turn at either end of the page needs to be read: a call's part
    /// holds its result, which can stand in a later message, and a result names its call.
    async fn whole_turns(&self, entries: &mut Vec<StoredEntry>) -> Result<(), ArchiveError> {
        while entries.first().is_some_and(stands_with_calls) {
            let before = entries[0].ordinal - 1;
            let backward = PageDirection::Backward;
            let mut earlier = self.part.compaction_entries(before, backward, TURN).await?;
            if earlier.is_empty() {
                return Err(PartError::Damaged.into());
            }
            // Only the turn is needed, which starts at the last message that stands alone.
            let turn = earlier.iter().rposition(|entry| !stands_with_calls(entry));
            earlier.drain(..turn.unwrap_or(0));
            earlier.append(entries);
            *entries = earlier;
        }
        loop {
            let last = entries.last().map_or(0, |entry| entry.ordinal);
            if last >= self.named.through.ordinal {
                return Ok(());
            }
            let forward = PageDirection::Forward;
            let later = self
                .part
                .compaction_entries(last + 1, forward, TURN)
                .await?;
            let answers = later.iter().take_while(|entry| stands_with_calls(entry));
            let (answers, read) = (answers.count(), later.len());
            entries.extend(later.into_iter().take(answers));
            if answers < read || read == 0 {
                return Ok(());
            }
        }
    }

    async fn stored_row(&self, entry: StoredEntry, bytes: bool) -> Result<Row, ArchiveError> {
        let mut media = Vec::new();
        for (block, part, _) in media_of(&entry) {
            let bytes = if bytes {
                let medium = self.part.media(entry.ordinal, block, part).await?;
                let medium = medium.ok_or(PartError::Damaged)?;
                match medium.bytes {
                    Some(bytes) => bytes.into(),
                    // The message was stored without them, see `MediumBytes::gone`.
                    None => MediumBytes::gone(medium.reference.sha256, medium.reference.byte_size),
                }
            } else {
                Vec::new().into()
            };
            let number = |at: usize| u32::try_from(at).map_err(|_| PartError::Unsupported);
            media.push(RowMedium {
                block: number(block)?,
                part: part.map(number).transpose()?,
                bytes,
            });
        }
        Ok(Row {
            facts: entry.state.facts.ok_or(PartError::Unsupported)?,
            message: entry.message,
            turn: entry.state.turn,
            media,
        })
    }
}

/// Whether a row of a Model Runner part is one that a move brought there. Such a row has the facts
/// that its first runner told, in the shared form and not where Model Runner has its own.
fn came_along(entry: &StoredEntry) -> bool {
    let facts = entry.state.facts.as_ref();
    facts.is_some_and(|facts| facts.imported_display.is_some())
}

/// Whether the message's part numbers are lost.
fn numbers_lost(facts: &EntryFacts) -> bool {
    let marks = facts.imported_display.as_deref().map(|marks| marks.parse());
    marks.is_some_and(|marks| marks.get(Member::NumbersUnknown.as_str()).is_some())
}

/// Whether the message can only be read with the ones before it that made calls: it carries their
/// results, or it rode in with one.
fn stands_with_calls(entry: &StoredEntry) -> bool {
    let facts = entry.state.facts.as_ref();
    carries_results(&entry.message)
        || facts.is_some_and(|facts| facts.delivery_tool_call_id.is_some())
}

/// The media of a message, each with its block and, inside a tool result, its part.
fn media_of(entry: &StoredEntry) -> Vec<(usize, Option<usize>, &MediaRef)> {
    let mut media = Vec::new();
    for (block, content) in entry.message.content.iter().enumerate() {
        match content {
            ContentBlock::Media(reference) => media.push((block, None, reference)),
            ContentBlock::ToolResult(result) => {
                let ToolOutput::Parts { parts } = &result.output else {
                    continue;
                };
                for (at, part) in parts.iter().enumerate() {
                    if let ToolOutputPart::Media { media: reference } = part {
                        media.push((block, Some(at), reference));
                    }
                }
            }
            _ => {}
        }
    }
    media
}
