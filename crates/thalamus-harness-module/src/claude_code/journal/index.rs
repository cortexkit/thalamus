//! The journal's tables, held compactly.
//!
//! The reader needs some of every message a session ever had: its hash and id, where its
//! lines are, its role, and which request, answer, call or prompt it belongs to. New messages
//! are named by how often the same one came before, a model request is lined up with the
//! history by hashes, and an old page is read by id. None of it can be dropped, so it is kept
//! small instead: each hash and each id is stored once and has a number, and everything else
//! refers to that number. An id made of a message's hash isn't stored at all ([`Mid`]).
use super::{unhex, Hash, Span};
use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::BuildHasher;

/// The number of a hash or of an id, in the order they were first met.
type Number = u32;
const NONE: Number = Number::MAX;

/// Append to a list that only grows, with little room to spare: doubling a large one would
/// leave up to half of it empty.
fn append<T: Clone>(list: &mut Vec<T>, items: &[T]) {
    if list.capacity() - list.len() < items.len() {
        list.reserve_exact(items.len().max(list.len() / 8).max(4));
    }
    list.extend_from_slice(items);
}

fn number(count: usize) -> Number {
    Number::try_from(count)
        .ok()
        .filter(|number| *number != NONE)
        .expect("a session file holds fewer than 2^32 messages")
}

/// A hash table of numbers whose keys live elsewhere.
#[derive(Default)]
struct Slots {
    slots: Vec<Number>,
    used: usize,
}

impl Slots {
    fn find(&self, hash: u64, is_it: impl Fn(Number) -> bool) -> Option<Number> {
        let mask = self.slots.len().checked_sub(1)?;
        let mut at = hash as usize & mask;
        loop {
            match self.slots[at] {
                NONE => return None,
                number if is_it(number) => return Some(number),
                _ => at = (at + 1) & mask,
            }
        }
    }

    /// Add `number`, which isn't there yet. `hash_of` answers the hash of any number.
    fn add(&mut self, number: Number, hash_of: impl Fn(Number) -> u64) {
        // At least a quarter stays empty, so a search ends soon.
        if (self.used + 1) * 4 > self.slots.len() * 3 {
            let larger = vec![NONE; (self.slots.len() * 2).max(16)];
            let old = std::mem::replace(&mut self.slots, larger);
            for number in old.into_iter().filter(|number| *number != NONE) {
                self.put(number, hash_of(number));
            }
        }
        self.put(number, hash_of(number));
        self.used += 1;
    }

    fn put(&mut self, number: Number, hash: u64) {
        let mask = self.slots.len() - 1;
        let mut at = hash as usize & mask;
        while self.slots[at] != NONE {
            at = (at + 1) & mask;
        }
        self.slots[at] = number;
    }
}

/// Every message hash met, each once.
#[derive(Default)]
struct Hashes {
    list: Vec<Hash>,
    slots: Slots,
}

fn short(hash: &Hash) -> u64 {
    u64::from_le_bytes(hash[..8].try_into().expect("eight bytes"))
}

impl Hashes {
    fn find(&self, hash: &Hash) -> Option<Number> {
        self.slots
            .find(short(hash), |number| self.list[number as usize] == *hash)
    }

    fn number(&mut self, hash: &Hash) -> Number {
        if let Some(number) = self.find(hash) {
            return number;
        }
        let new = number(self.list.len());
        append(&mut self.list, &[*hash]);
        let list = &self.list;
        self.slots.add(new, |number| short(&list[number as usize]));
        new
    }
}

/// Every id met (of answers, requests, calls and prompts), each once.
#[derive(Default)]
struct Names {
    text: Vec<u8>,
    ends: Vec<u32>,
    slots: Slots,
    hasher: std::hash::RandomState,
}

impl Names {
    fn get(&self, number: Number) -> &str {
        Self::at(&self.text, &self.ends, number)
    }

    fn at<'a>(text: &'a [u8], ends: &[u32], number: Number) -> &'a str {
        let at = number as usize;
        let from = at.checked_sub(1).map_or(0, |before| ends[before] as usize);
        std::str::from_utf8(&text[from..ends[at] as usize]).expect("ids are stored whole")
    }

    fn find(&self, name: &str) -> Option<Number> {
        self.slots.find(self.hasher.hash_one(name), |number| {
            self.get(number) == name
        })
    }

    fn number(&mut self, name: &str) -> Number {
        if let Some(number) = self.find(name) {
            return number;
        }
        let new = number(self.ends.len());
        append(&mut self.text, name.as_bytes());
        let end = u32::try_from(self.text.len()).expect("a session's ids take less than 4 GiB");
        append(&mut self.ends, &[end]);
        let (text, ends, hasher) = (&self.text, &self.ends, &self.hasher);
        self.slots
            .add(new, |number| hasher.hash_one(Self::at(text, ends, number)));
        new
    }
}

/// A short list of numbers, nearly always none or one: [`NONE`], the one number, or where in
/// [`Groups`] the longer list is.
#[derive(Clone, Copy)]
struct Group(u32);

const LONGER: u32 = 1 << 31;

impl Default for Group {
    fn default() -> Self {
        Self(NONE)
    }
}

/// The lists of more than one number, and for those that hold each number once
/// ([`Groups::add`]), where in its list each is.
#[derive(Default)]
struct Groups {
    lists: Vec<Vec<Number>>,
    places: HashMap<(u32, Number), u32>,
}

impl Groups {
    fn list<'a>(&'a self, group: &'a Group) -> &'a [Number] {
        match group.0 {
            NONE => &[],
            longer if longer & LONGER != 0 => &self.lists[(longer & !LONGER) as usize],
            _ => std::slice::from_ref(&group.0),
        }
    }

    fn push(&mut self, group: &mut Group, member: Number) {
        assert!(member < LONGER, "a session file holds fewer than 2^31 ids");
        match group.0 {
            NONE => group.0 = member,
            longer if longer & LONGER != 0 => {
                append(&mut self.lists[(longer & !LONGER) as usize], &[member]);
            }
            one => {
                let list = u32::try_from(self.lists.len()).expect("fewer lists than ids");
                self.lists.push(vec![one, member]);
                group.0 = list | LONGER;
            }
        }
    }

    /// Add `member` to a list that holds each number once.
    fn add(&mut self, group: &mut Group, member: Number) {
        if self.place(group, member).is_some() {
            return;
        }
        let first = group.0;
        self.push(group, member);
        if group.0 & LONGER != 0 && group.0 != NONE {
            if first & LONGER == 0 {
                self.places.insert((group.0, first), 0);
            }
            let last = self.list(group).len() - 1;
            self.places.insert((group.0, member), last as u32);
        }
    }

    /// Where `member` is in a list made by [`Self::add`].
    fn place(&self, group: &Group, member: Number) -> Option<usize> {
        match group.0 {
            NONE => None,
            longer if longer & LONGER != 0 => {
                self.places.get(&(longer, member)).map(|at| *at as usize)
            }
            one => (one == member).then_some(0),
        }
    }
}

/// An entry's id: a stored one (a provider message id), or a message's hash with how many of
/// the same came before it, which is written out only when it is asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct Mid(Number, u32);

const STORED: u32 = u32::MAX;

/// An entry of the session's history: its message, how many of the same came before it, and
/// its id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Kept {
    hash: Number,
    repeats: u32,
    pub(super) mid: Mid,
}

impl Kept {
    /// The id made of its hash ([`super::EntryRef::hash_mid`]).
    pub(super) fn hash_mid(&self) -> Mid {
        Mid(self.hash, self.repeats)
    }

    pub(super) fn repeats(&self) -> usize {
        self.repeats as usize
    }

    pub(super) fn message(&self) -> MessageKey {
        MessageKey(self.hash)
    }

    /// The same entry as a message `key` that `repeats` of the same came before.
    pub(super) fn renumbered(self, key: MessageKey, repeats: usize) -> Self {
        Self {
            hash: key.0,
            repeats: number(repeats),
            ..self
        }
    }
}

/// A message by its hash's number, for the tables beside this one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct MessageKey(Number);

/// Where a message of the file is.
#[derive(Clone, Copy, Debug)]
pub(super) enum Source<'a> {
    /// An `api-request-blob` line holding the message.
    Blob(Span),
    /// The conversation rows whose content blocks, in order, are the message's content.
    Rows(&'a [Span]),
    /// The first message Claude Code sent after a compaction marker, without the marker and
    /// the command's records it merged in front ([`super::marker::split`]): the blocks of the
    /// `api-request-blob` line at `span`, whose hash is `blob`, from block `skip` on.
    Trimmed { blob: Hash, span: Span, skip: usize },
    /// One of the chat's messages that a harness move wrote into one row with others
    /// ([`super::Piece`]): blocks `from` to `to` of the message in the line at `span`, whose
    /// hash is `whole`.
    Piece {
        whole: Hash,
        span: Span,
        from: usize,
        to: usize,
    },
}

impl Source<'_> {
    /// The lines the message is in.
    pub(super) fn spans(&self) -> Cow<'_, [Span]> {
        match self {
            Self::Rows(spans) => Cow::Borrowed(spans),
            Self::Blob(span) | Self::Trimmed { span, .. } | Self::Piece { span, .. } => {
                Cow::Owned(vec![*span])
            }
        }
    }
}

/// A message the file holds.
#[derive(Clone, Copy, Debug)]
pub(super) struct Message<'a> {
    pub(super) role: &'a str,
    pub(super) source: Source<'a>,
}

/// Rows in a list of lines: from where, and how many.
#[derive(Clone, Copy, Default)]
struct Rows {
    at: u32,
    len: u32,
}

/// [`Source`] with numbers for its hashes and lines.
#[derive(Clone, Copy)]
enum Place {
    /// The file doesn't hold the message yet.
    Nowhere,
    Blob(u32),
    Rows(Rows),
    Trimmed {
        blob: Number,
        span: u32,
        skip: u32,
    },
    Piece {
        whole: Number,
        span: u32,
        from: u32,
        to: u32,
    },
}

#[derive(Clone, Copy)]
enum Role {
    User,
    Assistant,
    System,
    /// None Claude Code's requests use ([`Index::other_roles`]).
    Other,
}

/// What is known of one message hash.
#[derive(Clone, Copy)]
struct Record {
    /// When a request first carried it, in Unix milliseconds; [`NEVER`] when none did.
    carried_at: u64,
    place: Place,
    /// Its positions in the settled history, ascending.
    settled: Group,
    /// The provider ids of the answers with this body, in the order they were met.
    answers: Group,
    role: Role,
}

const NEVER: u64 = u64::MAX;

/// An answer, by its provider message id.
#[derive(Clone, Copy)]
struct Answer {
    /// The message its rows make up.
    body: Number,
    /// Its rows; none for one that only a blob names.
    rows: Rows,
    /// How many content blocks the rows hold: Claude Code writes an answer one row per block.
    blocks: u32,
    /// The start of the hash of its blocks without the thinking.
    visible: Visible,
}

type Visible = [u8; 16];

fn visible(fingerprint: &Hash) -> Visible {
    fingerprint[..16].try_into().expect("sixteen bytes")
}

/// A tool call, by its `tool_use` id. Two answers can use the same one.
#[derive(Clone, Copy)]
struct Call {
    holders: Group,
    latest: Number,
    /// The answer whose call has its result in the line `result`; more in
    /// [`Index::more_results`].
    answered: Number,
    result: u32,
}

/// A prompt, by its row's uuid.
#[derive(Clone, Copy)]
struct Prompt {
    line: u32,
    attachment: u32,
    dequeued: u32,
}

/// A model request the journal records.
#[derive(Clone, Copy)]
struct Request {
    started_at_ms: u64,
    keep: usize,
    id: Number,
    base: Number,
    tail: Rows,
    line: u32,
    segment: u32,
    model: Number,
}

/// [`Request`] as the journal reads it.
#[derive(Clone, Copy, Debug)]
pub(super) struct RequestRef<'a> {
    pub(super) id: &'a str,
    pub(super) base: Option<&'a str>,
    pub(super) keep: usize,
    /// The request's line number in the file, counting from 0.
    pub(super) line: u64,
    /// How many compaction boundaries came before it in the file: the stretch of the
    /// session's history its messages belong to.
    pub(super) segment: usize,
    pub(super) started_at_ms: Option<u64>,
    pub(super) model: &'a str,
}

#[derive(Default)]
pub(super) struct Index {
    /// Empty for original sessions and translations made before per-file ids.
    pub(super) journal_suffix: String,
    hashes: Hashes,
    names: Names,
    /// By the hash's number.
    records: Vec<Record>,
    other_roles: HashMap<Number, String>,
    groups: Groups,
    spans: Vec<Span>,
    answers: HashMap<Number, Answer>,
    has_rows: bool,
    /// How many answers have each visible fingerprint, and their numbers combined by `xor`,
    /// which is the number itself while there is one.
    by_visible: HashMap<Visible, (u32, Number)>,
    calls: HashMap<Number, Call>,
    more_results: HashMap<Number, Vec<(Number, u32)>>,
    requests: Vec<Request>,
    /// The messages the requests add to their bases.
    tails: Vec<Number>,
    by_id: HashMap<Number, u32>,
    /// The assistant run answering each request: its newest prefix, and its provider id.
    replies: HashMap<Number, Number>,
    reply_ids: HashMap<Number, Number>,
    /// The ids of messages that their body alone can't tell apart, by the body and how many of
    /// the same come before it in the history ([`Self::give`]), and the place of each
    /// provider id among them.
    given: HashMap<(Number, u32), Mid>,
    given_to: HashMap<Number, (Number, u32)>,
    /// How many of the history's messages with a body came with the chat from another harness.
    moved: HashMap<Number, u32>,
    prompts: HashMap<Number, Prompt>,
}

impl Index {
    fn record(&mut self, hash: &Hash) -> (Number, &mut Record) {
        let number = self.hashes.number(hash);
        if number as usize == self.records.len() {
            let new = Record {
                carried_at: NEVER,
                place: Place::Nowhere,
                settled: Group::default(),
                answers: Group::default(),
                role: Role::Other,
            };
            append(&mut self.records, &[new]);
        }
        (number, &mut self.records[number as usize])
    }

    fn known(&self, hash: &Hash) -> Option<&Record> {
        Some(&self.records[self.hashes.find(hash)? as usize])
    }

    fn line(&mut self, span: Span) -> u32 {
        self.lines(&[span]).at
    }

    /// Where `rows` are in the list of lines. A run of rows is kept again with each row it
    /// grows by, so what is there already isn't added a second time.
    fn lines(&mut self, rows: &[Span]) -> Rows {
        if !self.spans.ends_with(rows) {
            match rows.split_last() {
                Some((last, before)) if !before.is_empty() && self.spans.ends_with(before) => {
                    append(&mut self.spans, &[*last]);
                }
                _ => append(&mut self.spans, rows),
            }
        }
        Rows {
            at: number(self.spans.len() - rows.len()),
            len: number(rows.len()),
        }
    }

    fn rows(&self, rows: Rows) -> &[Span] {
        &self.spans[rows.at as usize..][..rows.len as usize]
    }

    // Messages.

    pub(super) fn holds(&self, hash: &Hash) -> bool {
        self.known(hash)
            .is_some_and(|record| !matches!(record.place, Place::Nowhere))
    }

    /// The file holds message `hash`. What was said of it first stays.
    pub(super) fn add(&mut self, hash: Hash, role: &str, source: Source<'_>) {
        if self.holds(&hash) {
            return;
        }
        let small = |at: usize| u32::try_from(at).unwrap_or(u32::MAX);
        let place = match source {
            Source::Blob(span) => Place::Blob(self.line(span)),
            Source::Rows(rows) => Place::Rows(self.lines(rows)),
            Source::Trimmed { blob, span, skip } => Place::Trimmed {
                blob: self.record(&blob).0,
                span: self.line(span),
                skip: small(skip),
            },
            Source::Piece {
                whole,
                span,
                from,
                to,
            } => Place::Piece {
                whole: self.record(&whole).0,
                span: self.line(span),
                from: small(from),
                to: small(to),
            },
        };
        let known = match role {
            "user" => Role::User,
            "assistant" => Role::Assistant,
            "system" => Role::System,
            _ => Role::Other,
        };
        let (number, record) = self.record(&hash);
        (record.place, record.role) = (place, known);
        if matches!(known, Role::Other) {
            self.other_roles.insert(number, role.to_owned());
        }
    }

    pub(super) fn message(&self, hash: &Hash) -> Option<Message<'_>> {
        self.message_at(MessageKey(self.hashes.find(hash)?))
    }

    pub(super) fn message_at(&self, key: MessageKey) -> Option<Message<'_>> {
        let record = &self.records[key.0 as usize];
        let span = |at: u32| self.spans[at as usize];
        let hash = |number: Number| self.hashes.list[number as usize];
        let source = match record.place {
            Place::Nowhere => return None,
            Place::Blob(at) => Source::Blob(span(at)),
            Place::Rows(rows) => Source::Rows(self.rows(rows)),
            Place::Trimmed {
                blob,
                span: at,
                skip,
            } => Source::Trimmed {
                blob: hash(blob),
                span: span(at),
                skip: skip as usize,
            },
            Place::Piece {
                whole,
                span: at,
                from,
                to,
            } => Source::Piece {
                whole: hash(whole),
                span: span(at),
                from: from as usize,
                to: to as usize,
            },
        };
        let role = match record.role {
            Role::User => "user",
            Role::Assistant => "assistant",
            Role::System => "system",
            Role::Other => self.other_roles.get(&key.0).map_or("", String::as_str),
        };
        Some(Message { role, source })
    }

    pub(super) fn key(&mut self, hash: &Hash) -> MessageKey {
        MessageKey(self.record(hash).0)
    }

    pub(super) fn find(&self, hash: &Hash) -> Option<MessageKey> {
        self.hashes.find(hash).map(MessageKey)
    }

    pub(super) fn hash(&self, key: MessageKey) -> &Hash {
        &self.hashes.list[key.0 as usize]
    }

    /// A request carried message `hash` at `at_ms`; only the first time counts.
    pub(super) fn carry(&mut self, hash: &Hash, at_ms: u64) {
        let record = self.record(hash).1;
        if record.carried_at == NEVER {
            record.carried_at = at_ms;
        }
    }

    pub(super) fn carried(&self, hash: &Hash) -> Option<u64> {
        let at = self.known(hash)?.carried_at;
        (at != NEVER).then_some(at)
    }

    /// Message `key` is the settled history's entry `at`.
    pub(super) fn settle(&mut self, key: MessageKey, at: usize) {
        let group = &mut self.records[key.0 as usize].settled;
        self.groups.push(group, number(at));
    }

    /// Where the settled history holds message `key`, ascending.
    pub(super) fn settled(&self, key: MessageKey) -> &[u32] {
        self.groups.list(&self.records[key.0 as usize].settled)
    }

    // Ids.

    /// The id `mid`, stored if it isn't made of a message's hash.
    #[cfg(test)]
    pub(super) fn mid(&mut self, mid: &str) -> Mid {
        match self.find_mid(mid) {
            Some(mid) => mid,
            None => match self.hash_mid(mid) {
                Some((hash, repeats)) => Mid(self.key(&hash).0, repeats),
                None => Mid(self.names.number(mid), STORED),
            },
        }
    }

    pub(super) fn hash_mid(&self, mid: &str) -> Option<(Hash, u32)> {
        hash_mid(mid.strip_suffix(&self.journal_suffix)?)
    }

    pub(super) fn repeat_id(&self, hash: &Hash, repeats: usize) -> String {
        let mut id = super::repeat_id(hash, repeats);
        id.push_str(&self.journal_suffix);
        id
    }

    pub(super) fn find_mid(&self, mid: &str) -> Option<Mid> {
        match self.hash_mid(mid) {
            Some((hash, repeats)) => Some(Mid(self.hashes.find(&hash)?, repeats)),
            None => Some(Mid(self.names.find(mid)?, STORED)),
        }
    }

    pub(super) fn mid_text(&self, mid: Mid) -> Cow<'_, str> {
        let Mid(number, repeats) = mid;
        if repeats == STORED {
            Cow::Borrowed(self.names.get(number))
        } else {
            let hash = &self.hashes.list[number as usize];
            Cow::Owned(self.repeat_id(hash, repeats as usize))
        }
    }

    /// The entry of message `key` that `repeats` of the same came before, under `mid` or else
    /// under its hash.
    pub(super) fn kept(key: MessageKey, repeats: usize, mid: Option<Mid>) -> Kept {
        let repeats = number(repeats);
        Kept {
            hash: key.0,
            repeats,
            mid: mid.unwrap_or(Mid(key.0, repeats)),
        }
    }

    // Answers.

    /// The answer `mid` has the body `hash`, its newest; other answers can have the same.
    pub(super) fn name_answer(&mut self, hash: &Hash, mid: &str) {
        let name = self.names.number(mid);
        let (body, record) = self.record(hash);
        let mut answers = record.answers;
        self.groups.add(&mut answers, name);
        self.records[body as usize].answers = answers;
        self.answer(name).body = body;
    }

    fn answer(&mut self, name: Number) -> &mut Answer {
        self.answers.entry(name).or_insert(Answer {
            body: NONE,
            rows: Rows::default(),
            blocks: 0,
            visible: Visible::default(),
        })
    }

    /// The rows of answer `mid` so far, with how many content blocks they hold and the hash
    /// of those but the thinking.
    pub(super) fn answer_rows(
        &mut self,
        mid: &str,
        rows: &[Span],
        blocks: usize,
        fingerprint: &Hash,
    ) {
        let name = self.names.number(mid);
        let rows = self.lines(rows);
        self.has_rows = true;
        let answer = self.answer(name);
        let before = (answer.rows.len > 0).then_some(answer.visible);
        answer.rows = rows;
        answer.blocks = number(blocks);
        answer.visible = visible(fingerprint);
        let now = answer.visible;
        if before == Some(now) {
            return;
        }
        // Each answer counts only under its newest visible body. A response can grow by more
        // rows after its first fingerprint is indexed.
        if let Some(before) = before {
            let same = self.by_visible.get_mut(&before).expect("it was counted");
            *same = (same.0 - 1, same.1 ^ name);
            if same.0 == 0 {
                self.by_visible.remove(&before);
            }
        }
        let same = self.by_visible.entry(now).or_default();
        *same = (same.0 + 1, same.1 ^ name);
    }

    /// The only answer whose blocks but the thinking hash to `fingerprint`.
    pub(super) fn only_answer_showing(&self, fingerprint: &Hash) -> Option<&str> {
        let (count, name) = self.by_visible.get(&visible(fingerprint))?;
        (*count == 1).then(|| self.names.get(*name))
    }

    /// The provider ids of the answers whose body is `hash`, in the order they were met.
    pub(super) fn answers_of(&self, hash: &Hash) -> impl ExactSizeIterator<Item = &str> {
        let list = self
            .known(hash)
            .map_or(&[][..], |record| self.groups.list(&record.answers));
        list.iter().map(|name| self.names.get(*name))
    }

    /// The id of the answer that is occurrence `occurrence` of `total` of the body `key` in
    /// the history, leaving out `exclude`: none when more answers have that body.
    pub(super) fn answer_at(
        &self,
        key: MessageKey,
        occurrence: usize,
        total: usize,
        exclude: Option<&str>,
    ) -> Option<Mid> {
        let group = &self.records[key.0 as usize].answers;
        let list = self.groups.list(group);
        let excluded = exclude
            .and_then(|mid| self.names.find(mid))
            .and_then(|name| self.groups.place(group, name));
        if list.len() - usize::from(excluded.is_some()) > total {
            return None;
        }
        let skipped = excluded.is_some_and(|at| at <= occurrence);
        list.get(occurrence + usize::from(skipped))
            .map(|name| Mid(*name, STORED))
    }

    /// The message `key` that `occurrence` of the same come before is `mid` from now on, whatever
    /// the file says later. An id names one place: the one it was given last.
    pub(super) fn give(&mut self, key: MessageKey, occurrence: usize, mid: Mid) {
        let here = (key.0, number(occurrence));
        if mid.1 == STORED {
            if let Some(before) = self.given_to.insert(mid.0, here).filter(|it| *it != here) {
                self.given.remove(&before);
            }
        }
        if let Some(before) = self.given.insert(here, mid).filter(|it| *it != mid) {
            if self.given_to.get(&before.0) == Some(&here) {
                self.given_to.remove(&before.0);
            }
        }
    }

    pub(super) fn take_back(&mut self, key: MessageKey, occurrence: usize) {
        let here = (key.0, number(occurrence));
        if let Some(mid) = self.given.remove(&here) {
            if self.given_to.get(&mid.0) == Some(&here) {
                self.given_to.remove(&mid.0);
            }
        }
    }

    /// The id that message `key` with `occurrence` of the same before it was given.
    pub(super) fn given(&self, key: MessageKey, occurrence: usize) -> Option<Mid> {
        self.given.get(&(key.0, number(occurrence))).copied()
    }

    /// Whether `mid` was given to a message with body `key`.
    pub(super) fn given_within(&self, key: MessageKey, mid: Mid) -> bool {
        let place = self.given_to.get(&mid.0).filter(|_| mid.1 == STORED);
        place.is_some_and(|(body, _)| *body == key.0)
    }

    pub(super) fn set_moved(&mut self, key: MessageKey, count: usize) {
        self.moved.insert(key.0, number(count));
    }

    /// How many messages with body `key` came with the chat from another harness.
    pub(super) fn moved(&self, key: MessageKey) -> usize {
        self.moved.get(&key.0).map_or(0, |count| *count as usize)
    }

    /// The bodies some answer has, with how many answers have each.
    pub(super) fn answered(&self) -> impl Iterator<Item = (MessageKey, usize)> + '_ {
        self.records.iter().enumerate().filter_map(|(at, record)| {
            let answers = self.groups.list(&record.answers).len();
            (answers > 0).then_some((MessageKey(number(at)), answers))
        })
    }

    fn answer_named(&self, mid: &str) -> Option<&Answer> {
        self.answers.get(&self.names.find(mid)?)
    }

    pub(super) fn answer_body(&self, mid: &str) -> Option<&Hash> {
        let body = self.answer_named(mid)?.body;
        (body != NONE).then(|| &self.hashes.list[body as usize])
    }

    /// The rows of answer `mid`; none for one that only a blob names.
    pub(super) fn rows_of_answer(&self, mid: &str) -> Option<&[Span]> {
        let rows = self.answer_named(mid)?.rows;
        (rows.len > 0).then(|| self.rows(rows))
    }

    pub(super) fn blocks_of_answer(&self, mid: &str) -> Option<usize> {
        let answer = self.answer_named(mid)?;
        (answer.rows.len > 0).then_some(answer.blocks as usize)
    }

    /// Whether any answer has rows.
    pub(super) fn has_answers(&self) -> bool {
        self.has_rows
    }

    // Tool calls.

    /// Answer `mid` made the call `call`.
    pub(super) fn call(&mut self, call: &str, mid: &str) {
        let (call, mid) = (self.names.number(call), self.names.number(mid));
        let entry = self.calls.entry(call).or_insert(Call {
            holders: Group::default(),
            latest: NONE,
            answered: NONE,
            result: NONE,
        });
        entry.latest = mid;
        self.groups.add(&mut entry.holders, mid);
    }

    /// The answers that made the call `call`, in the order they were met.
    pub(super) fn callers(&self, call: &str) -> impl Iterator<Item = &str> {
        let call = self.names.find(call).and_then(|call| self.calls.get(&call));
        let list = call.map_or(&[][..], |call| self.groups.list(&call.holders));
        list.iter().map(|name| self.names.get(*name))
    }

    pub(super) fn called(&self, call: &str, mid: &str) -> bool {
        let found = || {
            let call = self.calls.get(&self.names.find(call)?)?;
            self.groups.place(&call.holders, self.names.find(mid)?)
        };
        found().is_some()
    }

    /// The line `span` holds a result of `call`: of the newest answer that made it.
    pub(super) fn call_result(&mut self, call: &str, span: Span) {
        let Some(name) = self.names.find(call) else {
            return;
        };
        if !self.calls.contains_key(&name) {
            return;
        }
        let line = self.line(span);
        let call = self.calls.get_mut(&name).expect("checked above");
        if call.answered == NONE || call.answered == call.latest {
            (call.answered, call.result) = (call.latest, line);
            return;
        }
        let more = self.more_results.entry(name).or_default();
        match more.iter_mut().find(|(mid, _)| *mid == call.latest) {
            Some((_, result)) => *result = line,
            None => more.push((call.latest, line)),
        }
    }

    /// The answers whose call `call` has a result, each with the line it is in.
    pub(super) fn results(&self, call: &str) -> impl Iterator<Item = (&str, Span)> {
        let name = self.names.find(call);
        let first = name
            .and_then(|name| self.calls.get(&name))
            .filter(|call| call.answered != NONE)
            .map(|call| (call.answered, call.result));
        let more = name.and_then(|name| self.more_results.get(&name));
        first
            .into_iter()
            .chain(more.into_iter().flatten().copied())
            .map(|(mid, line)| (self.names.get(mid), self.spans[line as usize]))
    }

    // Requests.

    pub(super) fn add_request(&mut self, request: RequestRef<'_>, tail: &[Hash]) {
        let id = self.names.number(request.id);
        let base = request.base.map_or(NONE, |base| self.names.number(base));
        let model = self.names.number(request.model);
        let at = number(self.tails.len());
        for hash in tail {
            let hash = self.record(hash).0;
            append(&mut self.tails, &[hash]);
        }
        self.by_id.insert(id, number(self.requests.len()));
        let request = Request {
            started_at_ms: request.started_at_ms.unwrap_or(NEVER),
            keep: request.keep,
            id,
            base,
            tail: Rows {
                at,
                len: number(tail.len()),
            },
            line: u32::try_from(request.line).unwrap_or(u32::MAX),
            segment: number(request.segment),
            model,
        };
        append(&mut self.requests, &[request]);
    }

    pub(super) fn request_count(&self) -> usize {
        self.requests.len()
    }

    pub(super) fn request(&self, at: usize) -> RequestRef<'_> {
        let request = &self.requests[at];
        RequestRef {
            id: self.names.get(request.id),
            base: (request.base != NONE).then(|| self.names.get(request.base)),
            keep: request.keep,
            line: u64::from(request.line),
            segment: request.segment as usize,
            started_at_ms: (request.started_at_ms != NEVER).then_some(request.started_at_ms),
            model: self.names.get(request.model),
        }
    }

    pub(super) fn last_request(&self) -> Option<RequestRef<'_>> {
        Some(self.request(self.requests.len().checked_sub(1)?))
    }

    /// The messages request `at` adds to its base.
    pub(super) fn tail(&self, at: usize) -> impl ExactSizeIterator<Item = &Hash> {
        let Rows { at, len } = self.requests[at].tail;
        self.tails[at as usize..][..len as usize]
            .iter()
            .map(|number| &self.hashes.list[*number as usize])
    }

    pub(super) fn request_at(&self, id: &str) -> Option<usize> {
        self.by_id.get(&self.names.find(id)?).map(|at| *at as usize)
    }

    /// The first request journalled after line `line` of the file.
    pub(super) fn request_after(&self, line: u64) -> usize {
        self.requests
            .partition_point(|request| u64::from(request.line) <= line)
    }

    pub(super) fn set_reply(&mut self, request: &str, hash: &Hash) {
        let (request, hash) = (self.names.number(request), self.record(hash).0);
        self.replies.insert(request, hash);
    }

    pub(super) fn reply(&self, request: &str) -> Option<MessageKey> {
        self.replies
            .get(&self.names.find(request)?)
            .copied()
            .map(MessageKey)
    }

    /// The newest request answered by message `hash`.
    pub(super) fn request_answered_by(&self, hash: &Hash) -> Option<usize> {
        let hash = self.hashes.find(hash)?;
        self.requests
            .iter()
            .rposition(|request| self.replies.get(&request.id) == Some(&hash))
    }

    pub(super) fn set_reply_id(&mut self, request: &str, mid: &str) {
        let (request, mid) = (self.names.number(request), self.names.number(mid));
        self.reply_ids.insert(request, mid);
    }

    pub(super) fn reply_id(&self, request: &str) -> Option<&str> {
        self.reply_mid(request)
            .map(|Mid(name, _)| self.names.get(name))
    }

    pub(super) fn reply_mid(&self, request: &str) -> Option<Mid> {
        let name = self.reply_ids.get(&self.names.find(request)?)?;
        Some(Mid(*name, STORED))
    }

    // Prompts.

    fn prompt(&mut self, uuid: &str, line: u64, attachment: Option<Span>) -> &mut Prompt {
        let uuid = self.names.number(uuid);
        let attachment = match attachment {
            Some(span) if !self.prompts.contains_key(&uuid) => self.line(span),
            _ => NONE,
        };
        self.prompts.entry(uuid).or_insert(Prompt {
            line: u32::try_from(line).unwrap_or(u32::MAX),
            attachment,
            dequeued: NONE,
        })
    }

    /// The prompt `uuid` was written as the attachment in line `line`, at `span`.
    pub(super) fn attached_prompt(&mut self, uuid: &str, line: u64, span: Span) {
        self.prompt(uuid, line, Some(span));
    }

    /// The prompt `uuid` was written as the user row in line `line`, after `dequeued`
    /// `dequeue` rows.
    pub(super) fn prompt_row(&mut self, uuid: &str, line: u64, dequeued: usize) {
        let prompt = self.prompt(uuid, line, None);
        if prompt.dequeued == NONE {
            prompt.dequeued = number(dequeued);
        }
    }

    /// The line a prompt was delivered in, and where it is if it was an attachment.
    pub(super) fn delivery(&self, uuid: &str) -> Option<(u64, Option<Span>)> {
        let prompt = self.prompts.get(&self.names.find(uuid)?)?;
        let attachment =
            (prompt.attachment != NONE).then(|| self.spans[prompt.attachment as usize]);
        Some((u64::from(prompt.line), attachment))
    }

    pub(super) fn dequeued(&self, uuid: &str) -> Option<usize> {
        let dequeued = self.prompts.get(&self.names.find(uuid)?)?.dequeued;
        (dequeued != NONE).then_some(dequeued as usize)
    }

    /// How much memory each part takes, with how many items it holds.
    #[cfg(test)]
    pub(super) fn heap_sizes(&self) -> Vec<(&'static str, usize, usize)> {
        use super::heap_sizes::{list, table};
        let slots = |slots: &Slots| slots.slots.capacity() * size_of::<Number>();
        let lists: usize = self.groups.lists.iter().map(list).sum();
        let more: usize = self.more_results.values().map(list).sum();
        vec![
            ("hashes", list(&self.hashes.list), self.hashes.list.len()),
            (
                "hash slots",
                slots(&self.hashes.slots),
                self.hashes.slots.used,
            ),
            (
                "names",
                self.names.text.capacity() + list(&self.names.ends),
                self.names.ends.len(),
            ),
            (
                "name slots",
                slots(&self.names.slots),
                self.names.slots.used,
            ),
            ("records", list(&self.records), self.records.len()),
            (
                "other_roles",
                table(&self.other_roles),
                self.other_roles.len(),
            ),
            (
                "groups",
                list(&self.groups.lists) + lists + table(&self.groups.places),
                self.groups.lists.len(),
            ),
            ("spans", list(&self.spans), self.spans.len()),
            ("answers", table(&self.answers), self.answers.len()),
            ("by_visible", table(&self.by_visible), self.by_visible.len()),
            ("calls", table(&self.calls), self.calls.len()),
            (
                "more_results",
                table(&self.more_results) + more,
                self.more_results.len(),
            ),
            ("requests", list(&self.requests), self.requests.len()),
            ("tails", list(&self.tails), self.tails.len()),
            ("by_id", table(&self.by_id), self.by_id.len()),
            ("replies", table(&self.replies), self.replies.len()),
            ("reply_ids", table(&self.reply_ids), self.reply_ids.len()),
            ("prompts", table(&self.prompts), self.prompts.len()),
        ]
    }
}

/// The hash and the repeats in an id made of them, when `mid` is exactly how one is written.
pub(super) fn hash_mid(mid: &str) -> Option<(Hash, u32)> {
    let (digits, repeats) = match mid.split_once('.') {
        None => (mid, 0),
        Some((digits, repeats)) => (digits, repeats.parse().ok().filter(|n| *n != STORED)?),
    };
    let hash = unhex(digits)?;
    let plain = digits
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    let same = repeats == 0 && digits.len() == mid.len()
        || repeats > 0 && mid[digits.len() + 1..] == repeats.to_string();
    (plain && same).then_some((hash, repeats))
}

/// Positions in the open stretch of the history, ascending: nearly always one. The box keeps
/// the tables of them at 16 bytes an entry.
#[allow(clippy::box_collection)]
#[derive(Clone, Debug)]
pub(super) enum Places {
    One(u32),
    Many(Box<Vec<u32>>),
}

impl Places {
    pub(super) fn list(&self) -> &[u32] {
        match self {
            Self::One(at) => std::slice::from_ref(at),
            Self::Many(list) => list,
        }
    }

    /// Change the positions; answers whether any is left.
    pub(super) fn change(&mut self, change: impl FnOnce(&mut Vec<u32>)) -> bool {
        let mut list = match std::mem::replace(self, Self::One(NONE)) {
            Self::One(at) => vec![at],
            Self::Many(list) => *list,
        };
        change(&mut list);
        match list.as_slice() {
            [] => return false,
            [one] => *self = Self::One(*one),
            _ => *self = Self::Many(Box::new(list)),
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::super::hex;
    use super::*;

    #[test]
    fn numbers_stay_with_their_hashes_and_names_as_the_tables_grow() {
        let mut index = Index::default();
        let hash = |n: u32| -> Hash {
            let mut hash = [0; 32];
            // The same first bytes for many, so their slots collide.
            hash[..4].copy_from_slice(&(n % 7).to_le_bytes());
            hash[28..].copy_from_slice(&n.to_le_bytes());
            hash
        };
        for n in 0..5_000 {
            assert_eq!(index.key(&hash(n)), MessageKey(n));
            index.mid(&format!("msg_{n}"));
        }
        for n in 0..5_000 {
            assert_eq!(index.find(&hash(n)), Some(MessageKey(n)));
            let mid = index.find_mid(&format!("msg_{n}")).unwrap();
            assert_eq!(index.mid_text(mid), format!("msg_{n}"));
        }
        assert_eq!(index.find(&hash(5_000)), None);
        assert_eq!(index.find_mid("msg_5000"), None);
    }

    #[test]
    fn only_an_id_written_as_one_of_a_hash_is_read_as_one() {
        let hash = [0xab; 32];
        let text = hex(&hash);
        assert_eq!(hash_mid(&text), Some((hash, 0)));
        assert_eq!(hash_mid(&format!("{text}.12")), Some((hash, 12)));
        for other in [
            text.to_uppercase(),
            format!("{text}.0"),
            format!("{text}.01"),
            format!("{text}.+1"),
            format!("{text}."),
            format!("{text}.1.2"),
            format!("{text}.4294967295"),
            "msg_1".to_owned(),
        ] {
            assert_eq!(hash_mid(&other), None, "{other}");
            let mut index = Index::default();
            let mid = index.mid(&other);
            assert_eq!(index.mid_text(mid), other);
        }
    }

    #[test]
    fn a_list_of_answers_holds_each_once_and_finds_it_at_once() {
        let mut index = Index::default();
        let body = [1; 32];
        for name in ["a", "b", "a", "c", "b"] {
            index.name_answer(&body, name);
        }
        assert_eq!(index.answers_of(&body).collect::<Vec<_>>(), ["a", "b", "c"]);
        let key = index.find(&body).unwrap();
        let at = |occurrence, total, exclude| {
            index
                .answer_at(key, occurrence, total, exclude)
                .map(|mid| index.mid_text(mid).into_owned())
        };
        assert_eq!(at(1, 3, None).as_deref(), Some("b"));
        assert_eq!(at(1, 2, None), None, "more answers than messages");
        assert_eq!(at(1, 2, Some("b")).as_deref(), Some("c"));
        assert_eq!(at(0, 2, Some("b")).as_deref(), Some("a"));
        assert_eq!(at(2, 3, Some("nobody")).as_deref(), Some("c"));
    }
}
