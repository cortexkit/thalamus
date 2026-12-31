//! Read the raw protobuf descriptors in the installed executable. The decoder uses
//! field names from those descriptors, never a compiled-in Google schema.

use super::layouts::Layouts;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex};

const MAX_IMAGE: u64 = 896 * 1024 * 1024;
const MAX_DESCRIPTOR: usize = 1024 * 1024;
pub(super) const STEP: &str = ".gemini_coder.Step";

pub(super) fn pinned_linux_image(version: &str) -> Option<&'static str> {
    match version {
        super::PINNED_VERSION => {
            Some("aecc6f5f38c7b8176a3b8ce4e5bf43f400a07a23d81cd892cb24cfcf73ab2eb6")
        }
        "1.6.1" => Some("93a2c733b736b700109b4efe9455e553fd97727d69f3dd3974cda0229b899a57"),
        "1.5.32" => Some("810cd92324540c2299b72c291ff4fb10c2f688aa7cfbd4291be5ec030aec41a0"),
        "1.5.29" => Some("1cb441ddb6f4dd38e8c3a1e1bf1e11b9509da7a2deac5d1e9bba9de27111a608"),
        _ => None,
    }
}

#[derive(Clone, Copy)]
enum Field<'a> {
    Number(u64),
    Bytes(&'a [u8]),
    Fixed,
}

impl<'a> Field<'a> {
    fn bytes(self) -> Option<&'a [u8]> {
        match self {
            Self::Bytes(b) => Some(b),
            _ => None,
        }
    }

    fn number(self) -> Option<u64> {
        match self {
            Self::Number(n) => Some(n),
            _ => None,
        }
    }

    fn text(self) -> Option<&'a str> {
        std::str::from_utf8(self.bytes()?).ok()
    }
}

fn varint(bytes: &mut &[u8]) -> Option<u64> {
    let mut value = 0;
    for shift in (0..=63).step_by(7) {
        let (&byte, rest) = bytes.split_first()?;
        *bytes = rest;
        if shift == 63 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 128 {
            return Some(value);
        }
    }
    None
}

fn next<'a>(bytes: &mut &'a [u8]) -> Option<(u32, u8, Field<'a>)> {
    let tag = varint(bytes)?;
    let number = u32::try_from(tag >> 3)
        .ok()
        .filter(|n| (1..=0x1fff_ffff).contains(n))?;
    let wire = (tag & 7) as u8;
    let value = match wire {
        0 => Field::Number(varint(bytes)?),
        2 => {
            let len = usize::try_from(varint(bytes)?).ok()?;
            let (field, rest) = bytes.split_at_checked(len)?;
            *bytes = rest;
            Field::Bytes(field)
        }
        1 | 5 => {
            *bytes = bytes.get(if wire == 1 { 8 } else { 4 }..)?;
            Field::Fixed
        }
        _ => return None,
    };
    Some((number, wire, value))
}

struct Fields<'a>(Vec<(u32, Field<'a>)>);

impl<'a> Fields<'a> {
    fn parse(mut bytes: &'a [u8]) -> Option<Self> {
        let mut fields = Vec::new();
        while !bytes.is_empty() {
            let (tag, _, value) = next(&mut bytes)?;
            fields.push((tag, value));
        }
        Some(Self(fields))
    }

    fn all(&self, tag: u32) -> impl Iterator<Item = Field<'a>> + '_ {
        self.0
            .iter()
            .filter(move |(number, _)| *number == tag)
            .map(|(_, f)| *f)
    }

    fn last(&self, tag: u32) -> Option<Field<'a>> {
        self.all(tag).last()
    }
}

#[derive(Serialize, Deserialize)]
struct Attribute {
    number: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

type Definition = HashMap<String, Attribute>;

#[derive(Serialize, Deserialize)]
pub(super) struct Decoder(HashMap<String, Definition>);

/// What has been loaded, by the executable's SHA-256.
static DECODERS: Mutex<Option<HashMap<String, Arc<Decoder>>>> = Mutex::new(None);

fn cached(sha256: &str) -> Option<Arc<Decoder>> {
    DECODERS.lock().unwrap().as_ref()?.get(sha256).cloned()
}

fn cache(sha256: &str, decoder: Decoder) -> Arc<Decoder> {
    DECODERS
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .entry(sha256.to_owned())
        .or_insert_with(|| Arc::new(decoder))
        .clone()
}

/// Which executables [`load`] takes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Releases {
    /// A release this build knows, and on Linux x64 its very file.
    Known,
    /// Any whose steps can be read, for a program found on this computer. Its version may
    /// be newer than this build.
    Any,
}

/// The executable at `path`, about to be run: its SHA-256 and what it describes, which is
/// saved so its chats can be read without it.
pub(super) fn load(
    path: &Path,
    version: &str,
    releases: Releases,
    layouts: &Layouts,
) -> std::io::Result<(String, Arc<Decoder>)> {
    let invalid = |why| std::io::Error::new(std::io::ErrorKind::InvalidData, why);
    let pinned = pinned_linux_image(version);
    if releases == Releases::Known && pinned.is_none() {
        return Err(invalid(format!(
            "Antigravity version {version} is not supported"
        )));
    }
    let (hash, binary) = read(path)?;
    if releases == Releases::Known
        && cfg!(all(target_os = "linux", target_arch = "x86_64"))
        && pinned != Some(hash.as_str())
    {
        return Err(invalid(
            "Antigravity executable does not match the pinned Linux x64 release".into(),
        ));
    }
    let decoder = match cached(&hash) {
        Some(decoder) => decoder,
        None => cache(&hash, Decoder::from_binary(&binary).map_err(invalid)?),
    };
    layouts.save_or_warn(&hash, version, &decoder);
    Ok((hash, decoder))
}

/// What the executable that wrote a recorded chat describes: from its saved layout, or else
/// from the executable itself, if it is still the recorded one.
pub(super) fn recorded(
    path: &Path,
    version: &str,
    sha256: &str,
    layouts: Option<&Layouts>,
) -> Result<Arc<Decoder>, String> {
    if let Some(decoder) = cached(sha256) {
        return Ok(decoder);
    }
    if let Some(decoder) = layouts.and_then(|layouts| layouts.read(sha256)) {
        return Ok(cache(sha256, decoder));
    }
    let (_, binary) = read(path)
        .ok()
        .filter(|(hash, _)| hash == sha256)
        .ok_or_else(|| {
            format!("Antigravity {version}, which wrote this chat, is no longer installed")
        })?;
    let decoder = cache(sha256, Decoder::from_binary(&binary)?);
    if let Some(layouts) = layouts {
        layouts.save_or_warn(sha256, version, &decoder);
    }
    Ok(decoder)
}

/// The executable's SHA-256 and its bytes.
fn read(path: &Path) -> std::io::Result<(String, Vec<u8>)> {
    let mut binary = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_IMAGE + 1).read_to_end(&mut binary))
        .map_err(|error| {
            std::io::Error::new(error.kind(), format!("Antigravity executable: {error}"))
        })?;
    if binary.len() as u64 > MAX_IMAGE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Antigravity executable exceeds the size limit",
        ));
    }
    Ok((format!("{:x}", Sha256::digest(&binary)), binary))
}

/// For tests: forget what was loaded, as a module that starts again has.
#[cfg(test)]
pub(super) fn forget(sha256: &str) {
    if let Some(cache) = DECODERS.lock().unwrap().as_mut() {
        cache.remove(sha256);
    }
}

fn qualified(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.'))
}

fn proto_path(path: &[u8]) -> bool {
    path.ends_with(b".proto")
        && path
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || b"_./-".contains(b))
}

impl Decoder {
    pub(super) fn from_binary(binary: &[u8]) -> Result<Self, String> {
        let mut decoder = Self(HashMap::new());
        // A raw FileDescriptorProto begins with its filename (field 1). Other binary
        // data can contain the same string, so check the protobuf prefix as well.
        for (start, _) in binary.iter().enumerate().filter(|(_, b)| **b == 0x0a) {
            let Some(&size @ 5..=127) = binary.get(start + 1) else {
                continue;
            };
            let end = start + 2 + usize::from(size);
            if !matches!(binary.get(end), Some(0x12 | 0x1a | 0x22))
                || !binary.get(start + 2..end).is_some_and(proto_path)
            {
                continue;
            }
            decoder.file_prefix(&binary[start..]);
        }
        decoder.complete()
    }

    /// Itself, when it describes what reading a step needs.
    pub(super) fn complete(self) -> Result<Self, String> {
        let known = self
            .0
            .get(STEP)
            .ok_or("Antigravity executable has no Step descriptor")?;
        for member in [
            "type",
            "status",
            "metadata",
            "user_input",
            "planner_response",
            "generic",
            "checkpoint",
        ] {
            if !known.contains_key(member) {
                return Err(format!("Antigravity Step descriptor is missing {member}"));
            }
        }
        Ok(self)
    }

    fn file_prefix(&mut self, data: &[u8]) {
        let mut rest = &data[..data.len().min(MAX_DESCRIPTOR)];
        let mut scope = None;
        let mut messages = Vec::new();
        let mut singletons = 0u16;
        while let Some((tag, wire, value)) = next(&mut rest) {
            if matches!(tag, 1 | 2 | 8 | 9 | 12 | 14) {
                if singletons & (1 << tag) != 0 {
                    break;
                }
                singletons |= 1 << tag;
            }
            match (tag, wire) {
                (1, 2) => (),
                (2, 2) => {
                    scope = value.text().filter(|name| qualified(name));
                    if scope.is_none() {
                        break;
                    }
                }
                (3, 2) if value.bytes().is_some_and(proto_path) => (),
                (4..=7, 2) => {
                    let Some(fields) = value.bytes().and_then(Fields::parse) else {
                        break;
                    };
                    if !fields.last(1).and_then(Field::text).is_some_and(qualified) {
                        break;
                    }
                    if tag == 4 {
                        messages.push(fields);
                    }
                }
                (8 | 9, 2) | (10, 0 | 2) | (11 | 14, 0) => (),
                (12, 2) if value.text() == Some("editions") => (),
                _ => break,
            }
        }
        if let Some(scope) = scope {
            let scope = format!(".{scope}");
            for fields in messages {
                self.describe(&scope, &fields, 0);
            }
        }
    }

    fn describe(&mut self, parent: &str, fields: &Fields<'_>, depth: usize) {
        if depth > 16 {
            return;
        }
        let Some(name) = fields
            .last(1)
            .and_then(Field::text)
            .filter(|name| qualified(name))
        else {
            return;
        };
        let name = format!("{parent}.{name}");
        let mut definition = Definition::new();
        for field in fields
            .all(2)
            .filter_map(|raw| raw.bytes().and_then(Fields::parse))
        {
            let Some(key) = field
                .last(1)
                .and_then(Field::text)
                .filter(|name| qualified(name))
            else {
                continue;
            };
            let Some(number) = field
                .last(3)
                .and_then(Field::number)
                .and_then(|n| u32::try_from(n).ok())
            else {
                continue;
            };
            let message = field.last(6).and_then(Field::text).map(str::to_owned);
            definition.insert(key.to_owned(), Attribute { number, message });
        }
        self.0.insert(name.clone(), definition);
        for child in fields
            .all(3)
            .filter_map(|raw| raw.bytes().and_then(Fields::parse))
        {
            self.describe(&name, &child, depth + 1);
        }
    }

    pub fn step<'a>(&'a self, payload: &'a [u8]) -> Result<Message<'a>, String> {
        self.message(STEP, payload)
            .ok_or_else(|| "Antigravity Step protobuf is malformed".into())
    }

    /// MCP calls from a transferred chat must name the original root, never a child conversation.
    pub(super) fn conversation_root(&self, bytes: &[u8]) -> Option<uuid::Uuid> {
        let kind = ".exa.cortex_pb.CortexTrajectoryMetadata";
        let root = self.field(kind, "root_conversation_id")?.0;
        let parent = self.field(kind, "parent_conversation_id")?.0;
        let fields = Fields::parse(bytes)?;
        if fields.last(parent).is_some() || fields.all(root).count() != 1 {
            return None;
        }
        let value = fields.last(root)?.text()?;
        let id = uuid::Uuid::parse_str(value).ok()?;
        (!id.is_nil() && id.to_string() == value).then_some(id)
    }

    /// The number of `kind`'s field `name`, and the message type it holds if any; `None`
    /// when the executable describes no such message or field.
    pub(super) fn field(&self, kind: &str, name: &str) -> Option<(u32, Option<&str>)> {
        let attribute = self.0.get(kind)?.get(name)?;
        Some((attribute.number, attribute.message.as_deref()))
    }

    /// The message `bytes` of type `kind` without the members that `paths` name. A path goes
    /// down by dots, as in `chat_model.tools`. Everything else keeps its order and its bytes,
    /// also a member that a path means but the executable describes by no such name. `None`
    /// when the executable doesn't describe `kind`, or `bytes` isn't a message.
    pub(super) fn without(&self, kind: &str, mut bytes: &[u8], paths: &[&str]) -> Option<Vec<u8>> {
        let definition = self.0.get(kind)?;
        let mut kept = Vec::new();
        while !bytes.is_empty() {
            let from = bytes;
            let (number, _, value) = next(&mut bytes)?;
            let whole = &from[..from.len() - bytes.len()];
            let mut left_out = false;
            let mut below = Vec::new();
            let mut child = None;
            for path in paths {
                let (name, rest) = match path.split_once('.') {
                    Some((name, rest)) => (name, Some(rest)),
                    None => (*path, None),
                };
                let Some(attribute) = definition.get(name).filter(|a| a.number == number) else {
                    continue;
                };
                match rest {
                    Some(rest) => below.push(rest),
                    None => left_out = true,
                }
                child = attribute.message.as_deref();
            }
            match (child, value) {
                _ if left_out => (),
                (Some(child), Field::Bytes(inner)) if !below.is_empty() => {
                    let inner = self.without(child, inner, &below)?;
                    super::steps::key(&mut kept, number, 2);
                    super::steps::varint(&mut kept, inner.len() as u64);
                    kept.extend(inner);
                }
                _ => kept.extend_from_slice(whole),
            }
        }
        Some(kept)
    }

    /// For tests: the message `bytes` of type `kind` with the entries of each map in it in the
    /// order of their keys, because the agent writes them in another order each time. The order
    /// of everything else has a meaning and stays, and so does what the executable doesn't
    /// describe as a message. `None` when it doesn't describe `kind`, or `bytes` isn't a message.
    #[cfg(test)]
    pub(super) fn with_ordered_maps(&self, kind: &str, mut bytes: &[u8]) -> Option<Vec<u8>> {
        let definition = self.0.get(kind)?;
        let mut maps = std::collections::BTreeSet::new();
        let mut fields: Vec<(u32, Vec<u8>)> = Vec::new();
        while !bytes.is_empty() {
            let from = bytes;
            let (number, _, value) = next(&mut bytes)?;
            let mut field = from[..from.len() - bytes.len()].to_vec();
            if let Some((name, attribute)) = definition.iter().find(|(_, a)| a.number == number) {
                let child = attribute.message.as_deref();
                let child = child.filter(|child| self.describes(child));
                if let (Some(child), Field::Bytes(inner)) = (child, value) {
                    field.truncate(field.len() - inner.len());
                    field.extend(self.with_ordered_maps(child, inner)?);
                    if self.is_map_entry(kind, name, child) {
                        maps.insert(number);
                    }
                }
            }
            fields.push((number, field));
        }
        for map in maps {
            let mut entries: Vec<Vec<u8>> = fields
                .iter()
                .filter(|(number, _)| *number == map)
                .map(|(_, entry)| entry.clone())
                .collect();
            entries.sort_by_key(|entry| entry_key(entry));
            let places = fields.iter_mut().filter(|(number, _)| *number == map);
            for ((_, place), entry) in places.zip(entries) {
                *place = entry;
            }
        }
        Some(fields.into_iter().flat_map(|(_, field)| field).collect())
    }

    /// Whether `child` is the entry of the map `field` in the message `kind`. A descriptor has
    /// no maps: it declares the field `tool_names` as repeated messages of a type that the
    /// compiler puts into `kind`, with the name `ToolNamesEntry` and the members `key` and
    /// `value`.
    #[cfg(test)]
    fn is_map_entry(&self, kind: &str, field: &str, child: &str) -> bool {
        let words = field.split('_').map(|word| {
            let (first, rest) = word.split_at(word.len().min(1));
            first.to_ascii_uppercase() + rest
        });
        let number = |name| self.field(child, name).map(|(number, _)| number);
        child == format!("{kind}.{}Entry", words.collect::<String>())
            && self.0[child].len() == 2
            && (number("key"), number("value")) == (Some(1), Some(2))
    }

    /// Whether the executable describes the message `kind`.
    pub(super) fn describes(&self, kind: &str) -> bool {
        self.0.contains_key(kind)
    }

    fn message<'a>(&'a self, kind: &str, bytes: &'a [u8]) -> Option<Message<'a>> {
        Some(Message {
            decoder: self,
            definition: self.0.get(kind),
            fields: Fields::parse(bytes)?,
        })
    }
}

pub(super) struct Message<'a> {
    decoder: &'a Decoder,
    definition: Option<&'a Definition>,
    fields: Fields<'a>,
}

impl<'a> Message<'a> {
    fn attr(&self, name: &str) -> Option<&'a Attribute> {
        self.definition?.get(name)
    }
    fn field(&self, name: &str) -> Option<Field<'a>> {
        self.fields.last(self.attr(name)?.number)
    }
    pub fn number(&self, name: &str) -> Option<u64> {
        self.field(name)?.number()
    }
    pub fn text(&self, name: &str) -> Option<&'a str> {
        self.field(name)?.text()
    }
    pub fn bytes(&self, name: &str) -> Option<&'a [u8]> {
        self.field(name)?.bytes()
    }
    /// The first text field `name` in this message or in any message below it, for a field
    /// whose place this build doesn't have to know.
    pub fn find_text(&self, name: &str) -> Option<&'a str> {
        self.find_text_within(name, 8)
    }

    fn find_text_within(&self, name: &str, depth: usize) -> Option<&'a str> {
        if let Some(text) = self.text(name).filter(|text| !text.is_empty()) {
            return Some(text);
        }
        let depth = depth.checked_sub(1)?;
        self.definition?.values().find_map(|attr| {
            let kind = attr.message.as_deref()?;
            self.fields
                .all(attr.number)
                .filter_map(|value| self.decoder.message(kind, value.bytes()?))
                .find_map(|below| below.find_text_within(name, depth))
        })
    }

    pub fn named(&self, name: &str) -> Option<Self> {
        self.repeated(name).next_back()
    }
    pub fn repeated(&self, name: &str) -> impl DoubleEndedIterator<Item = Self> + '_ {
        let attr = self.attr(name);
        let kind = attr.and_then(|attr| attr.message.as_deref());
        self.fields.0.iter().filter_map(move |(tag, value)| {
            (*tag == attr?.number).then_some(())?;
            self.decoder.message(kind?, value.bytes()?)
        })
    }

    /// Read by the supplied tag only if the child descriptor was not found.
    pub fn text_or_tag(&self, name: &str, unresolved_tag: u32) -> Option<&'a str> {
        std::str::from_utf8(self.bytes_or_tag(name, unresolved_tag)?).ok()
    }

    pub fn bytes_or_tag(&self, name: &str, unresolved_tag: u32) -> Option<&'a [u8]> {
        match self.definition {
            Some(_) => self.bytes(name),
            None => self.fields.last(unresolved_tag)?.bytes(),
        }
    }
}

/// The key of a map's entry, from the whole field that holds the entry.
#[cfg(test)]
fn entry_key(mut field: &[u8]) -> Option<Vec<u8>> {
    let mut entry = next(&mut field)?.2.bytes()?;
    while !entry.is_empty() {
        let from = entry;
        if next(&mut entry)?.0 == 1 {
            return Some(from[..from.len() - entry.len()].to_vec());
        }
    }
    None
}

#[cfg(test)]
pub(super) fn synthetic_decoder() -> Decoder {
    fn varint(mut n: usize) -> Vec<u8> {
        let mut bytes = Vec::new();
        while n > 127 {
            bytes.push((n as u8 & 127) | 128);
            n >>= 7;
        }
        bytes.push(n as u8);
        bytes
    }
    fn field(tag: usize, value: impl AsRef<[u8]>) -> Vec<u8> {
        let value = value.as_ref();
        [varint((tag << 3) | 2), varint(value.len()), value.to_vec()].concat()
    }
    fn attr(name: &str, number: usize, kind: Option<&str>) -> Vec<u8> {
        let mut raw = field(1, name);
        raw.extend(varint(24));
        raw.extend(varint(number));
        if let Some(kind) = kind {
            raw.extend(field(6, kind));
        }
        field(2, raw)
    }
    let mut image = field(1, "synthetic.proto");
    image.extend(field(2, "gemini_coder"));
    let mut step = field(1, "Step");
    for (name, number, kind) in [
        ("type", 27, None),
        ("status", 28, None),
        ("metadata", 32, None),
        ("user_input", 29, Some(".gemini_coder.Prompt")),
        ("planner_response", 33, None),
        ("generic", 34, None),
        ("checkpoint", 35, Some(".gemini_coder.Checkpoint")),
    ] {
        step.extend(attr(name, number, kind));
    }
    image.extend(field(4, step));
    let mut prompt = field(1, "Prompt");
    prompt.extend(attr("user_response", 14, None));
    image.extend(field(4, prompt));
    let mut checkpoint = field(1, "Checkpoint");
    checkpoint.extend(attr("session_summary", 14, None));
    image.extend(field(4, checkpoint));
    Decoder::from_binary(&image).unwrap()
}
