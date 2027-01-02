use super::{
    clean_title, source_root, text_content, Code, Cursor, JournalCheck, Page, Session, State,
    Subagent, Unsupported,
};
use crate::runner::move_hosts::MoveHosts;
use serde_json::Value;
use std::cmp::Reverse;
use std::collections::{hash_map::Entry, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, SystemTime};

// Pi 1.8.0 through 1.12.0 write these entry types under the version 3 header.
// The header doesn't name the Pi release; don't infer a writer from its version.
const ENTRY_TYPES: [&str; 11] = [
    "message",
    "thinking_level_change",
    "model_change",
    "usage",
    "compaction",
    "branch_summary",
    "custom",
    "custom_message",
    "context_edit",
    "label",
    "session_info",
];

pub(in crate::runner::import) fn location() -> Option<PathBuf> {
    Some(source_root("PI_CODING_AGENT_DIR", Path::new(".pi/agent"))?.join("sessions"))
}

pub fn list(hosts: &dyn MoveHosts, location: &Path, after: Cursor<'_>, limit: usize) -> Page {
    let folders = match fs::read_dir(location) {
        Ok(folders) => folders,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Page::empty(location, State::None)
        }
        Err(_) => return Page::empty(location, State::Unreadable),
    };
    let Ok(Found {
        candidates,
        skipped,
        ..
    }) = discover(folders, |path| hosts.pi_header(path))
    else {
        return Page::empty(location, State::Unreadable);
    };
    forget_others(location, &candidates);
    let mut candidates: Vec<_> = candidates
        .into_values()
        .filter(|candidate| {
            after.is_none_or(|(time, id)| candidate.row.key() > (Reverse(time), id))
        })
        .collect();
    candidates.sort_unstable_by(|a, b| a.row.key().cmp(&b.row.key()));
    let has_more = candidates.len() > limit;
    candidates.truncate(limit);
    finish(&mut candidates);
    let rows = candidates.into_iter().map(|candidate| candidate.row);
    Page::new(location, skipped, rows.collect(), has_more)
}

/// Read the candidates' journals, a few at a time: a person's chats can be gigabytes.
fn finish(candidates: &mut [Candidate]) {
    const READERS: usize = 4;

    let waiting = Mutex::new(candidates.iter_mut());
    let next = || {
        waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .next()
    };
    std::thread::scope(|scope| {
        for _ in 0..READERS {
            scope.spawn(|| {
                while let Some(candidate) = next() {
                    candidate.finish();
                }
            });
        }
    });
}

/// How long ago a journal must have been written for what was found in it to be kept. File times
/// go in steps, of up to 16 ms on Windows and two seconds on some external disks, so a journal
/// that is written twice within one step has the same time both times.
const SETTLED_AFTER: Duration = Duration::from_secs(3);

/// What was found in a journal that had this size and was last written at this time.
struct Known {
    size: u64,
    modified: SystemTime,
    journal: JournalCheck,
}

/// The journals read so far. The list is asked for each time somebody opens the page on which
/// chats are taken over, and only the journals that changed are read again.
static KNOWN: Mutex<Option<HashMap<PathBuf, Known>>> = Mutex::new(None);

fn known<T>(act: impl FnOnce(&mut HashMap<PathBuf, Known>) -> T) -> T {
    let mut known = KNOWN.lock().unwrap_or_else(PoisonError::into_inner);
    act(known.get_or_insert_default())
}

/// Forget the journals of `location` that are gone.
fn forget_others(location: &Path, candidates: &HashMap<String, Candidate>) {
    let there: HashSet<&Path> = candidates.values().map(|found| &*found.path).collect();
    known(|known| known.retain(|path, _| !path.starts_with(location) || there.contains(&**path)));
}

/// The chats below the folders, each by its id.
struct Found {
    candidates: HashMap<String, Candidate>,
    /// The folders and journals that gave no chat.
    skipped: usize,
    /// The ones among them that couldn't be read, so any chat can be in them.
    unread: usize,
}

fn discover(
    folders: fs::ReadDir,
    header: impl Fn(&Path) -> io::Result<Option<Value>>,
) -> io::Result<Found> {
    let mut candidates = HashMap::<_, Candidate>::new();
    let mut unread = 0;
    let mut without_header = 0;
    for folder in folders {
        let folder = folder?;
        match folder.file_type() {
            Ok(kind) if kind.is_dir() => {}
            Ok(_) => continue,
            Err(_) => {
                unread += 1;
                continue;
            }
        }
        // One that can't be read, or that has just gone, hides its own chats and no others.
        let Ok(files) = fs::read_dir(folder.path()) else {
            unread += 1;
            continue;
        };
        for file in files {
            let Ok(file) = file else {
                unread += 1;
                continue;
            };
            let path = file.path();
            if !path.extension().is_some_and(|ext| ext == "jsonl") {
                continue;
            }
            match file.file_type() {
                Ok(kind) if kind.is_file() => {}
                Ok(_) => continue,
                Err(_) => {
                    unread += 1;
                    continue;
                }
            }
            let mut candidate = match Candidate::read(&header, path) {
                Ok(Some(candidate)) => candidate,
                Ok(None) => {
                    without_header += 1;
                    continue;
                }
                Err(_) => {
                    unread += 1;
                    continue;
                }
            };
            match candidates.entry(candidate.row.session.clone()) {
                Entry::Vacant(slot) => {
                    slot.insert(candidate);
                }
                Entry::Occupied(mut slot) => {
                    let old = slot.get_mut();
                    if (candidate.modified, &candidate.path) > (old.modified, &old.path) {
                        std::mem::swap(old, &mut candidate);
                    }
                    old.row
                        .refuse(Unsupported::whole_session(Code::DuplicateSession));
                }
            }
        }
    }
    Ok(Found {
        candidates,
        skipped: unread + without_header,
        unread,
    })
}

/// Whether Pi opens a chat of this id (its `assertValidSessionId`). Pi makes a UUID, but `pi
/// --session-id` takes a name of the person's own choice.
fn is_session_id(id: &str) -> bool {
    let plain = |byte: Option<&u8>| byte.is_some_and(u8::is_ascii_alphanumeric);
    let bytes = id.as_bytes();
    plain(bytes.first())
        && plain(bytes.last())
        && (bytes.iter()).all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(byte))
}

pub(in crate::runner::import) fn install_candidate(
    folders: fs::ReadDir,
    id: &str,
    header: impl Fn(&Path) -> io::Result<Option<Value>>,
) -> io::Result<Option<Result<PathBuf, Unsupported>>> {
    let mut found = discover(folders, header)?;
    let Some(candidate) = found.candidates.remove(id) else {
        return if found.unread == 0 {
            Ok(None)
        } else {
            Err(io::Error::other(
                "the Pi session search could not read every journal",
            ))
        };
    };
    if candidate.row.unsupported.is_none()
        && candidate.version == Some(3)
        && candidate.size.is_none()
    {
        return Err(io::Error::other("the Pi session journal could not be read"));
    }
    Ok(Some(if let Some(unsupported) = candidate.row.unsupported {
        Err(unsupported)
    } else {
        Ok(candidate.path)
    }))
}

struct Candidate {
    row: Session,
    path: PathBuf,
    modified: Option<SystemTime>,
    version: Option<u64>,
    size: Option<u64>,
}

impl Candidate {
    /// The chat in the journal at `path`; `None` when it was read and has no header.
    fn read(
        header: impl Fn(&Path) -> io::Result<Option<Value>>,
        path: PathBuf,
    ) -> io::Result<Option<Self>> {
        let metadata = path.metadata().ok();
        let Some(header) = header(&path)? else {
            return Ok(None);
        };
        let Some(session) = header["id"].as_str().map(str::to_owned) else {
            return Ok(None);
        };
        let created_at_ms = timestamp(&header).unwrap_or_default();
        let tail = metadata
            .as_ref()
            .and_then(|metadata| read_tail(&path, metadata.len()).ok());
        let size = tail
            .as_ref()
            .and_then(|_| metadata.as_ref().map(fs::Metadata::len));
        let updated_at_ms = tail.flatten().unwrap_or(created_at_ms);
        Ok(Some(Self {
            row: Session {
                session,
                title: header["name"].as_str().unwrap_or_default().to_owned(),
                folder: header["cwd"].as_str().unwrap_or_default().to_owned(),
                created_at_ms,
                updated_at_ms,
                message_count: 0,
                subagent: if header["parentSession"]
                    .as_str()
                    .is_some_and(|parent| !parent.is_empty())
                {
                    Subagent::Maybe
                } else {
                    Subagent::No
                },
                writer_version: None,
                supported: true,
                unsupported: None,
                installed: None,
                origin: Default::default(),
            },
            path,
            modified: metadata.and_then(|m| m.modified().ok()),
            version: header["version"].as_u64(),
            size,
        }))
    }

    fn journal(&self) -> JournalCheck {
        if self.version == Some(3) && self.size.is_none() {
            return JournalCheck::refused(Code::Unreadable);
        }
        let stamp = self.size.zip(self.modified);
        let read_before = known(|known| {
            let of_now = |known: &&Known| Some((known.size, known.modified)) == stamp;
            let known = known.get(&self.path).filter(of_now)?;
            Some(known.journal.clone())
        });
        if let Some(journal) = read_before {
            return journal;
        }
        let journal = classify_journal(
            &self.path,
            &self.row.session,
            self.version,
            self.size.unwrap_or_default(),
            Some(&self.row.title),
        );
        let unreadable = Some(Unsupported::whole_session(Code::Unreadable));
        let settled = |(_, modified): &(u64, SystemTime)| {
            modified.elapsed().is_ok_and(|since| since > SETTLED_AFTER)
        };
        let stamp = stamp.filter(|_| journal.unsupported != unreadable);
        if let Some((size, modified)) = stamp.filter(settled) {
            let found = Known {
                size,
                modified,
                journal: journal.clone(),
            };
            known(|known| known.insert(self.path.clone(), found));
        }
        journal
    }

    fn finish(&mut self) {
        let journal = self.journal();
        self.row.message_count = journal.message_count;
        self.row.title = journal
            .title
            .or_else(|| clean_title(&self.row.title))
            .unwrap_or_default();
        if let Some(unsupported) = journal
            .unsupported
            .filter(|_| self.row.unsupported.is_none())
        {
            self.row.refuse(unsupported);
        }
    }
}

#[cfg(test)]
#[test]
fn pi_import_cannot_report_absence_after_skipping_a_project_journal() {
    let root = tempfile::tempdir().unwrap();
    let project = root.path().join("project");
    fs::create_dir(&project).unwrap();
    let check = |header: fn(&Path) -> io::Result<Option<Value>>| {
        install_candidate(fs::read_dir(root.path()).unwrap(), "the-id", header)
    };
    let unreadable = |_: &Path| Err(io::Error::other("the disk doesn't answer"));
    assert!(check(unreadable).unwrap().is_none());
    let journal = project.join("chat.jsonl");
    fs::write(&journal, "no header").unwrap();
    // One that was read isn't the chat, whatever else it is.
    assert!(check(|_| Ok(None)).unwrap().is_none());
    assert!(check(unreadable)
        .unwrap_err()
        .to_string()
        .contains("could not read every journal"));
    fs::remove_file(journal).unwrap();
    assert!(check(unreadable).unwrap().is_none());
}

fn timestamp(value: &Value) -> Option<u64> {
    let stamp: jiff::Timestamp = value["timestamp"].as_str()?.parse().ok()?;
    u64::try_from(stamp.as_millisecond()).ok()
}

fn read_tail(path: &Path, size: u64) -> io::Result<Option<u64>> {
    let mut file = File::open(path)?;
    check_size(&file, size)?;
    let mut end = size;
    let mut block = [0; 8192];
    let mut reversed = Vec::new();
    let mut first = true;
    while end != 0 {
        let len = end.min(block.len() as u64) as usize;
        end -= len as u64;
        file.seek(SeekFrom::Start(end))?;
        let bytes = &mut block[..len];
        file.read_exact(bytes)?;
        // Ignore the terminator, not an empty last line after another newline.
        let bytes = if first {
            bytes.strip_suffix(b"\n").unwrap_or(bytes)
        } else {
            bytes
        };
        first = false;
        match bytes.iter().rposition(|&b| b == b'\n') {
            Some(start) => {
                reversed.extend(bytes[start + 1..].iter().rev());
                break;
            }
            None => reversed.extend(bytes.iter().rev()),
        }
    }
    check_size(&file, size)?;
    reversed.reverse();
    Ok(serde_json::from_slice::<Value>(&reversed)
        .ok()
        .and_then(|last| timestamp(&last)))
}

fn check_size(file: &File, size: u64) -> io::Result<()> {
    if file.metadata()?.len() == size {
        Ok(())
    } else {
        Err(io::Error::other(
            "the Pi journal changed size while being read",
        ))
    }
}

impl JournalCheck {
    fn refused(code: Code) -> Self {
        Self {
            unsupported: Some(Unsupported::whole_session(code)),
            ..Self::default()
        }
    }
}

/// Classify a located journal using the `MoveHosts::pi_header` result and the size of the snapshot.
/// Duplicate header ids are checked during discovery, not in the single-file scan.
pub(crate) fn classify(
    path: &Path,
    header_id: &str,
    header_version: Option<u64>,
    size: u64,
) -> io::Result<JournalCheck> {
    if header_version != Some(3) {
        return Ok(JournalCheck::refused(Code::UnprovenVersion));
    }
    scan(path, header_id, size, None)
}

fn classify_journal(
    path: &Path,
    header_id: &str,
    header_version: Option<u64>,
    size: u64,
    header_name: Option<&str>,
) -> JournalCheck {
    if header_version != Some(3) {
        return JournalCheck::refused(Code::UnprovenVersion);
    }
    scan(path, header_id, size, header_name)
        .unwrap_or_else(|_| JournalCheck::refused(Code::Unreadable))
}

#[derive(Default)]
struct Scan {
    parents: HashMap<String, Option<String>>,
    messages: HashSet<String>,
    users: HashMap<String, u64>,
    names: HashMap<String, u64>,
    leaf: Option<String>,
    unknown: Option<Unsupported>,
}

impl Scan {
    fn entry(&mut self, value: &Value, offset: u64) {
        let id = value["id"].as_str();
        let kind = value["type"].as_str();
        if !kind.is_some_and(|kind| ENTRY_TYPES.contains(&kind)) && self.unknown.is_none() {
            self.unknown = Some(Unsupported {
                code: Code::UnknownEntry,
                entry: id.map(str::to_owned),
            });
        }
        let Some(id) = id else { return };
        self.leaf = Some(id.to_owned());
        self.parents
            .insert(id.to_owned(), value["parentId"].as_str().map(str::to_owned));
        // Offsets keep message and title text out of the scan's retained state.
        self.messages.remove(id);
        self.users.remove(id);
        self.names.remove(id);
        match kind {
            Some("session_info") if session_name(value).is_some() => {
                self.names.insert(id.to_owned(), offset);
            }
            Some("message") => match value["message"]["role"].as_str() {
                Some("user") => {
                    self.messages.insert(id.to_owned());
                    self.users.insert(id.to_owned(), offset);
                }
                Some("assistant") => {
                    self.messages.insert(id.to_owned());
                }
                _ => {}
            },
            _ => {}
        }
    }

    fn finish(
        self,
        reader: &mut BufReader<File>,
        header_id: &str,
        header_name: Option<&str>,
    ) -> io::Result<JournalCheck> {
        let mut result = JournalCheck::default();
        let mut name = None;
        let mut first_user = None;
        let mut seen = HashSet::new();
        let mut next = self.leaf.as_deref();
        let mut invalid =
            (!is_session_id(header_id)).then(|| Unsupported::whole_session(Code::InvalidJournal));
        while let Some(id) = next {
            seen.insert(id);
            result.message_count += u64::from(self.messages.contains(id));
            name = name.or_else(|| self.names.get(id).copied());
            first_user = self.users.get(id).copied().or(first_user);
            next = self.parents[id].as_deref();
            if next
                .is_some_and(|parent| seen.contains(parent) || !self.parents.contains_key(parent))
            {
                invalid.get_or_insert_with(|| Unsupported {
                    code: Code::InvalidJournal,
                    entry: Some(id.to_owned()),
                });
                break;
            }
        }
        result.unsupported = self.unknown.or(invalid);
        if let Some(header_name) = header_name {
            let stored_name = name
                .map(|offset| read_entry_at(reader, offset))
                .transpose()?;
            let mut title = clean_title(
                stored_name
                    .as_ref()
                    .and_then(session_name)
                    .unwrap_or(header_name),
            );
            if let Some(offset) = first_user.filter(|_| title.is_none()) {
                let value = read_entry_at(reader, offset)?;
                title = text_content(&value["message"]["content"])
                    .as_deref()
                    .and_then(clean_title);
            }
            result.title = Some(title.unwrap_or_default());
        }
        Ok(result)
    }
}

fn scan(
    path: &Path,
    header_id: &str,
    size: u64,
    header_name: Option<&str>,
) -> io::Result<JournalCheck> {
    let file = File::open(path)?;
    check_size(&file, size)?;
    let mut reader = BufReader::new(file);
    let mut scan = Scan::default();
    let mut line = Vec::new();
    let mut offset = 0;
    let mut past_header = false;
    let mut bounded = reader.by_ref().take(size);
    loop {
        line.clear();
        let len = bounded.read_until(b'\n', &mut line)?;
        if len == 0 {
            break;
        }
        let at = offset;
        offset += len as u64;
        let value = serde_json::from_slice::<Value>(&line);
        // read_header skips unparseable lines before the header; afterward every line counts.
        if !past_header {
            past_header = value.is_ok();
            #[cfg(any(test, feature = "test-seams"))]
            if past_header {
                truncate_after_header(path);
            }
            continue;
        }
        scan.entry(&value.unwrap_or(Value::Null), at);
    }
    if offset != size {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "short Pi journal read",
        ));
    }
    check_size(reader.get_ref(), size)?;
    let result = scan.finish(&mut reader, header_id, header_name)?;
    check_size(reader.get_ref(), size)?;
    Ok(result)
}

fn read_entry_at(reader: &mut BufReader<File>, offset: u64) -> io::Result<Value> {
    reader.seek(SeekFrom::Start(offset))?;
    let mut line = Vec::new();
    reader.read_until(b'\n', &mut line)?;
    Ok(serde_json::from_slice(&line).unwrap_or(Value::Null))
}

fn session_name(value: &Value) -> Option<&str> {
    value["name"].as_str()
}

#[cfg(any(test, feature = "test-seams"))]
static TRUNCATE_AFTER_HEADER: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-seams"))]
pub struct TruncateAfterHeader(PathBuf);

#[cfg(any(test, feature = "test-seams"))]
impl TruncateAfterHeader {
    pub fn arm(path: PathBuf) -> Self {
        TRUNCATE_AFTER_HEADER.lock().unwrap().push(path.clone());
        Self(path)
    }
}

#[cfg(any(test, feature = "test-seams"))]
impl Drop for TruncateAfterHeader {
    fn drop(&mut self) {
        TRUNCATE_AFTER_HEADER
            .lock()
            .unwrap()
            .retain(|p| p != &self.0);
    }
}

#[cfg(any(test, feature = "test-seams"))]
fn truncate_after_header(path: &Path) {
    let armed = {
        let mut paths = TRUNCATE_AFTER_HEADER.lock().unwrap();
        match paths.iter().position(|p| p == path) {
            Some(index) => {
                paths.swap_remove(index);
                true
            }
            None => false,
        }
    };
    if armed {
        File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(0)
            .unwrap();
    }
}
