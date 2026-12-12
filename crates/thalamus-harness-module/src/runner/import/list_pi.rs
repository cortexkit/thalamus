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
use std::time::SystemTime;

// Pi 1.8.0, 1.9.0, 1.9.1 and 1.10.0 write these entry types under the version 3 header.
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

pub(super) fn list(
    hosts: &dyn MoveHosts,
    location: &Path,
    after: Cursor<'_>,
    limit: usize,
) -> Page {
    let folders = match fs::read_dir(location) {
        Ok(folders) => folders,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Page::empty(location, State::None)
        }
        Err(_) => return Page::empty(location, State::Unreadable),
    };
    let Ok((candidates, skipped)) = discover(hosts, folders) else {
        return Page::empty(location, State::Unreadable);
    };
    let mut candidates: Vec<_> = candidates
        .into_values()
        .filter(|candidate| {
            after.is_none_or(|(time, id)| candidate.row.key() > (Reverse(time), id))
        })
        .collect();
    candidates.sort_unstable_by(|a, b| a.row.key().cmp(&b.row.key()));
    let has_more = candidates.len() > limit;
    let rows = candidates
        .into_iter()
        .take(limit)
        .map(Candidate::finish)
        .collect();
    Page::new(location, skipped, rows, has_more)
}

fn discover(
    hosts: &dyn MoveHosts,
    folders: fs::ReadDir,
) -> io::Result<(HashMap<String, Candidate>, usize)> {
    let mut candidates = HashMap::<_, Candidate>::new();
    let mut skipped = 0;
    for folder in folders {
        let folder = folder?;
        if !folder.file_type()?.is_dir() {
            continue;
        }
        for file in fs::read_dir(folder.path())? {
            let file = file?;
            let path = file.path();
            if !path.extension().is_some_and(|ext| ext == "jsonl") || !file.file_type()?.is_file() {
                continue;
            }
            let Some(mut candidate) = Candidate::read(hosts, path) else {
                skipped += 1;
                continue;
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
    Ok((candidates, skipped))
}

pub(in crate::runner::import) fn install_candidate(
    hosts: &dyn MoveHosts,
    folders: fs::ReadDir,
    id: &str,
) -> io::Result<Option<Result<PathBuf, Unsupported>>> {
    let (mut candidates, _) = discover(hosts, folders)?;
    Ok(candidates.remove(id).map(|candidate| {
        if let Some(unsupported) = candidate.row.unsupported {
            Err(unsupported)
        } else if candidate.version == Some(3) && candidate.size.is_none() {
            Err(Unsupported::whole_session(Code::Unreadable))
        } else {
            Ok(candidate.path)
        }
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
    fn read(hosts: &dyn MoveHosts, path: PathBuf) -> Option<Self> {
        let metadata = path.metadata().ok();
        let header = hosts.pi_header(&path)?;
        let created_at_ms = timestamp(&header).unwrap_or_default();
        let tail = metadata
            .as_ref()
            .and_then(|metadata| read_tail(&path, metadata.len()).ok());
        let size = tail
            .as_ref()
            .and_then(|_| metadata.as_ref().map(fs::Metadata::len));
        let updated_at_ms = tail.flatten().unwrap_or(created_at_ms);
        Some(Self {
            row: Session {
                session: header["id"].as_str()?.to_owned(),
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
            },
            path,
            modified: metadata.and_then(|m| m.modified().ok()),
            version: header["version"].as_u64(),
            size,
        })
    }

    fn finish(mut self) -> Session {
        let journal = if self.version == Some(3) && self.size.is_none() {
            JournalCheck::refused(Code::Unreadable)
        } else {
            classify_journal(
                &self.path,
                &self.row.session,
                self.version,
                self.size.unwrap_or_default(),
                Some(&self.row.title),
            )
        };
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
        self.row
    }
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
) -> JournalCheck {
    classify_journal(path, header_id, header_version, size, None)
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
        let mut invalid = uuid::Uuid::parse_str(header_id)
            .err()
            .map(|_| Unsupported::whole_session(Code::InvalidJournal));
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
            #[cfg(test)]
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

#[cfg(test)]
static TRUNCATE_AFTER_HEADER: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(in crate::runner::import) struct TruncateAfterHeader(PathBuf);

#[cfg(test)]
impl TruncateAfterHeader {
    pub(in crate::runner::import) fn arm(path: PathBuf) -> Self {
        TRUNCATE_AFTER_HEADER.lock().unwrap().push(path.clone());
        Self(path)
    }
}

#[cfg(test)]
impl Drop for TruncateAfterHeader {
    fn drop(&mut self) {
        TRUNCATE_AFTER_HEADER
            .lock()
            .unwrap()
            .retain(|p| p != &self.0);
    }
}

#[cfg(test)]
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

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use serde_json::json;

    const ID: &str = "00000000-0000-4000-8000-000000000001";
    const CREATED: &str = "2026-12-08T10:00:00.000Z";
    const CREATED_MS: u64 = 1_796_724_000_000;

    fn header(id: &str) -> Value {
        json!({"type":"session", "id":id, "version":3, "cwd":"/work", "timestamp":CREATED})
    }

    fn journal(dir: &Path, file: &str, header: Value, rows: &[Value]) -> PathBuf {
        let path = dir.join(file);
        let text = std::iter::once(&header)
            .chain(rows)
            .map(|row| format!("{row}\n"))
            .collect::<String>();
        fs::write(&path, text).unwrap();
        path
    }

    fn rig() -> (tempfile::TempDir, PathBuf) {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("project");
        fs::create_dir(&dir).unwrap();
        (root, dir)
    }

    #[test]
    fn import_list_pi_counts_active_messages_and_uses_the_session_name_or_first_user_text() {
        let (root, dir) = rig();
        let mut h = header(ID);
        h["parentSession"] = json!("/path/to/parent.jsonl");
        let mut entries = vec![
            json!({"type":"message","id":"root","parentId":null,"message":{"role":"user","content":[{"type":"image"},{"type":"text","text":"<!-- prompt marker -->"},{"type":"text","text":"  First text  \nMore details"}]}}),
            json!({"type":"message","id":"off","parentId":"root","message":{"role":"assistant"}}),
            json!({"type":"session_info","id":"off-name","parentId":"off","name":"Abandoned name"}),
            json!({"type":"custom","id":"custom","parentId":"root"}),
            json!({"type":"custom_message","id":"custom-message","parentId":"custom","message":{"role":"user"}}),
            json!({"type":"message","id":"leaf","parentId":"custom-message","timestamp":"2026-12-08T10:00:01.123Z","message":{"role":"assistant"}}),
        ];
        journal(&dir, "chat.jsonl", h.clone(), &entries);
        fs::write(dir.join("empty.jsonl"), "").unwrap();
        fs::write(
            dir.join("no-header.jsonl"),
            "{\"type\":\"message\",\"id\":\"m0\"}\n",
        )
        .unwrap();
        journal(root.path(), "too-shallow.jsonl", header("not-a-uuid"), &[]);
        fs::create_dir(dir.join("nested")).unwrap();
        journal(
            &dir.join("nested"),
            "too-deep.jsonl",
            header("not-a-uuid"),
            &[],
        );
        let reply = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            10,
        ))
        .unwrap();
        assert_eq!(
            reply["source"],
            json!({"state":"ok","location":root.path(),"skipped":2})
        );
        assert_eq!(
            reply["sessions"],
            json!([{
                "session":ID,"title":"First text","folder":"/work","created_at_ms":CREATED_MS,
                "updated_at_ms":CREATED_MS+1123,"message_count":2,"subagent":"maybe",
                "writer_version":null,"supported":true,"unsupported":null,"installed":null
            }])
        );

        entries.push(
            json!({"type":"session_info","id":"named","parentId":"leaf","name":"  **Active name**  \nMore details"}),
        );
        h["name"] = json!("Header title");
        journal(&dir, "chat.jsonl", h.clone(), &entries);
        let reply = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            10,
        ))
        .unwrap();
        assert_eq!(reply["sessions"][0]["title"], "**Active name**");
        assert_eq!(reply["sessions"][0]["updated_at_ms"], CREATED_MS);

        entries.push(json!({"type":"session_info","id":"blank","parentId":"named","name":"<!-- cleared title -->"}));
        journal(&dir, "chat.jsonl", h, &entries);
        let reply = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            10,
        ))
        .unwrap();
        assert_eq!(reply["sessions"][0]["title"], "First text");
    }

    #[test]
    fn import_list_pi_does_not_skip_the_first_user_message_without_text() {
        let (root, dir) = rig();
        journal(
            &dir,
            "chat.jsonl",
            header(ID),
            &[
                json!({"type":"message","id":"u1","parentId":null,"message":{"role":"user","content":[{"type":"image"}]}}),
                json!({"type":"message","id":"u2","parentId":"u1","message":{"role":"user","content":"Do not use this message"}}),
            ],
        );
        let reply = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            10,
        ))
        .unwrap();
        assert_eq!(reply["sessions"][0]["title"], "");
    }

    #[test]
    fn import_list_pi_reports_the_first_unknown_entry_before_parent_errors() {
        let (root, dir) = rig();
        let cycle = json!({"type":"message","id":"cycle","parentId":"cycle"});
        let cases = [
            (vec![cycle.clone()], "invalid_journal", Some("cycle")),
            (
                vec![json!({"type":"message","id":"orphan","parentId":"lost"})],
                "invalid_journal",
                Some("orphan"),
            ),
            (
                vec![
                    cycle.clone(),
                    json!({"type":"future","id":"first","parentId":"cycle"}),
                    header("another"),
                ],
                "unknown_entry",
                Some("first"),
            ),
            (vec![header("another")], "unknown_entry", Some("another")),
            (
                vec![cycle, json!(["not", "an", "object"])],
                "unknown_entry",
                None,
            ),
            (
                vec![json!({"id":"missing-type"})],
                "unknown_entry",
                Some("missing-type"),
            ),
        ];
        for (entries, code, id) in cases {
            journal(&dir, "chat.jsonl", header(ID), &entries);
            let reply = serde_json::to_value(list(
                crate::runner_assembly::test_move_hosts(),
                root.path(),
                None,
                10,
            ))
            .unwrap();
            let row = &reply["sessions"][0];
            assert_eq!(row["supported"], false);
            assert_eq!(row["unsupported"], json!({"code":code,"entry":id}));
            assert_eq!(row["updated_at_ms"], CREATED_MS);
        }
        journal(&dir, "chat.jsonl", header("not-a-uuid"), &[]);
        let reply = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            10,
        ))
        .unwrap();
        assert_eq!(
            reply["sessions"][0]["unsupported"],
            json!({"code":"invalid_journal","entry":null})
        );
        let mut old = header("not-a-uuid");
        old["version"] = json!(2);
        journal(&dir, "chat.jsonl", old, &[json!(true)]);
        let reply = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            10,
        ))
        .unwrap();
        assert_eq!(
            reply["sessions"][0]["unsupported"],
            json!({"code":"unproven_version","entry":null})
        );
    }

    #[test]
    fn import_list_pi_deduplicates_before_paging_and_scans_only_returned_journals() {
        const NEXT: &str = "00000000-0000-4000-8000-000000000002";
        let (root, dir) = rig();
        let mut old = header(ID);
        old["cwd"] = json!("/older-file");
        let older = journal(
            &dir,
            "old.jsonl",
            old,
            &[json!({"type":"custom","id":"sort-ahead","timestamp":"2026-12-08T10:00:10Z"})],
        );
        let mut new = header(ID);
        new["cwd"] = json!("/newer-file");
        let newer = journal(
            &dir,
            "new.jsonl",
            new,
            &[json!({"type":"session_info","id":"name","parentId":null,"name":"Newest file"})],
        );
        for (path, seconds) in [(older, 1000), (newer, 1001)] {
            File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(seconds))
                .unwrap();
        }
        let next_path = journal(&dir, "next.jsonl", header(NEXT), &[]);
        let _truncate = TruncateAfterHeader::arm(next_path.clone());
        let first = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            1,
        ))
        .unwrap();
        assert_eq!(first["sessions"][0]["session"], ID);
        assert_eq!(first["sessions"][0]["folder"], "/newer-file");
        assert_eq!(first["sessions"][0]["title"], "Newest file");
        assert_eq!(first["sessions"][0]["updated_at_ms"], CREATED_MS);
        assert_eq!(
            first["sessions"][0]["unsupported"],
            json!({"code":"duplicate_session","entry":null})
        );
        assert_ne!(
            next_path.metadata().unwrap().len(),
            0,
            "off-page journal scanned"
        );

        let (time, id): (u64, String) = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(first["next"].as_str().unwrap())
                .unwrap(),
        )
        .unwrap();
        let second = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            Some((time, &id)),
            1,
        ))
        .unwrap();
        assert_eq!(second["sessions"][0]["session"], NEXT);
        assert_eq!(second["sessions"][0]["supported"], false);
        assert_eq!(
            second["sessions"][0]["unsupported"],
            json!({"code":"unreadable","entry":null})
        );
        assert_eq!(second["next"], Value::Null);
        assert_eq!(
            next_path.metadata().unwrap().len(),
            0,
            "test hook did not fire"
        );
    }

    #[test]
    fn import_list_pi_reads_an_unterminated_tail_across_blocks() {
        let (root, dir) = rig();
        let custom = json!({"type":"custom", "id":"large", "parentId":null,
            "timestamp":"2026-12-08T10:00:02Z", "data":"x".repeat(16_384)});
        let path = dir.join("chat.jsonl");
        fs::write(&path, format!("{}\n{}", header(ID), custom)).unwrap();
        let reply = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            10,
        ))
        .unwrap();
        assert_eq!(reply["sessions"][0]["updated_at_ms"], CREATED_MS + 2000);
        assert_eq!(reply["sessions"][0]["supported"], true);
        fs::write(&path, format!("{}\n{}\n\n", header(ID), custom)).unwrap();
        let reply = serde_json::to_value(list(
            crate::runner_assembly::test_move_hosts(),
            root.path(),
            None,
            10,
        ))
        .unwrap();
        assert_eq!(reply["sessions"][0]["updated_at_ms"], CREATED_MS);
        assert_eq!(
            reply["sessions"][0]["unsupported"],
            json!({"code":"unknown_entry","entry":null})
        );
    }
}
