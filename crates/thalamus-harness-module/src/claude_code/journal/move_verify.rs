//! One-shot verification of a sealed file. The host's read index is unnecessary:
//! the receiver needs only complete lines and the resolved digest of one entry.

use super::{
    as_blocks, canonical, hash_of_mid, hex, host_parts, marker, message_hash, reasoning_alone,
    unhex, Hash, Priming,
};
use crate::{agent_data::bounded, private_fs};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs::File, io::BufReader, path::Path};

type Error = Box<dyn std::error::Error + Send + Sync>;

pub(crate) fn verify(file: File, folder: &Path, newest: Option<&str>) -> Result<bool, Error> {
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut index = newest.map(|id| Index::open(folder, id)).transpose()?;
    let mut line = Vec::new();
    while bounded::line_with_limit(&mut reader, &mut line, super::file::LINE_LIMIT)? != 0 {
        if !line.ends_with(b"\n") {
            return Err("Claude Code's journal ends in an incomplete record".into());
        }
        if let Some(index) = &mut index {
            // The host ignores unrecognized or undecodable complete records too.
            if let Ok(row) = serde_json::from_slice::<Value>(&line) {
                index.record(&row)?;
            }
        }
    }
    index.map_or(Ok(true), |index| index.found())
}

struct Index<'a> {
    db: Connection,
    _dir: private_fs::TempDir,
    newest: &'a str,
    wanted_hash: Option<Hash>,
    hash: Option<Hash>,
    priming: Priming,
    run: Option<Run>,
    /// The user rows since the newest answer, kept open across request records, as the
    /// host's reader keeps them (`Journal::carried`): Claude Code sends adjacent user rows
    /// as one message whatever requests fall between them.
    carried: Option<Run>,
    no_visible_output: bool,
}

impl<'a> Index<'a> {
    fn open(folder: &Path, newest: &'a str) -> Result<Self, Error> {
        let dir = private_fs::temp_dir_in(folder, |path, error| {
            tracing::warn!(path = %path.display(), %error, "could not remove Claude move index");
        })?;
        let path = dir.path().join("journal.sqlite");
        drop(private_fs::create_file(&path)?);
        let db = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        cortexkit_store::prepare_sqlite_connection(&db)?;
        db.execute_batch(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
            PRAGMA cache_size=-2048; PRAGMA temp_store=FILE;
            CREATE TABLE body(hash BLOB PRIMARY KEY, valid INTEGER NOT NULL) WITHOUT ROWID;
            CREATE TABLE assistant(mid TEXT PRIMARY KEY, fingerprint BLOB NOT NULL) WITHOUT ROWID;
            CREATE INDEX assistant_fingerprint ON assistant(fingerprint);
            CREATE TABLE tool(id TEXT, mid TEXT, PRIMARY KEY(id, mid)) WITHOUT ROWID;
            CREATE TABLE request(seq INTEGER PRIMARY KEY, id TEXT, base INTEGER, keep INTEGER, len INTEGER);
            CREATE INDEX request_id ON request(id,seq DESC);
            CREATE TABLE tail(seq INTEGER, at INTEGER, hash BLOB, PRIMARY KEY(seq, at)) WITHOUT ROWID;
            CREATE TABLE tool_suffix(ord INTEGER PRIMARY KEY, blocks TEXT NOT NULL);
            BEGIN;",
        )?;
        Ok(Self {
            db,
            _dir: dir,
            newest,
            wanted_hash: hash_of_mid(newest),
            hash: hash_of_mid(newest),
            priming: Priming::Off,
            run: None,
            carried: None,
            no_visible_output: false,
        })
    }

    fn found(self) -> Result<bool, Error> {
        let Some(hash) = self.hash else {
            return Ok(false);
        };
        match self
            .db
            .query_row("SELECT valid FROM body WHERE hash=?1", [&hash[..]], |r| {
                r.get(0)
            })
            .optional()?
        {
            Some(true) => Ok(true),
            None => Ok(false),
            Some(false) => {
                Err(format!("message {} reads back with another hash", hex(&hash)).into())
            }
        }
    }

    fn body(&self, hash: Hash, valid: bool) -> rusqlite::Result<()> {
        if self.wanted_hash.is_some_and(|wanted| wanted != hash) {
            return Ok(());
        }
        // A later duplicate does not replace the first source of a message.
        self.db
            .prepare_cached("INSERT OR IGNORE INTO body VALUES(?1,?2)")?
            .execute(params![&hash[..], valid])?;
        Ok(())
    }

    fn record(&mut self, row: &Value) -> Result<(), Error> {
        match row["type"].as_str() {
            Some("system") if row["subtype"] == "compact_boundary" => {
                self.priming = Priming::Start;
                self.run = None;
                self.carried = None;
                self.clear_tool_suffix()?;
            }
            Some("api-request") => {
                if let Some(run) = self.run.take().filter(|run| run.role == "user") {
                    self.carried.get_or_insert(run);
                }
                if let Some(wanted) = self.wanted_hash {
                    // This is the one synthesized body not directly named by a blob
                    // or by the canonical digest of a run of conversation rows.
                    if !self.has_body(&wanted)? {
                        if let Some(hash) = self.request_tail(row)? {
                            if self.no_visible_output && hash == wanted {
                                self.index_no_visible_output(wanted)?;
                            }
                        }
                    }
                }
            }
            Some("api-request-blob") => self.blob(row)?,
            Some("user" | "assistant") => self.conversation(row)?,
            _ => {}
        }
        Ok(())
    }

    fn blob(&mut self, row: &Value) -> Result<(), Error> {
        let Some((declared, hash)) = row["hash"]
            .as_str()
            .and_then(|text| unhex(text).map(|hash| (text, hash)))
        else {
            return Ok(());
        };
        let message = &row["message"];
        if self.wanted_hash.is_none_or(|wanted| wanted == hash) {
            self.body(
                hash,
                declared == hex(&hash) && message_hash(message) == declared,
            )?;
        }
        let blocks = as_blocks(&message["content"]);
        match message["role"].as_str() {
            Some("user") => {
                if let Some((_, skip)) = marker::split(&blocks) {
                    let trimmed = json!({"role": "user", "content": &blocks[skip..]});
                    self.body(
                        unhex(&message_hash(&trimmed)).expect("computed hash"),
                        declared == hex(&hash),
                    )?;
                }
            }
            Some("assistant")
                if self.newest.starts_with("msg_")
                    && self.blob_assistant(&blocks)?.as_deref() == Some(self.newest) =>
            {
                self.hash = Some(hash);
            }
            _ => {}
        }
        Ok(())
    }

    fn blob_assistant(&self, blocks: &[Value]) -> Result<Option<String>, Error> {
        if blocks.iter().any(|block| block["type"] == "tool_use") {
            let mut query = self
                .db
                .prepare_cached("SELECT mid FROM tool WHERE id=?1 LIMIT 2")?;
            let mut mid = None;
            for id in blocks
                .iter()
                .filter(|block| block["type"] == "tool_use")
                .filter_map(|block| block["id"].as_str())
            {
                let mut candidates = query.query([id])?;
                while let Some(row) = candidates.next()? {
                    let found: String = row.get(0)?;
                    if mid.as_ref().is_some_and(|mid| mid != &found) {
                        return Ok(None);
                    }
                    mid = Some(found);
                }
            }
            Ok(mid)
        } else {
            let fingerprint: Hash = Sha256::digest(serde_json::to_vec(blocks)?).into();
            let mut query = self
                .db
                .prepare_cached("SELECT mid FROM assistant WHERE fingerprint=?1 LIMIT 2")?;
            let mut candidates = query.query([&fingerprint[..]])?;
            let first = candidates
                .next()?
                .map(|row| row.get::<_, String>(0))
                .transpose()?;
            Ok(if candidates.next()?.is_none() {
                first
            } else {
                None
            })
        }
    }

    fn conversation(&mut self, row: &Value) -> Result<(), Error> {
        let message = &row["message"];
        let (Some(role), false) = (message["role"].as_str(), message["content"].is_null()) else {
            self.run = None;
            self.carried = None;
            self.priming = Priming::Off;
            return Ok(());
        };
        let id = message["id"].as_str();
        let continues = |previous_role: &str, previous_id: Option<&str>| {
            previous_role == role && (role == "user" || (id.is_some() && previous_id == id))
        };
        let mut same = self
            .run
            .as_ref()
            .is_some_and(|run| continues(&run.role, run.id.as_deref()));
        if self.priming != Priming::Off {
            let previous = std::mem::replace(
                &mut self.priming,
                Priming::Seen {
                    role: role.to_owned(),
                    message_id: id.map(str::to_owned),
                },
            );
            if match previous {
                Priming::Start => true,
                Priming::Seen { role, message_id } => continues(&role, message_id.as_deref()),
                Priming::Off => false,
            } {
                return Ok(());
            }
            self.priming = Priming::Off;
            same = false;
        }
        if !same {
            self.run = Some(Run::new(role, id));
        }
        let run = self.run.as_mut().expect("a conversation run is open");
        let blocks = as_blocks(&message["content"]);
        run.extend(&blocks);
        let hash = run.hash();
        let fingerprint = run.fingerprint();
        self.body(hash, true)?;
        if role != "user" {
            self.carried = None;
        } else if let Some(carried) = &mut self.carried {
            carried.extend(&blocks);
            let merged = carried.hash();
            self.body(merged, true)?;
        }
        if self.wanted_hash.is_some() {
            self.note_tool_suffix(row, role, &blocks)?;
        }

        if self.newest.starts_with("msg_")
            && role == "assistant"
            && message["model"] != "<synthetic>"
        {
            if let Some(mid) = id.filter(|id| id.starts_with("msg_")) {
                if mid == self.newest {
                    self.hash = Some(hash);
                }
                self.db
                    .prepare_cached(
                        "INSERT INTO assistant VALUES(?1,?2)
                    ON CONFLICT(mid) DO UPDATE SET fingerprint=excluded.fingerprint",
                    )?
                    .execute(params![mid, &fingerprint[..]])?;
                let mut tool = self
                    .db
                    .prepare_cached("INSERT OR IGNORE INTO tool VALUES(?1,?2)")?;
                for id in blocks
                    .iter()
                    .filter(|block| block["type"] == "tool_use")
                    .filter_map(|block| block["id"].as_str())
                {
                    tool.execute([id, mid])?;
                }
            }
        }
        Ok(())
    }

    fn has_body(&self, hash: &Hash) -> rusqlite::Result<bool> {
        self.db
            .prepare_cached("SELECT 1 FROM body WHERE hash=?1")?
            .exists([&hash[..]])
    }

    fn clear_tool_suffix(&mut self) -> rusqlite::Result<()> {
        self.no_visible_output = false;
        self.db
            .prepare_cached("DELETE FROM tool_suffix")?
            .execute([])?;
        Ok(())
    }

    fn note_tool_suffix(&mut self, row: &Value, role: &str, blocks: &[Value]) -> Result<(), Error> {
        if role == "user" {
            if self.no_visible_output {
                self.clear_tool_suffix()?;
            }
            if host_parts::host_row(row) == Some(host_parts::NO_VISIBLE_OUTPUT_CODE) {
                self.no_visible_output = true;
            } else if !blocks.is_empty()
                && blocks.iter().all(|block| block["type"] == "tool_result")
            {
                self.db
                    .prepare_cached("INSERT INTO tool_suffix(blocks) VALUES(?1)")?
                    .execute([serde_json::to_string(blocks)?])?;
            } else {
                self.clear_tool_suffix()?;
            }
        } else if !reasoning_alone(&row["message"]) {
            self.clear_tool_suffix()?;
        }
        Ok(())
    }

    /// Resolve only the newest hash in the delta, following its retained prefix
    /// on disk instead of building the request path in memory.
    fn request_tail(&self, row: &Value) -> Result<Option<Hash>, Error> {
        let Some(id) = row["id"].as_str() else {
            return Ok(None);
        };
        let keep = row["keep"].as_u64().unwrap_or(0);
        let tail = row["tail"].as_array().map_or(&[][..], Vec::as_slice);
        let base = row["base"].as_str().filter(|base| !base.is_empty());
        let parent = self
            .db
            .prepare_cached("SELECT seq,len FROM request WHERE id=?1 ORDER BY seq DESC LIMIT 1")?
            .query_row([base], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?))
            })
            .optional()?;
        let valid = keep <= i64::MAX as u64
            && (keep == 0
                || parent.is_some_and(|(_, len)| len.is_some_and(|len| keep <= len as u64)))
            && tail
                .iter()
                .all(|hash| hash.as_str().and_then(unhex).is_some());
        let len = valid
            .then(|| (keep as i64).checked_add(tail.len() as i64))
            .flatten();
        let parent = parent.map(|(seq, _)| seq);
        let seq: i64 = self
            .db
            .prepare_cached(
                "INSERT INTO request(id,base,keep,len) VALUES(?1,?2,?3,?4) RETURNING seq",
            )?
            .query_row(params![id, parent, keep as i64, len], |r| r.get(0))?;
        let Some(len) = len else { return Ok(None) };
        let mut insert = self
            .db
            .prepare_cached("INSERT OR REPLACE INTO tail VALUES(?1,?2,?3)")?;
        for (i, hash) in tail.iter().enumerate() {
            let hash = hash
                .as_str()
                .and_then(unhex)
                .expect("validated request tail");
            insert.execute(params![seq, keep as i64 + i as i64, &hash[..]])?;
        }
        if !self.no_visible_output || len == 0 {
            return Ok(None);
        }
        let at = len - 1;
        let mut seq = seq;
        let mut lookup = self
            .db
            .prepare_cached("SELECT base,keep FROM request WHERE seq=?1")?;
        loop {
            let (base, keep): (Option<i64>, i64) =
                lookup.query_row([seq], |r| Ok((r.get(0)?, r.get(1)?)))?;
            if at >= keep {
                let bytes: Vec<u8> = self
                    .db
                    .prepare_cached("SELECT hash FROM tail WHERE seq=?1 AND at=?2")?
                    .query_row(params![seq, at], |r| r.get(0))?;
                return Ok(Some(
                    bytes.try_into().expect("only SHA-256 digests are indexed"),
                ));
            }
            let Some(parent) = base.filter(|&parent| parent < seq) else {
                return Ok(None);
            };
            seq = parent;
        }
    }

    fn index_no_visible_output(&self, hash: Hash) -> Result<(), Error> {
        let mut candidates = self
            .db
            .prepare_cached("SELECT ord FROM tool_suffix ORDER BY ord DESC")?;
        let mut candidates = candidates.query([])?;
        let mut suffix = self
            .db
            .prepare_cached("SELECT blocks FROM tool_suffix WHERE ord>=?1 ORDER BY ord")?;
        while let Some(row) = candidates.next()? {
            let mut rows = suffix.query([row.get::<_, i64>(0)?])?;
            let mut run = Run::new("user", None);
            while let Some(row) = rows.next()? {
                run.extend(&serde_json::from_str::<Vec<Value>>(
                    row.get_ref(0)?.as_str()?,
                )?);
            }
            run.extend(&as_blocks(&json!(host_parts::NO_VISIBLE_OUTPUT)));
            if run.hash() == hash {
                self.body(hash, true)?;
                break;
            }
        }
        Ok(())
    }
}

struct Run {
    role: String,
    id: Option<String>,
    digest: Sha256,
    visible: Sha256,
    any: bool,
    any_visible: bool,
}

impl Run {
    fn new(role: &str, id: Option<&str>) -> Self {
        Self {
            role: role.into(),
            id: id.map(str::to_owned),
            digest: Sha256::new_with_prefix(b"{\"content\":["),
            visible: Sha256::new_with_prefix(b"["),
            any: false,
            any_visible: false,
        }
    }

    fn extend(&mut self, blocks: &[Value]) {
        for block in blocks {
            if !matches!(
                block["type"].as_str(),
                Some("thinking" | "redacted_thinking")
            ) {
                if std::mem::replace(&mut self.any_visible, true) {
                    self.visible.update(b",");
                }
                self.visible.update(block.to_string().as_bytes());
            }
            if std::mem::replace(&mut self.any, true) {
                self.digest.update(b",");
            }
            self.digest.update(canonical(block, true).as_bytes());
        }
    }

    fn hash(&self) -> Hash {
        let mut digest = self.digest.clone();
        digest.update(b"],\"role\":");
        digest.update(json!(self.role).to_string().as_bytes());
        digest.update(b"}");
        digest.finalize().into()
    }

    fn fingerprint(&self) -> Hash {
        self.visible.clone().chain_update(b"]").finalize().into()
    }
}

#[cfg(test)]
mod tests {
    use super::super::Journal;
    use super::*;
    use std::io::Write;

    fn write_rows(dir: &Path, rows: &[Value]) -> std::path::PathBuf {
        let path = dir.join("session.jsonl");
        let mut file = File::create(&path).unwrap();
        for row in rows {
            writeln!(file, "{row}").unwrap();
        }
        path
    }

    #[cfg(unix)]
    #[test]
    fn the_claude_move_index_accepts_a_resolved_data_root_but_refuses_a_staging_link() {
        use std::{fs, os::unix::fs::symlink};

        let temp = crate::tests::module_data_dir();
        let volume = temp.path().join("volume");
        let actual = volume.join("module");
        fs::create_dir_all(&actual).unwrap();
        let alias = temp.path().join("alias");
        symlink(&volume, &alias).unwrap();
        let (_store, _ledger, root) =
            crate::wire::open_ledger(&crate::tests::ack(&alias.join("module/store.db"))).unwrap();
        let message = json!({"role":"user","content":"hello"});
        let mid = message_hash(&message);
        let path = write_rows(
            &root,
            &[json!({"type":"api-request-blob","hash":mid,"message":message})],
        );
        let staging = root.join("agent-move-staging");
        fs::create_dir(&staging).unwrap();
        assert!(verify(File::open(&path).unwrap(), &staging, Some(&mid)).unwrap());

        let outside = temp.path().join("outside");
        fs::create_dir(&outside).unwrap();
        fs::remove_dir(&staging).unwrap();
        symlink(&outside, &staging).unwrap();
        let error = verify(File::open(&path).unwrap(), &staging, Some(&mid)).unwrap_err();
        assert!(
            error.to_string().contains("is not a real directory"),
            "{error}"
        );
        assert_eq!(fs::read_dir(outside).unwrap().count(), 0);
    }

    #[test]
    fn move_verification_reconstructs_the_host_prompt_after_a_reasoning_only_row() {
        let dir = crate::tests::module_data_dir();
        let tool = json!({"type":"tool_result","tool_use_id":"toolu_fixture","content":"done"});
        let note = host_parts::NO_VISIBLE_OUTPUT;
        let mid =
            message_hash(&json!({"role":"user","content":[tool,{"type":"text","text":note}]}));
        let path = write_rows(
            dir.path(),
            &[
                json!({"type":"api-request","id":"base","tail":[mid]}),
                json!({"type":"user","message":{"role":"user","content":[tool]}}),
                json!({"type":"assistant","message":{"role":"assistant","id":"msg_reasoning","content":[{"type":"thinking","thinking":"plan"}]}}),
                json!({"type":"user","isMeta":true,"message":{"role":"user","content":note}}),
                json!({"type":"api-request","id":"next","base":"base","keep":1,"tail":[]}),
            ],
        );
        let mut host = Journal::new(&path);
        host.refresh().unwrap();
        assert!(host.bodies(&[&mid]).unwrap().contains_key(&mid));
        assert!(verify(File::open(&path).unwrap(), dir.path(), Some(&mid)).unwrap());
    }

    #[test]
    fn move_verification_refuses_a_selected_blob_with_a_wrong_hash() {
        let dir = crate::tests::module_data_dir();
        let path = write_rows(
            dir.path(),
            &[
                json!({"type":"assistant","message":{"role":"assistant","id":"msg_fixture","content":"answer"}}),
                json!({"type":"api-request-blob","hash":"a".repeat(64),"message":{"role":"assistant","content":"answer"}}),
            ],
        );
        let mut host = Journal::new(&path);
        host.refresh().unwrap();
        assert!(host.bodies(&["msg_fixture"]).is_err());
        let error =
            verify(File::open(&path).unwrap(), dir.path(), Some("msg_fixture")).unwrap_err();
        assert!(error.to_string().contains("reads back with another hash"));
    }
}
