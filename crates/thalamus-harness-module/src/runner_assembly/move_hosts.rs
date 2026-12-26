use crate::{
    claude_code::{self, journal, process},
    management::OpenModel,
    neutral::mapping::MessageRanges,
    opencode2::{self, Opencode2Host},
    runner::{
        host::{Host, ModelsUnknown, OPENCODE2},
        move_hosts::{
            BeforeImport, ClaudeJournalFormat, Conversion, MoveHosts, NotConverted, OpenCodeMove,
            ScenarioCopy,
        },
        store::harness_content::ContentLocator,
        Refusal,
    },
};
use serde_json::Value;
use std::{
    any::Any,
    collections::BTreeMap,
    fs::File,
    path::{Path, PathBuf},
    sync::Arc,
};
use thalamus_harness_opencode::v2::Client;
use uuid::Uuid;

pub(super) struct Adapters {
    opencode2: Option<Arc<Opencode2Host>>,
    antigravity: Option<Arc<crate::antigravity::host::AntigravityHost>>,
    pi: Option<Arc<crate::pi_head::PiHeadHost>>,
}

impl Adapters {
    #[cfg(test)]
    pub(super) const fn without_opencode2() -> Self {
        Self {
            opencode2: None,
            antigravity: None,
            pi: None,
        }
    }

    pub(super) fn from_hosts(hosts: &BTreeMap<String, Arc<dyn Host>>) -> Self {
        let opencode2 = hosts.get(OPENCODE2).and_then(|host| {
            let host: Arc<dyn Any + Send + Sync> = host.clone();
            host.downcast().ok()
        });
        let antigravity = hosts
            .get(crate::runner::host::ANTIGRAVITY)
            .and_then(|host| {
                let host: Arc<dyn Any + Send + Sync> = host.clone();
                host.downcast().ok()
            });
        let pi = hosts.get(crate::runner::host::PI).and_then(|host| {
            let host: Arc<dyn Any + Send + Sync> = host.clone();
            host.downcast().ok()
        });
        Self {
            opencode2,
            antigravity,
            pi,
        }
    }

    fn opencode2(&self) -> &Opencode2Host {
        self.opencode2
            .as_deref()
            .expect("caller checked OpenCode availability")
    }
}

#[async_trait::async_trait]
impl MoveHosts for Adapters {
    fn has_antigravity(&self) -> bool {
        self.antigravity.is_some()
    }

    fn antigravity_limits(&self, model: &OpenModel) -> Option<(u64, u64)> {
        self.antigravity.as_ref()?.move_limits(model)
    }

    async fn publish_antigravity(
        &self,
        id: Uuid,
        model: &OpenModel,
        steps: File,
    ) -> Result<(), Refusal> {
        let host = self
            .antigravity
            .as_ref()
            .ok_or_else(|| unavailable("the Antigravity host is not enabled"))?;
        host.publish_moved(id, model, steps)
            .await
            .map_err(|why| unavailable(format!("Antigravity could not take the moved chat: {why}")))
    }

    async fn abort_antigravity(&self, id: Uuid) -> Result<(), Refusal> {
        match &self.antigravity {
            Some(host) => host.abort_moved(id).await.map_err(unavailable),
            None => Ok(()),
        }
    }

    fn pi_limits(&self, model: &OpenModel) -> Result<Option<(u64, u64)>, ModelsUnknown> {
        self.pi
            .as_ref()
            .ok_or(ModelsUnknown::Unavailable)?
            .catalog_limits(model)
    }

    #[cfg(any(unix, windows))]
    async fn settle_pi(&self, data: &Path, reference: &str) -> Result<(), Refusal> {
        let Some(supervisor) = self.pi.as_ref().and_then(|pi| pi.session_supervisor()) else {
            return Ok(());
        };
        let paths = crate::pi_hosted::sessions::plan_paths(data, reference).map_err(unavailable)?;
        supervisor
            .settle_unstarted(&paths)
            .await
            .map_err(unavailable)
    }

    #[cfg(any(unix, windows))]
    fn forget_pi(&self, data: &Path, reference: &str) -> Result<(), String> {
        let Some(supervisor) = self.pi.as_ref().and_then(|pi| pi.session_supervisor()) else {
            return Ok(());
        };
        let paths = crate::pi_hosted::sessions::plan_paths(data, reference)
            .map_err(|error| error.to_string())?;
        supervisor.forget_unstarted(&paths)
    }

    fn has_opencode2(&self) -> bool {
        self.opencode2.is_some()
    }

    async fn opencode_limits(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<(u64, u64)>, ModelsUnknown> {
        self.opencode2().listed_limits(model, directory).await
    }

    async fn import_opencode(
        &self,
        file: File,
        target: &OpenCodeMove<'_>,
        before_send: BeforeImport<'_>,
    ) -> Result<(), Refusal> {
        let client = self.opencode2().client().await.map_err(unavailable)?;
        let native = &target.native;
        if let Some(info) = client.session(native).await.map_err(unavailable)? {
            // The import HTTP call may have succeeded before the runner recorded the result.
            // Do not retry it over an existing session.
            if !target.import_may_have_reached_host || !owns(&client, target, &info).await? {
                return Err(occupied());
            }
            return check_tail(&client, target).await;
        }
        let len = file.metadata().map_err(unavailable)?.len();
        before_send()?;
        let info = client
            .session_import_file(file, len)
            .await
            .map_err(unavailable)?;
        if !owns(&client, target, &info).await? {
            return Err(unavailable(
                "OpenCode 2 did not publish the translated session",
            ));
        }
        check_tail(&client, target).await
    }

    async fn abort_opencode(&self, target: &OpenCodeMove<'_>) -> Result<(), Refusal> {
        let client = self.opencode2().client().await.map_err(unavailable)?;
        let native = &target.native;
        if let Some(info) = client.session(native).await.map_err(unavailable)? {
            if owns(&client, target, &info).await? {
                client.remove(native).await.map_err(unavailable)?;
            }
        }
        Ok(())
    }

    fn hydrate_opencode(&self, message: &str, parts: &[String]) -> Result<String, crate::Error> {
        opencode2::split_parts::hydrate(message, parts)
    }

    async fn opencode_session(&self, native: &str) -> Result<Option<Value>, Refusal> {
        if !self.has_opencode2() {
            return Err(import_unavailable("OpenCode 2 is not configured"));
        }
        let client = self
            .opencode2()
            .client()
            .await
            .map_err(import_unavailable)?;
        client.session(native).await.map_err(import_unavailable)
    }

    async fn import_destination_has_rows(&self, native: &str) -> Result<bool, Refusal> {
        let host = self
            .opencode2
            .as_ref()
            .ok_or_else(|| import_unavailable("OpenCode 2 is not configured"))?;
        // The server opens and, if necessary, upgrades its store before it can answer.
        host.client().await.map_err(import_unavailable)?;
        let database = opencode2::stored_media::database(&host.server_key());
        let native = native.to_owned();
        tokio::task::spawn_blocking(move || opencode_import_rows(&database, &native))
            .await
            .map_err(import_unavailable)?
            .map_err(import_unavailable)
    }

    async fn delete_import_destination(&self, native: &str) -> Result<(), Refusal> {
        let host = self
            .opencode2
            .as_ref()
            .ok_or_else(|| import_unavailable("OpenCode 2 is not configured"))?;
        let client = host.client().await.map_err(import_unavailable)?;
        if client
            .session(native)
            .await
            .map_err(import_unavailable)?
            .is_some()
        {
            client.remove(native).await.map_err(import_unavailable)?;
        }
        if self.import_destination_has_rows(native).await? {
            return Err(import_unavailable(
                "the imported OpenCode 2 session still has stored rows",
            ));
        }
        Ok(())
    }

    async fn install_opencode(&self, body: File, bytes: u64) -> Result<Value, Refusal> {
        if !self.has_opencode2() {
            return Err(import_unavailable("OpenCode 2 is not configured"));
        }
        let client = self
            .opencode2()
            .client()
            .await
            .map_err(import_unavailable)?;
        client
            .session_import_file(body, bytes)
            .await
            .map_err(import_unavailable)
    }

    fn verify_opencode_messages(
        &self,
        native: &str,
        expected: &MessageRanges,
    ) -> Result<(), Refusal> {
        let host = self
            .opencode2
            .as_ref()
            .ok_or_else(|| import_unavailable("OpenCode 2 is not configured"))?;
        let database = opencode2::stored_media::database(&host.server_key());
        if !matches_imported_messages(&database, native, expected).map_err(import_unavailable)? {
            return Err(import_unavailable(
                "installed OpenCode 2 messages do not match the prepared session",
            ));
        }
        Ok(())
    }

    async fn convert_opencode(&self, conversion: Conversion) -> Result<PathBuf, NotConverted> {
        match &self.opencode2 {
            Some(host) => host.convert(conversion).await,
            None => Err(NotConverted::Refused(import_unavailable(
                "OpenCode 2 is not configured",
            ))),
        }
    }

    fn import_pi_path(&self, data: &Path, reference: &str) -> std::io::Result<PathBuf> {
        #[cfg(any(unix, windows))]
        return crate::pi_hosted::sessions::plan_paths(data, reference)
            .map(|paths| paths.session_file);
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (data, reference);
            Err(std::io::ErrorKind::Unsupported.into())
        }
    }

    fn import_pi_host_paths(
        &self,
        data: &Path,
        reference: &str,
    ) -> std::io::Result<crate::runner::host::PrivateHostPaths> {
        #[cfg(any(unix, windows))]
        return crate::pi_hosted::sessions::plan_paths(data, reference).map(|paths| {
            crate::runner::host::PrivateHostPaths {
                holder_id: paths.host_id,
                session_dir: paths
                    .session_file
                    .parent()
                    .expect("Pi journal directory")
                    .to_owned(),
            }
        });
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (data, reference);
            Err(std::io::ErrorKind::Unsupported.into())
        }
    }

    fn import_pi_rows(&self, path: &Path, native: &str) -> std::io::Result<Vec<Value>> {
        use thalamus_harness_pi::content::Error;
        thalamus_harness_pi::content::Journal::new(path, native)
            .path()
            .map(|rows| rows.into_iter().map(|row| row.entry).collect())
            .map_err(|error| match error {
                Error::Io(error) => error,
                error => std::io::Error::new(std::io::ErrorKind::InvalidData, error),
            })
    }

    fn pi_header(&self, path: &Path) -> std::io::Result<Option<Value>> {
        thalamus_harness_pi::session_file::try_read_header_from(std::fs::File::open(path)?)
    }

    async fn copy_opencode_scenario(
        &self,
        source: Option<&ContentLocator>,
        native: &str,
    ) -> Result<ScenarioCopy, (&'static str, String)> {
        let server = self
            .opencode2()
            .server_for_content(source)
            .map_err(|error| ("unavailable", error.to_string()))?;
        let (id, messages, through) = server.copy_scenario(native).await?;
        let content = server.scenario_copy_locator(&id);
        Ok(ScenarioCopy {
            id,
            messages,
            through,
            content,
        })
    }

    fn opencode_default_agent(&self) -> &'static str {
        opencode2::DEFAULT_AGENT
    }

    fn claude_limits(&self, model: &OpenModel) -> Option<(u64, u64)> {
        claude_code::host::model_limits(model)
    }

    fn claude_session_file(&self, folder: &Path, project: &Path, session: Uuid) -> PathBuf {
        process::session_file(folder, project, session)
    }

    fn claude_journal_format(&self) -> ClaudeJournalFormat {
        ClaudeJournalFormat {
            version: process::PINNED_VERSION,
            line_limit: journal::LINE_LIMIT,
            move_in_request_source: journal::MOVE_IN_REQUEST_SOURCE,
        }
    }

    fn claude_message_hash(&self, message: &Value) -> String {
        journal::message_hash(message)
    }

    fn claude_transcript_message(
        &self,
        mid: &str,
        role: &str,
        message: &Value,
        created: Option<u64>,
    ) -> Value {
        journal::transcript_message(mid, role, message, created)
    }

    fn claude_marker_text(&self, id: &str, checkpoint: u64) -> String {
        journal::marker::text(id, checkpoint)
    }

    fn claude_boundary_rows(&self, marker: String) -> [String; 4] {
        let command = journal::marker::command_record(&marker);
        [
            marker,
            journal::marker::CAVEAT.into(),
            command,
            journal::marker::COMPACTED.into(),
        ]
    }

    fn claude_model_tool_name<'a>(&self, name: &'a str) -> Option<&'a str> {
        claude_code::tool_names::model_name(name)
    }

    fn claude_has_model_reply(&self, path: &Path) -> Result<bool, String> {
        let mut journal = journal::Journal::new(path);
        journal.refresh().map_err(|error| error.to_string())?;
        Ok(journal.has_model_reply())
    }
}

fn occupied() -> Refusal {
    Refusal::new(
        "harness_move_destination_not_fresh",
        "the OpenCode 2 destination id already belongs to another session",
        None,
    )
}

fn unavailable(error: impl std::fmt::Display) -> Refusal {
    Refusal::new("unavailable", &error.to_string(), None)
}

fn import_unavailable(error: impl std::fmt::Display) -> Refusal {
    Refusal::new("host_unavailable", &error.to_string(), None)
}

fn opencode_import_rows(database: &Path, native: &str) -> crate::host_db::Result<bool> {
    crate::host_db::open_readonly(database)?.read(|conn| {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM session_v2 WHERE id=?1
                           UNION ALL SELECT 1 FROM session_message WHERE session_id=?1
                           UNION ALL SELECT 1 FROM session_part WHERE session_id=?1)",
            [native],
            |row| row.get(0),
        )?)
    })
}

#[test]
fn opencode_import_rows_find_orphaned_messages_and_parts() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("opencode.db");
    let writer = rusqlite::Connection::open(&database).unwrap();
    writer
        .execute_batch("CREATE TABLE session_v2(id TEXT PRIMARY KEY);")
        .unwrap();
    writer
        .execute_batch(opencode2::stored_media::TEST_SCHEMA)
        .unwrap();
    writer.execute_batch(
        "INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
             VALUES ('msg_stays','ses_message','user',1,1,1,'{}');
         INSERT INTO session_part (message_id, session_id, ordinal, type, time_created, time_updated, data)
             VALUES ('msg_child','ses_part',0,'text',1,1,'{}');",
    ).unwrap();
    assert!(opencode_import_rows(&database, "ses_message").unwrap());
    assert!(opencode_import_rows(&database, "ses_part").unwrap());
    assert!(!opencode_import_rows(&database, "ses_empty").unwrap());
}

fn matches_imported_messages(
    database: &Path,
    native: &str,
    expected: &MessageRanges,
) -> crate::host_db::Result<bool> {
    const PAGE: i64 = 128;
    crate::host_db::open_readonly(database)?.read(|conn| {
        // All pages must agree with the same snapshot, including an empty session.
        let tx = conn.unchecked_transaction()?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM session_v2 WHERE id=?1 AND parent_id IS NULL)",
            [native],
            |row| row.get(0),
        )?;
        if !exists {
            return Ok(false);
        }
        // Background shell rows are the only ones whose entry membership isn't in `type`.
        // Read just that flag, and only for shell rows, not their payloads or parts.
        let mut query = tx.prepare(
            "SELECT seq, id, type, CASE WHEN type='shell'
                THEN json_type(data, '$.metadata.background') IS 'true' ELSE 0 END
             FROM session_message INDEXED BY session_message_session_seq_idx
             WHERE session_id=?1 AND seq>=?2 ORDER BY seq LIMIT ?3",
        )?;
        let mut expected = expected.iter().map(|(mid, _)| mid.as_str());
        let mut from = i64::MIN;
        loop {
            let mut rows = query.query(rusqlite::params![native, from, PAGE])?;
            let mut count = 0;
            while let Some(row) = rows.next()? {
                let seq: i64 = row.get(0)?;
                let kind = row.get_ref(2)?.as_str()?;
                let background: bool = row.get(3)?;
                // Match the model roles in the runner's OpenCode entry codec.
                if matches!(
                    kind,
                    "assistant"
                        | "system"
                        | "user"
                        | "synthetic"
                        | "skill"
                        | "shell"
                        | "location-switched"
                        | "model-switched"
                ) && !background
                {
                    let mid = row.get_ref(1)?.as_str()?;
                    if expected.next() != Some(mid) {
                        return Ok(false);
                    }
                }
                count += 1;
                let Some(next) = seq.checked_add(1) else {
                    return Ok(expected.next().is_none());
                };
                from = next;
            }
            if count < PAGE {
                return Ok(expected.next().is_none());
            }
        }
    })
}

async fn check_tail(client: &Client, target: &OpenCodeMove<'_>) -> Result<(), Refusal> {
    if client
        .message(&target.native, target.tail)
        .await
        .map_err(unavailable)?
        .is_none_or(|row| row["id"] != target.tail)
    {
        return Err(unavailable("the imported OpenCode 2 session does not hold the recorded tail; abort is still available"));
    }
    Ok(())
}

/// Whether `row` is the newest message `target` moved, by its id and what it says.
fn is_tail(row: &Value, target: &OpenCodeMove<'_>) -> bool {
    let above = target.tail_numbers.map_or(0, |(low, _)| low - 1);
    row["id"] == target.tail
        && crate::neutral::mapping::map_numbered_rows(
            crate::runner::host::OPENCODE2,
            std::slice::from_ref(row),
            &Default::default(),
            1,
            above,
        )
        .is_ok_and(|(entries, _)| {
            entries
                .first()
                .is_some_and(|entry| Some(&entry.digest) == target.tail_digest)
        })
}

async fn owns(client: &Client, target: &OpenCodeMove<'_>, info: &Value) -> Result<bool, Refusal> {
    let native = &target.native;
    if info["id"] != native.as_str() || info["location"]["directory"] != target.folder {
        return Ok(false);
    }
    let Some(marker) = &target.marker else {
        let newest = client
            .message(native, target.tail)
            .await
            .map_err(unavailable)?;
        return Ok(newest.is_some_and(|row| is_tail(&row, target)));
    };
    let Some(row) = client.message(native, marker).await.map_err(unavailable)? else {
        return Ok(false);
    };
    let checkpoint = &row["metadata"]["cortexkit_checkpoint"];
    Ok(row["id"] == marker.as_str()
        && row["type"] == "compaction"
        && row["status"] == "completed"
        && checkpoint["session"] == native.as_str()
        && checkpoint["through"] == target.cut
        && checkpoint["checkpoint"] == target.checkpoint)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn import_install_opencode_matches_only_ordered_model_ids_across_pages() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("opencode.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE session_v2(id TEXT PRIMARY KEY, parent_id TEXT);
             INSERT INTO session_v2(id) VALUES ('target'), ('other'), ('empty');",
        )
        .unwrap();
        conn.execute_batch(opencode2::stored_media::TEST_SCHEMA)
            .unwrap();
        let insert = |session, id: &str, kind, seq, data| {
            conn.execute(
                "INSERT INTO session_message(session_id,id,type,seq,data,time_created,time_updated)
                 VALUES (?1,?2,?3,?4,?5,0,0)",
                rusqlite::params![session, id, kind, seq, data],
            )
            .unwrap();
        };
        // Non-shell data is never inspected, even for model-role rows.
        for seq in 0..127 {
            insert("target", &format!("idle-{seq}"), "idle", seq, "not decoded");
        }
        insert("other", "other-user", "user", 127, "not decoded");
        insert("target", "u", "user", 127, "not decoded");
        insert("target", "c", "compaction", 128, "not decoded");
        insert(
            "target",
            "background",
            "shell",
            130,
            r#"{"metadata":{"background":true}}"#,
        );
        insert(
            "target",
            "string",
            "shell",
            131,
            r#"{"metadata":{"background":"true"}}"#,
        );
        insert("target", "missing", "shell", 132, "{}");
        insert(
            "target",
            "null",
            "shell",
            133,
            r#"{"metadata":{"background":null}}"#,
        );
        insert("target", "a", "assistant", 140, "not decoded");
        insert("target", "switch", "agent-switched", 144, "not decoded");
        drop(conn);

        let expected = ["u", "string", "missing", "null", "a"];
        let matches = |session, mids: &[&str]| {
            let ranges = mids.iter().map(|mid| (mid.to_string(), None)).collect();
            matches_imported_messages(&path, session, &ranges).unwrap()
        };
        assert!(matches("target", &expected));
        assert!(!matches("target", &expected[..4]));
        assert!(!matches(
            "target",
            &["u", "string", "missing", "null", "a", "absent"]
        ));
        assert!(!matches("target", &["u", "missing", "string", "null", "a"]));
        assert!(matches("empty", &[]));
        assert!(!matches("absent", &[]));
    }
}
