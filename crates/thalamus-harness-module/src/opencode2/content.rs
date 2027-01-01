use crate::runner::store::harness_content::{ContentLocator, HarnessContent, NumberFillPages};
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};

mod on_disk;
pub(crate) use on_disk::texts as texts_on_disk;
pub(super) use on_disk::{messages as messages_on_disk, page_before};

/// OpenCode 2: messages from its server's database where the stored rows are the message that
/// the runner took in, and otherwise as the server serves them over HTTP, which decodes its
/// tables (rows, parts and stored media) the way its own readers do. Reads over HTTP run on one
/// long-lived runtime over one client per server ([`shared_client`]).
struct Opencode2 {
    session: String,
    server: String,
    pages: Arc<NumberFillPages>,
}

pub(crate) fn reader(
    session: &str,
    server: &str,
    pages: Arc<NumberFillPages>,
) -> Arc<dyn HarnessContent> {
    Arc::new(Opencode2 {
        session: session.to_owned(),
        server: server.to_owned(),
        pages,
    })
}

/// Whether a read would have to contact a server that has not published an endpoint.
pub(crate) fn read_endpoint_unpublished(locator: &ContentLocator) -> bool {
    match locator {
        ContentLocator::Opencode2 { server, .. } => super::server_endpoint(server).is_none(),
        _ => false,
    }
}

/// OpenCode 2.2.3 hands out this cursor shape, but it is not a documented interface.
/// Its id anchors the host's sequence order, not lexical id order. The host lists
/// every row, including rows outside the model's indexed transcript. Only wanted
/// ids are used, in index order and digest-checked; unusable pages fall back by id,
/// so a changed cursor interface can cost speed but never change served content.
fn number_fill_cursor(previous: &str) -> String {
    use base64::Engine;
    #[derive(Serialize)]
    struct Cursor<'a> {
        id: &'a str,
        order: &'static str,
        direction: &'static str,
    }
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&Cursor {
            id: previous,
            order: "asc",
            direction: "next",
        })
        .expect("a cursor contains only strings"),
    )
}

async fn read_message_run(
    client: &thalamus_harness_opencode::v2::Client,
    session: &str,
    mids: &[String],
    mut previous: Option<String>,
    pages: &NumberFillPages,
    full_pages: bool,
) -> Result<HashMap<String, Value>, String> {
    #[cfg(test)]
    crate::runner::store::harness_content::check_history_read(session)?;
    let mut out = HashMap::with_capacity(mids.len());
    let wanted: HashMap<&str, usize> = mids
        .iter()
        .enumerate()
        .map(|(at, mid)| (mid.as_str(), at))
        .collect();
    let mut done = 0;
    while done < mids.len() {
        // A few host-only rows usually fit beside the indexed messages without a
        // second request. The bound also applies to pages containing large bodies.
        let limit = if full_pages {
            72
        } else {
            (mids.len() - done + 8).min(72)
        };
        let cursor = previous.as_deref().map(number_fill_cursor);
        let reason = match client
            .messages(session, "asc", cursor.as_deref(), limit as u32)
            .await
        {
            Ok((rows, _)) if rows.is_empty() => "the host returned an empty page".to_owned(),
            Ok((rows, _)) if rows.len() > limit => format!(
                "the host returned {} messages for a limit of {limit}",
                rows.len()
            ),
            Ok((rows, _)) => {
                let last = rows
                    .last()
                    .and_then(|row| row["id"].as_str())
                    .map(str::to_owned);
                let before = done;
                let mut wrong_order = None;
                for row in rows {
                    let Some(&at) = row["id"].as_str().and_then(|id| wanted.get(id)) else {
                        // The host includes control rows the index never took in,
                        // and the page can extend past the end of this wanted run.
                        continue;
                    };
                    if at < done {
                        continue;
                    }
                    if at != done {
                        wrong_order = Some(format!(
                            "wanted message order differs from the index: received {}, expected {}",
                            mids[at], mids[done]
                        ));
                        break;
                    }
                    out.insert(mids[done].clone(), row);
                    done += 1;
                }
                if let Some(reason) = wrong_order {
                    reason
                } else if done == before {
                    "the host page made no progress: none of the still-missing message ids were present".to_owned()
                } else if done < mids.len() && last.is_none() {
                    "the host page's last row has no id for continuation".to_owned()
                } else {
                    previous = last;
                    continue;
                }
            }
            Err(error) => format!("the host refused or failed the page: {error}"),
        };
        pages.fallback(session, &reason);
        out.extend(read_messages(client, session, &mids[done..]).await?);
        break;
    }
    Ok(out)
}

/// How many messages one read asks the OpenCode 2 server for at once.
const READS_AT_ONCE: usize = 4;

/// `mids` from the OpenCode 2 server, a few reads at a time over the client's pooled
/// connections. Asking for them all at once opens one connection per message, and each
/// one the client closes stays reserved for a while afterwards (TIME_WAIT), so a large
/// read can use up the machine's local ports and refuse every new connection on it.
async fn read_messages(
    client: &thalamus_harness_opencode::v2::Client,
    session: &str,
    mids: &[String],
) -> Result<HashMap<String, Value>, String> {
    use futures_util::StreamExt;
    #[cfg(test)]
    crate::runner::store::harness_content::check_history_read(session)?;
    // Each read owns its id, so the whole read can run on another runtime's task.
    let found: Vec<_> = futures_util::stream::iter(
        mids.iter()
            .cloned()
            .map(|mid| async move { client.message(session, &mid).await }),
    )
    .buffered(READS_AT_ONCE)
    .collect()
    .await;
    let mut out = HashMap::with_capacity(mids.len());
    for (mid, found) in mids.iter().zip(found) {
        match found {
            Ok(Some(message)) => {
                out.insert(mid.clone(), message);
            }
            Ok(None) => {}
            Err(error) => return Err(format!("harness store unreadable: {error}")),
        }
    }
    Ok(out)
}

impl HarnessContent for Opencode2 {
    fn recovery_messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        #[cfg(test)]
        if !mids.is_empty() {
            crate::runner::store::harness_content::check_history_read(&self.session)?;
        }
        let found = on_disk::messages(&self.server, &self.session, mids);
        if mids.iter().all(|mid| found.contains_key(*mid)) {
            return Ok(found);
        }
        let database = crate::opencode2::stored_media::database(&self.server);
        let reader = crate::host_db::open_readonly(&database).map_err(|error| error.to_string())?;
        reader.read(|connection| {
            use rusqlite::OptionalExtension;
            let mut found = HashMap::new();
            for mid in mids {
                let row:Option<(String,String,bool)> = connection.query_row(
                    "SELECT m.type,m.data,EXISTS(SELECT 1 FROM session_part p WHERE p.session_id=m.session_id AND p.message_id=m.id) FROM session_message m WHERE m.session_id=?1 AND m.id=?2",
                    rusqlite::params![self.session,mid],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional()?;
                let Some((kind,data,has_parts)) = row else { continue };
                // Only self-contained rows can be decoded without the server's part
                // hydration. Refuse the entire read rather than return a truncated
                // assistant reply or omit a tool result, image or attachment.
                if has_parts { return Err(std::io::Error::other("the recovering message requires native part hydration").into()); }
                let mut message:Value = serde_json::from_str(&data)?;
                if !message.is_object() || message.get("id").is_some() || message.get("type").is_some() {
                    return Err(std::io::Error::other("the recovering message has an unsupported native shape").into());
                }
                message["id"] = serde_json::json!(mid); message["type"] = serde_json::json!(kind);
                found.insert((*mid).to_owned(),message);
            }
            Ok(found)
        }).map_err(|error|error.to_string())
    }
    fn on_disk(&self, mids: &[&str]) -> HashMap<String, Value> {
        #[cfg(test)]
        if !mids.is_empty()
            && crate::runner::store::harness_content::check_history_read(&self.session).is_err()
        {
            return HashMap::new();
        }
        on_disk::messages(&self.server, &self.session, mids)
    }
    fn requires_live_host(&self) -> bool {
        true
    }
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        if mids.is_empty() {
            return Ok(HashMap::new());
        }
        let worker = crate::opencode2::worker_host(&self.server);
        // The synchronous store API cannot wait for the server to start or for the
        // runner to settle runs interrupted by its loss.
        // Retain the published attachment for the actual read if it is available.
        let activity = worker.as_ref().and_then(|host| host.content_activity());
        let call = crate::opencode2::call_on(&self.server);
        let client = self.client()?;
        let mids: Vec<String> = mids.iter().map(|mid| (*mid).to_owned()).collect();
        let session = self.session.clone();
        let (sent, received) = std::sync::mpsc::channel();
        reader_runtime()?.spawn(async move {
            let _in_use = (activity, call);
            let _ = sent.send(read_messages(&client, &session, &mids).await);
        });
        received
            .recv()
            .map_err(|_| "harness store unreadable: the read stopped".to_owned())?
    }

    fn messages_later(
        self: Arc<Self>,
        mids: Vec<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<HashMap<String, Value>, String>> {
        let prepared = self.prepare_read(!mids.is_empty());
        let session = self.session.clone();
        Box::pin(async move {
            let Some(client) = prepared.await? else {
                return Ok(HashMap::new());
            };
            reader_runtime()?
                .spawn(async move { read_messages(&client, &session, &mids).await })
                .await
                .map_err(|_| "harness store unreadable: the read stopped".to_owned())?
        })
    }

    fn messages_run_later(
        self: Arc<Self>,
        mids: Vec<String>,
        previous: Option<String>,
        full_pages: bool,
    ) -> futures_util::future::BoxFuture<'static, Result<HashMap<String, Value>, String>> {
        let prepared = self.prepare_read(!mids.is_empty());
        let session = self.session.clone();
        let pages = self.pages.clone();
        Box::pin(async move {
            let Some(client) = prepared.await? else {
                return Ok(HashMap::new());
            };
            reader_runtime()?
                .spawn(async move {
                    read_message_run(&client, &session, &mids, previous, &pages, full_pages).await
                })
                .await
                .map_err(|_| "harness store unreadable: the read stopped".to_owned())?
        })
    }
}

impl Opencode2 {
    fn prepare_read(
        &self,
        needed: bool,
    ) -> impl std::future::Future<Output = Result<Option<crate::opencode2::CallClient>, String>>
           + Send
           + 'static {
        let worker = needed
            .then(|| crate::opencode2::worker_host(&self.server))
            .flatten();
        let direct = (needed && worker.is_none())
            .then(|| self.client())
            .transpose();
        let call = crate::opencode2::call_on(&self.server);
        async move {
            match worker {
                Some(worker) => worker.content_client().await.map(Some),
                None => direct.map(|client| {
                    client.map(|client| crate::opencode2::CallClient::new(client, None, call))
                }),
            }
        }
    }

    /// The client every read of this session's server shares ([`shared_client`]).
    fn client(&self) -> Result<Arc<thalamus_harness_opencode::v2::Client>, String> {
        let endpoint = crate::opencode2::server_endpoint(&self.server)
            .ok_or("harness store unreadable: the OpenCode 2 server isn't running")?;
        shared_client(&self.server, endpoint)
    }
}

/// The runtime every OpenCode 2 read runs on, kept for the module's life so the
/// connections its clients open outlive a read. A store read can run on any thread,
/// including one already driving a runtime, so the read is handed to this one.
fn reader_runtime() -> Result<&'static tokio::runtime::Runtime, String> {
    static RUNTIME: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("opencode2-reads")
                .enable_all()
                .build()
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(|error| format!("harness store unreadable: {error}"))
}

/// The client every read of the OpenCode 2 server whose state folder is `server` shares.
/// A client per read would close its connections after each read, and each closed
/// connection holds a local port for a while afterwards (TIME_WAIT), so many reads in a
/// row, such as a restart catching up every session, could use up the machine's ports.
/// The client is replaced when the way to the server changes (a new holder or a new
/// attachment after a restart).
fn shared_client(
    server: &str,
    endpoint: crate::opencode2::Reach,
) -> Result<Arc<thalamus_harness_opencode::v2::Client>, String> {
    type Shared = HashMap<String, (String, Arc<thalamus_harness_opencode::v2::Client>)>;
    static CLIENTS: OnceLock<Mutex<Shared>> = OnceLock::new();
    let address = match &endpoint {
        crate::opencode2::Reach::Held(held) => {
            format!("{}#{}#{:?}", held.base_url, held.token, held.generation)
        }
        #[cfg(test)]
        crate::opencode2::Reach::Direct(direct) => {
            format!("{}#{}", direct.base_url, direct.password)
        }
    };
    let mut clients = CLIENTS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match clients.get(server) {
        Some((known, client)) if *known == address => Ok(client.clone()),
        _ => {
            let client = Arc::new(endpoint.client().map_err(|error| error.to_string())?);
            clients.insert(server.to_owned(), (address, client.clone()));
            Ok(client)
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn recovering_opencode2_reads_self_contained_rows_without_http_or_database_writes() {
        use super::{HarnessContent, Opencode2};
        let directory = tempfile::tempdir().unwrap();
        let database = crate::opencode2::stored_media::database(directory.path().to_str().unwrap());
        std::fs::create_dir_all(database.parent().unwrap()).unwrap();
        let connection = rusqlite::Connection::open(&database).unwrap();
        connection.execute_batch("CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT,type TEXT,data TEXT); CREATE TABLE session_part(message_id TEXT,session_id TEXT,ordinal INTEGER,data TEXT); INSERT INTO session_message VALUES('user','native','user','{\"text\":\"kept offline\",\"time\":{\"created\":17}}'); INSERT INTO session_message VALUES('tool','native','assistant','{\"content\":[]}'); INSERT INTO session_part VALUES('tool','native',0,'{\"type\":\"tool\"}');").unwrap();
        drop(connection);
        let before = std::fs::read(&database).unwrap();
        let reader = Opencode2 {
            session: "native".into(),
            server: directory.path().to_str().unwrap().into(),
            pages: Arc::default(),
        };
        let found = reader.recovery_messages(&["user"]).unwrap();
        assert_eq!(
            found["user"],
            serde_json::json!({"id":"user","type":"user","text":"kept offline","time":{"created":17}})
        );
        assert!(
            reader.recovery_messages(&["user", "tool"]).is_err(),
            "a page requiring native part hydration must refuse, not omit parts"
        );
        assert_eq!(std::fs::read(&database).unwrap(), before);
        assert!(!database.with_extension("db-wal").exists());
        assert!(!database.with_extension("db-shm").exists());
    }
    use super::*;

    /// A server's database with one reply whose parts stand in rows of their own.
    fn with_a_split_reply() -> (tempfile::TempDir, Opencode2) {
        let directory = tempfile::tempdir().unwrap();
        let server = directory.path().to_str().unwrap().to_owned();
        let database = crate::opencode2::stored_media::database(&server);
        std::fs::create_dir_all(database.parent().unwrap()).unwrap();
        let connection = rusqlite::Connection::open(&database).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE session_v2(id TEXT PRIMARY KEY, directory TEXT NOT NULL, parent_id TEXT,
                    fork_session_id TEXT, fork_boundary TEXT, revert TEXT, version TEXT NOT NULL);
                CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                    type TEXT NOT NULL, seq INTEGER NOT NULL, data TEXT NOT NULL);
                CREATE UNIQUE INDEX by_seq ON session_message(session_id,seq);
                CREATE INDEX by_type ON session_message(session_id,type,seq);
                CREATE TABLE session_part(session_id TEXT NOT NULL, message_id TEXT NOT NULL,
                    ordinal INTEGER NOT NULL, type TEXT NOT NULL, data TEXT NOT NULL);
                CREATE INDEX by_message ON session_part(session_id,message_id,ordinal);
                INSERT INTO session_v2 VALUES('native','/place',NULL,NULL,NULL,NULL,'2.7.0');
                INSERT INTO session_message VALUES('user','native','user',1,
                    '{"text":"hello","time":{"created":17}}');
                INSERT INTO session_message VALUES('reply','native','assistant',2,
                    '{"time":{"created":18,"completed":19},"agent":"build",
                      "model":{"id":"one","providerID":"maker"},"content":[]}');
                INSERT INTO session_part VALUES('native','reply',0,'text',
                    '{"type":"text","text":"split"}');
                INSERT INTO session_message VALUES('no model','native','assistant',3,
                    '{"time":{"created":20,"completed":21},"agent":"build","content":[]}');
                INSERT INTO session_message VALUES('of a later version','native','later',4,
                    '{"time":{"created":22}}');"#,
            )
            .unwrap();
        let reader = Opencode2 {
            session: "native".into(),
            server,
            pages: Arc::default(),
        };
        (directory, reader)
    }

    /// No server runs here, so what the reader answers comes from the database.
    #[test]
    fn a_message_and_a_split_reply_are_read_without_the_server() {
        let (_directory, reader) = with_a_split_reply();
        let found = reader.on_disk(&["user", "reply", "elsewhere"]);
        assert_eq!(found.len(), 2, "{found:?}");
        // Two messages that this build can't read are left to the server, and only they are.
        let all = ["user", "no model", "of a later version", "reply"];
        assert_eq!(reader.on_disk(&all), found);
        assert_eq!(reader.on_disk(&["user", "reply"]), found);
        assert_eq!(found["user"]["text"], "hello");
        assert_eq!(
            found["reply"]["content"],
            serde_json::json!([{"type":"text","text":"split"}])
        );
        let recovering = reader.recovery_messages(&["user", "reply"]).unwrap();
        assert_eq!(recovering, found);
    }

    /// The newest page is the one that the server would list, or none when the server has to say it.
    #[test]
    fn the_newest_page_is_read_without_the_server() {
        let (_directory, reader) = with_a_split_reply();
        let page_before =
            |before, limit, bytes| page_before(&reader.server, "native", before, limit, bytes);
        let page = |limit, bytes| page_before(None, limit, bytes);
        let ids = |rows: &[Value]| -> Vec<String> {
            let id = |row: &Value| row["id"].as_str().unwrap().to_owned();
            rows.iter().map(id).collect()
        };
        assert!(
            page(8, 1 << 20).is_none(),
            "a message that can't be read went missing without a word"
        );
        let database = crate::opencode2::stored_media::database(&reader.server);
        let connection = rusqlite::Connection::open(&database).unwrap();
        connection
            .execute_batch(
                r#"DELETE FROM session_message WHERE id IN ('no model','of a later version');
                INSERT INTO session_message VALUES('being written','native','assistant',5,
                    '{"time":{"created":30},"agent":"build",
                      "model":{"id":"one","providerID":"maker"},"content":[]}');"#,
            )
            .unwrap();
        let (rows, cursors, bytes) = page(8, 1 << 20).unwrap();
        assert_eq!(ids(&rows), ["being written", "reply", "user"]);
        let read = reader.on_disk(&["being written", "reply", "user"]);
        assert!(rows
            .iter()
            .all(|row| read[row["id"].as_str().unwrap()] == *row));
        assert!(rows[0]["time"]["completed"].is_null());
        assert!(cursors["next"].is_null(), "the chat has nothing before");
        let (rows, cursors, _) = page(1, 1 << 20).unwrap();
        assert_eq!(ids(&rows), ["being written"]);
        assert_eq!(
            cursors["next"],
            super::super::fetch_budget::before("being written")
        );
        let (rows, _, _) = page_before(Some("being written"), 1, 1 << 20).unwrap();
        assert_eq!(ids(&rows), ["reply"]);
        assert!(page(8, bytes).is_some() && page(8, bytes - 1).is_none());
        for unknown in ["user", "nobody's"] {
            assert!(page_before(Some(unknown), 8, 1 << 20).is_none());
        }
    }

    #[test]
    fn a_database_that_cannot_be_read_leaves_its_messages_to_the_server() {
        let directory = tempfile::tempdir().unwrap();
        let reader = Opencode2 {
            session: "native".into(),
            server: directory.path().to_str().unwrap().into(),
            pages: Arc::default(),
        };
        assert!(reader.on_disk(&["user"]).is_empty());
    }

    #[tokio::test]
    async fn host_unreachable_body_read_error_keeps_the_holders_reason() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let reason = "Cannot assign requested address (os error 49)";
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let mut chunk = [0; 512];
                let read = socket.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0);
                request.extend_from_slice(&chunk[..read]);
            }
            let body =
                serde_json::json!({"error":"host_unreachable", "message":reason}).to_string();
            let reply = format!("HTTP/1.1 502 Bad Gateway\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            socket.write_all(reply.as_bytes()).await.unwrap();
        });
        let client = thalamus_harness_opencode::v2::Client::through_holder(
            thalamus_harness_opencode::http::HolderEndpoint {
                base_url: format!("http://{address}"),
                token: "fixture".into(),
                generation: Some(1),
            },
        )
        .unwrap();
        let error = super::read_messages(&client, "session", &["message".into()])
            .await
            .unwrap_err();
        assert_eq!(
            error,
            format!(
                "harness store unreadable: OpenCode client: not sent: host_unreachable: {reason}"
            )
        );
        server.await.unwrap();
    }

    #[test]
    fn number_fill_cursor_matches_opencode_2_2_3_bytes() {
        assert_eq!(
            number_fill_cursor("msg_19e7044883f000rge0SD00000063"),
            "eyJpZCI6Im1zZ18xOWU3MDQ0ODgzZjAwMHJnZTBTRDAwMDAwMDYzIiwib3JkZXIiOiJhc2MiLCJkaXJlY3Rpb24iOiJuZXh0In0"
        );
    }

    /// A read of many messages from the OpenCode 2 server reuses a few connections
    /// instead of opening one per message.
    #[tokio::test]
    async fn an_opencode2_read_reuses_a_few_connections() {
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let port = counting_server(accepted.clone()).await;
        let client = thalamus_harness_opencode::v2::Client::new(
            thalamus_harness_opencode::http::ServerEndpoint {
                base_url: format!("http://127.0.0.1:{port}/"),
                password: "secret".into(),
            },
        )
        .unwrap();
        let mids: Vec<String> = (0..64).map(|n| format!("msg_{n}")).collect();
        let found = read_messages(&client, "ses", &mids).await.unwrap();
        assert_eq!(found.len(), 64);
        let opened = accepted.load(std::sync::atomic::Ordering::SeqCst);
        assert!(opened <= READS_AT_ONCE, "{opened} connections for 64 reads");
    }

    /// Reads one after another of the same server share their connections: the second
    /// read opens none of its own. Each runs as every OpenCode 2 read does, over the
    /// server's shared client on the reader runtime.
    #[test]
    fn opencode2_reads_one_after_another_share_their_connections() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let port = runtime.block_on(counting_server(accepted.clone()));
        let endpoint = || thalamus_harness_opencode::http::ServerEndpoint {
            base_url: format!("http://127.0.0.1:{port}/"),
            password: "secret".into(),
        };
        let mids: Vec<String> = (0..16).map(|n| format!("msg_{n}")).collect();
        let server = format!("shared-reads-{port}");
        for _ in 0..2 {
            let client =
                shared_client(&server, crate::opencode2::Reach::Direct(endpoint())).unwrap();
            let mids = mids.clone();
            let read = reader_runtime()
                .unwrap()
                .spawn(async move { read_messages(&client, "ses", &mids).await });
            let found = runtime.block_on(read).unwrap().unwrap();
            assert_eq!(found.len(), 16);
        }
        let opened = accepted.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            opened <= READS_AT_ONCE,
            "{opened} connections for two reads"
        );
    }

    /// A stand-in OpenCode 2 server on loopback that answers every request with one
    /// message and counts the connections it accepts. Answers its port.
    async fn counting_server(accepted: Arc<std::sync::atomic::AtomicUsize>) -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut pending = Vec::new();
                    let mut chunk = [0u8; 4096];
                    loop {
                        let Ok(read) = socket.read(&mut chunk).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        pending.extend_from_slice(&chunk[..read]);
                        while let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                            pending.drain(..end + 4);
                            let body = br#"{"data":{"id":"m","type":"user"}}"#;
                            let head = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n", body.len());
                            if socket.write_all(head.as_bytes()).await.is_err()
                                || socket.write_all(body).await.is_err()
                            {
                                return;
                            }
                        }
                    }
                });
            }
        });
        port
    }
}
