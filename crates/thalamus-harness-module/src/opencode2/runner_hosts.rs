//! The shared OpenCode 2 server, as the runner's move receiver, stream producer and stream
//! restore reach it. Each of those defines the trait it asks through
//! (`agent_data::receive::{Host, Server}`, `agent_streams::producer::Hosts`,
//! `agent_streams::restore::ImportHost`); the module implements them here, so the runner
//! never names the concrete host or its client.
use crate::agent_data::receive::{self, Connected, Server};
use crate::agent_streams::journal::ChatFolders;
use crate::agent_streams::producer::{Head, Hosts};
use crate::agent_streams::restore::ImportHost;
use crate::agent_streams::sources::Source;
use crate::opencode2::Opencode2Host;
use cortexkit_role_agent_data::errors::ErrorBody;
use serde_json::{value::RawValue, Value};
use std::{fs::File, path::PathBuf, sync::Arc};
use thalamus_harness_opencode::v2::Client;

#[async_trait::async_trait]
impl receive::Host for Opencode2Host {
    async fn connect(&self) -> Result<Connected, ErrorBody> {
        self.running_client()
            .await
            .map(|client| Connected::OpenCode(Arc::new(ClientServer(client))))
            .ok_or_else(|| {
                crate::agent_data::unavailable("the shared OpenCode 2 heads server is not running")
            })
    }

    fn stream_database(&self) -> Option<PathBuf> {
        Some(crate::opencode2::stored_media::database(&self.server_key()))
    }

    async fn running_version(&self) -> Result<Option<String>, ErrorBody> {
        match self.running_client().await {
            Some(client) => ClientServer(client).version().await.map(Some),
            None => Ok(None),
        }
    }

    async fn probe_version(&self) -> Result<String, ErrorBody> {
        self.executable_version().await.map_err(|why| {
            crate::agent_data::unavailable(format!(
                "the configured OpenCode 2 executable did not report its version: {why}"
            ))
        })
    }
}

/// The running server's client, as the move receiver asks it.
struct ClientServer(Arc<Client>);

#[async_trait::async_trait]
impl Server for ClientServer {
    async fn version(&self) -> Result<String, ErrorBody> {
        client_version(&self.0).await.map_err(server_error)
    }

    async fn session_info(&self, native: &str) -> Result<Option<Value>, ErrorBody> {
        self.0.session(native).await.map_err(server_error)
    }

    async fn import(&self, body: File, len: u64) -> Result<Value, ErrorBody> {
        self.0
            .session_import_file(body, len)
            .await
            .map_err(|error| match error {
                thalamus_harness_opencode::http::ClientError::Gone => receive::failed(
                    "opencode_import_route_missing",
                    "the running OpenCode server does not serve session import",
                ),
                other => server_error(other),
            })
    }

    async fn remove(&self, native: &str) -> Result<(), ErrorBody> {
        self.0
            .remove(native)
            .await
            .map(|_| ())
            .map_err(server_error)
    }

    async fn messages(
        &self,
        native: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Box<RawValue>>, Option<String>), ErrorBody> {
        let (rows, cursors) = self
            .0
            .messages_text(native, cursor, 64)
            .await
            .map_err(server_error)?;
        Ok((rows, cursors["next"].as_str().map(str::to_owned)))
    }
}

fn server_error(error: impl std::fmt::Display) -> ErrorBody {
    crate::agent_data::unavailable(format!("the OpenCode 2 server could not answer: {error}"))
}

/// The module's own hosts, as the stream producer asks them.
pub(crate) struct LiveHosts {
    pub opencode2: Option<Arc<Opencode2Host>>,
    pub claude_code_version: Option<String>,
    pub journals: Option<Arc<dyn ChatFolders>>,
}

#[async_trait::async_trait]
impl Hosts for LiveHosts {
    async fn session_info(&self, server: &str, native: &str) -> Result<Option<Vec<u8>>, String> {
        if self.opencode2.is_none() {
            return Ok(None);
        }
        // A chat without an agent can live on the workers server.
        let info = client(server)?
            .session(native)
            .await
            .map_err(|error| error.to_string())?;
        Ok(info.map(|info| serde_json::to_vec(&info).expect("a session record encodes")))
    }

    async fn version(&self, head: &Head) -> Option<String> {
        if let Source::Records { server, .. } = &head.source {
            return version(server).await.ok();
        }
        if let Source::Journal { program, .. } = &head.source {
            return Some(program.version.clone());
        }
        if head.harness == crate::claude_code::HARNESS {
            if let Some(version) = &self.claude_code_version {
                return Some(version.clone());
            }
        }
        Some("unknown".into())
    }

    fn journals(&self) -> Option<Arc<dyn ChatFolders>> {
        self.journals.clone()
    }
}

#[async_trait::async_trait]
impl ImportHost for Opencode2Host {
    async fn holds(&self, server: &str, native: &str) -> Result<bool, String> {
        Ok(client(server)?
            .session(native)
            .await
            .map_err(|error| error.to_string())?
            .is_some())
    }

    async fn version(&self, server: &str) -> Result<String, String> {
        version(server).await
    }

    async fn import(&self, server: &str, body: Vec<u8>) -> Result<Value, String> {
        import(server, body).await
    }

    fn supports_import_file(&self) -> bool {
        true
    }

    async fn import_file(
        &self,
        server: &str,
        body: std::fs::File,
        len: u64,
    ) -> Result<Value, String> {
        client(server)?
            .session_import_file(body, len)
            .await
            .map_err(|error| error.to_string())
    }

    async fn start(&self, server: &str) -> Result<(), String> {
        let content = crate::runner::store::harness_content::ContentLocator::Opencode2 {
            session: String::new(),
            server: server.to_owned(),
        };
        let host = self
            .server_for_content(Some(&content))
            .map_err(|error| error.to_string())?;
        host.client().await.map(drop).map_err(|refusal| {
            refusal["message"]
                .as_str()
                .unwrap_or("it didn't start")
                .into()
        })
    }

    async fn folder(&self, server: &str, native: &str) -> Result<Option<String>, String> {
        let info = client(server)?
            .session(native)
            .await
            .map_err(|error| error.to_string())?;
        Ok(info.and_then(|info| Some(info["location"]["directory"].as_str()?.to_owned())))
    }

    async fn remove(&self, server: &str, native: &str) -> Result<(), String> {
        client(server)?
            .remove(native)
            .await
            .map(drop)
            .map_err(|error| error.to_string())
    }
}

// The shared OpenCode 2 server, reached by its state folder (the key its running endpoint
// is published under) for what a stream's header and a restore need from it: its version,
// and OpenCode's own session import.

fn client(server: &str) -> Result<Client, String> {
    crate::opencode2::server_endpoint(server)
        .ok_or_else(|| "the OpenCode 2 server isn't running".to_owned())?
        .client()
        .map_err(|error| error.to_string())
}

/// The version of the running server whose state folder is `server`, as its authenticated
/// `/api/info` reports it.
pub(crate) async fn version(server: &str) -> Result<String, String> {
    client_version(&client(server)?).await
}

pub(crate) async fn client_version(client: &Client) -> Result<String, String> {
    let body = client
        .get_bytes("/api/info")
        .await
        .map_err(|error| error.to_string())?;
    let info: Value = serde_json::from_slice(&body).map_err(|error| error.to_string())?;
    info["version"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| "the OpenCode 2 server reported no version".to_owned())
}

/// Post `body`, an import request's JSON text, to the server whose state folder is
/// `server`, and answer the reply's `data`. The body goes out exactly as given: a message's
/// stored JSON keeps its keys in their stored order, which decoding it into a `Value`
/// would sort, and the model is sent each tool call's input in that order.
pub(crate) async fn import(server: &str, body: Vec<u8>) -> Result<Value, String> {
    client(server)?
        .session_import(body)
        .await
        .map_err(|error| error.to_string())
}
