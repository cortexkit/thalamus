//! The relay against the stand-in vault: the switch's two states, the channel's guards,
//! each plugin's share, pass-through, the shared watches and restarts.

use super::server::{NOT_FOUND, REPORT_NOT_FOUND, STATUS_NOT_FOUND};
use super::stand_in::{self, StandIn, NOTICES, ROWS, SHARES, USAGE};
use super::vault::{End, Service};
use super::*;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;

#[test]
fn without_the_relay_hosts_get_the_configured_vault_settings_unchanged() {
    let configured: BTreeMap<String, String> = [
        ("CLAUSTRUM_SUBC_CONNECTION", "/vault/claustrum.json"),
        (
            "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE",
            "/vault/enrollment.json",
        ),
        ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value.to_owned()))
    .collect();
    assert_eq!(host_environment(&configured, None), configured);
}

#[test]
fn with_the_relay_hosts_get_it_instead_of_any_vault_connection_setting() {
    let configured: BTreeMap<String, String> = [
        ("CLAUSTRUM_SUBC_CONNECTION", "/vault/claustrum.json"),
        (
            "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE",
            "/vault/c.json",
        ),
        (
            "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE",
            "/vault/e.json",
        ),
        (
            "PI_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE",
            "/vault/pc.json",
        ),
        (
            "PI_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE",
            "/vault/pe.json",
        ),
        ("SUBC_CONNECTION_FILE", "/vault/subc.json"),
        ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
        ("OPENCODE_CLAUSTRUM_AUTH_STATE_DIR", "/state/claustrum-auth"),
        (TOKEN_ENV, "configured-token"),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value.to_owned()))
    .collect();
    let relay = Launch {
        address: "/data/vault-relay/relay.sock".into(),
        token: "this-start".into(),
    };
    let environment = host_environment(&configured, Some(&relay));
    let expected: BTreeMap<String, String> = [
        ("CORTEXKIT_VAULT_HOST", "thalamus"),
        ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
        ("OPENCODE_CLAUSTRUM_AUTH_STATE_DIR", "/state/claustrum-auth"),
        (ADDRESS_ENV, "/data/vault-relay/relay.sock"),
        (TOKEN_ENV, "this-start"),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value.to_owned()))
    .collect();
    assert_eq!(environment, expected);
    assert!(!format!("{relay:?}").contains("this-start"));
}

#[cfg(unix)]
mod relay {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
    use tokio::net::UnixStream;

    const WAIT: Duration = Duration::from_secs(10);

    fn start(dir: &std::path::Path) -> (Relay, Arc<StandIn>) {
        let vault = StandIn::new();
        let relay = Relay::start(dir, vault.clone()).unwrap();
        (relay, vault)
    }

    /// A plugin's connection to the relay, speaking its line protocol.
    pub(crate) struct Client {
        reader: BufReader<OwnedReadHalf>,
        writer: OwnedWriteHalf,
        next_id: u64,
    }

    impl Client {
        pub(crate) async fn connect(launch: &Launch, plugin: &str) -> Self {
            let mut client = Self::open(&launch.address).await;
            client
                .send(json!({"token": launch.token, "plugin": plugin}))
                .await;
            assert_eq!(client.line().await.as_deref(), Some(r#"{"ready":true}"#));
            client
        }

        async fn open(address: &str) -> Self {
            let (read, writer) = UnixStream::connect(address).await.unwrap().into_split();
            Self {
                reader: BufReader::new(read),
                writer,
                next_id: 1,
            }
        }

        async fn send(&mut self, value: Value) {
            self.send_raw(&value.to_string()).await;
        }

        /// Send `text` as one line, exactly as written.
        async fn send_raw(&mut self, text: &str) {
            let mut line = text.to_owned();
            line.push('\n');
            self.writer.write_all(line.as_bytes()).await.unwrap();
        }

        /// The next line, or `None` once the relay closed the connection.
        async fn line(&mut self) -> Option<String> {
            let mut line = String::new();
            let read = tokio::time::timeout(WAIT, self.reader.read_line(&mut line))
                .await
                .expect("the relay answered nothing");
            match read {
                Ok(0) | Err(_) => None,
                Ok(_) => Some(line.trim_end().to_owned()),
            }
        }

        /// Send `op` and answer the reply body exactly as the relay passed it on, or the
        /// error code.
        pub(crate) async fn call(&mut self, op: &str, params: Value) -> Result<String, String> {
            let id = self.next_id;
            self.next_id += 1;
            self.send(json!({"id": id, "op": op, "params": params}))
                .await;
            loop {
                let line = self.line().await.expect("the relay closed the connection");
                #[derive(serde::Deserialize)]
                struct Answer<'a> {
                    id: u64,
                    #[serde(borrow, default)]
                    reply: Option<&'a serde_json::value::RawValue>,
                    #[serde(default)]
                    error: Option<Value>,
                }
                let answer: Answer = serde_json::from_str(&line).unwrap();
                if answer.id != id {
                    continue;
                }
                return match (answer.reply, answer.error) {
                    (Some(reply), _) => Ok(reply.get().to_owned()),
                    (None, Some(error)) => Err(error["code"].as_str().unwrap().to_owned()),
                    _ => panic!("neither a reply nor an error: {line}"),
                };
            }
        }

        async fn watch(&mut self, op: &str) -> u64 {
            let id = self.next_id;
            self.next_id += 1;
            self.send(json!({"id": id, "op": op, "params": {}})).await;
            id
        }

        async fn stop(&mut self, id: u64) {
            self.send(json!({"id": id, "stop": true})).await;
        }

        /// The next watch line, parsed.
        async fn event(&mut self) -> Value {
            serde_json::from_str(&self.line().await.expect("the relay closed the connection"))
                .unwrap()
        }
    }

    fn ids(reply: &str) -> Vec<String> {
        let reply: Value = serde_json::from_str(reply).unwrap();
        reply["result"]["credentials"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect()
    }

    async fn eventually(what: &str, done: impl Fn() -> bool) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while !done() {
            assert!(tokio::time::Instant::now() < deadline, "never: {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn the_opencode2_servers_get_the_relay_only_when_the_configuration_turns_it_on() {
        let dir = tempfile::tempdir().unwrap();
        let (_, ledger) = crate::tests::open(&dir.path().join("store.db"));
        let configured: BTreeMap<String, String> = [
            ("CLAUSTRUM_SUBC_CONNECTION", "/vault/claustrum.json"),
            ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
        let host = || {
            crate::opencode2::Opencode2Host::new(
                ledger.clone(),
                crate::opencode2::Config {
                    executable: "/opt/opencode".into(),
                    plugin: "/opt/plugin".into(),
                    providers: json!({}),
                    hosts: crate::opencode2::Hosts {
                        env: configured.clone(),
                        ..Default::default()
                    },
                },
                dir.path(),
            )
        };
        let vault = || -> Arc<dyn Vault> { StandIn::new() };
        // Off (no `vault_relay` section): no socket, and the configured settings.
        let off = host();
        assert!(open_for_hosts(dir.path(), vault, Some(&off))
            .unwrap()
            .is_none());
        assert!(
            !dir.path().join("vault-relay").exists(),
            "a socket was opened"
        );
        assert_eq!(off.host_env(), configured);
        // On: the relay instead of the vault connection.
        std::fs::write(
            dir.path().join("config.json"),
            r#"{"vault_relay": {"enabled": true}}"#,
        )
        .unwrap();
        let on = host();
        let relay = open_for_hosts(dir.path(), vault, Some(&on))
            .unwrap()
            .unwrap();
        let launch = relay.launch();
        let expected: BTreeMap<String, String> = [
            ("CORTEXKIT_VAULT_HOST", "thalamus"),
            ("OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR", "/state/antigravity"),
            (ADDRESS_ENV, launch.address.as_str()),
            (TOKEN_ENV, launch.token.as_str()),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
        assert_eq!(on.host_env(), expected);
        let mut client = Client::connect(&launch, "anthropic-auth").await;
        assert!(client
            .call("credential.list_scoped", json!({}))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn the_relay_folder_and_socket_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let (relay, _) = start(dir.path());
        let mode =
            |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            relay.launch().address,
            dir.path().join("vault-relay/relay.sock").to_str().unwrap()
        );
        assert_eq!(mode(&dir.path().join("vault-relay")), 0o700);
        assert_eq!(mode(&dir.path().join("vault-relay/relay.sock")), 0o600);
        assert_eq!(relay.launch().token.len(), 64);
    }

    #[tokio::test]
    async fn a_connection_without_this_starts_token_gets_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let launch = relay.launch();
        let mut wrong = launch.token.clone();
        wrong.replace_range(63.., if wrong.ends_with('0') { "1" } else { "0" });
        for token in [wrong.as_str(), "", &launch.token[..32]] {
            let mut client = Client::open(&launch.address).await;
            client
                .send(json!({"token": token, "plugin": "anthropic-auth"}))
                .await;
            client
                .send(json!({"id": 1, "op": "credential.list_scoped", "params": {}}))
                .await;
            let mut rest = Vec::new();
            let read = tokio::time::timeout(WAIT, client.reader.read_to_end(&mut rest))
                .await
                .unwrap();
            // Closed unanswered: Linux reports the close as a reset when the relay left
            // the request unread.
            match read {
                Ok(_) => assert!(rest.is_empty(), "answered without the token: {rest:?}"),
                Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset),
            }
        }
        assert!(vault.requests.lock().unwrap().is_empty());
        // The right token is answered.
        let mut client = Client::connect(&launch, "anthropic-auth").await;
        assert!(client
            .call("credential.list_scoped", json!({}))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn each_plugin_lists_exactly_its_share_with_the_vaults_rows_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, _) = start(dir.path());
        let vault_reply: Value = serde_json::from_str(&stand_in::listing()).unwrap();
        for (plugin, share) in SHARES {
            let mut client = Client::connect(&relay.launch(), plugin).await;
            let reply = client
                .call("credential.list_scoped", json!({}))
                .await
                .unwrap();
            assert_eq!(ids(&reply), *share, "{plugin}'s share");
            let reply: Value = serde_json::from_str(&reply).unwrap();
            // Every other field is the vault's, and every row is as the vault wrote it.
            for field in ["view", "grants", "grant_tuples"] {
                assert_eq!(
                    reply["result"][field], vault_reply["result"][field],
                    "{field}"
                );
            }
            for row in reply["result"]["credentials"].as_array().unwrap() {
                let original = ROWS
                    .iter()
                    .map(|row| serde_json::from_str::<Value>(row).unwrap())
                    .find(|original| original["id"] == row["id"])
                    .unwrap();
                assert_eq!(*row, original);
            }
            // Claustrum's own client reads the share as a listing.
            let listed = cortexkit_claustrum_client::decode_list_scoped_reply(reply).unwrap();
            assert_eq!(listed.credentials.len(), share.len());
        }
    }

    #[tokio::test]
    async fn an_unknown_plugins_client_answers_not_found_to_everything() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "someone-else-auth").await;
        let get = json!({"credential_id": "oauth:anthropic"});
        assert_eq!(
            client
                .call("credential.list_scoped", json!({}))
                .await
                .unwrap(),
            NOT_FOUND
        );
        assert_eq!(
            client
                .call("credential.get_scoped", get.clone())
                .await
                .unwrap(),
            NOT_FOUND
        );
        assert_eq!(
            client.call("credential.status", get.clone()).await.unwrap(),
            STATUS_NOT_FOUND
        );
        assert_eq!(
            client
                .call("credential.report_auth_failure",
                    json!({"credential_id": "oauth:anthropic", "provider_status": 401, "record_version": 1}))
                .await
                .unwrap(),
            REPORT_NOT_FOUND
        );
        assert_eq!(
            client
                .call(
                    "usage.report_scoped",
                    json!({"credential_id": "oauth:anthropic", "reading": {}})
                )
                .await
                .unwrap(),
            NOT_FOUND
        );
        assert_eq!(
            client.call("usage.get", json!({})).await.unwrap_err(),
            "not_found"
        );
        let id = client.watch("auth.watch_scoped").await;
        assert_eq!(
            client.event().await,
            json!({"id": id, "end": {"kind": "refused", "reply": serde_json::from_str::<Value>(NOT_FOUND).unwrap()}})
        );
        let id = client.watch("usage.watch").await;
        assert_eq!(
            client.event().await,
            json!({"id": id, "end": {"kind": "refused", "code": "not_found"}})
        );
        assert!(
            vault.requests.lock().unwrap().is_empty(),
            "the vault was asked"
        );
    }

    /// The refusals the relay gives are claustrum's: its own client decodes each as the
    /// uniform `not_found`/`permanent`, as it decodes the vault's.
    #[test]
    fn the_relays_refusals_are_claustrums_own() {
        use cortexkit_claustrum_client::{
            decode_credential_reply, decode_credential_status_reply,
            decode_report_auth_failure_reply, CredentialErrorClass,
        };
        let value = |text: &str| serde_json::from_str::<Value>(text).unwrap();
        // The fixture's own bytes (claustrum
        // crates/credentials-module/tests/fixtures/enrollment_wire_contract.json).
        assert_eq!(
            NOT_FOUND,
            "{\"result\":{\"error\":{\"class\":\"permanent\",\"code\":\"not_found\"}}}"
        );
        assert_eq!(
            STATUS_NOT_FOUND,
            "{\"result\":{\"last_error_code\":\"not_found\",\"lease_held\":true,\"ready\":false}}"
        );
        // Claustrum's Rust client reads the vault's `not_found` as an absent credential.
        let error = decode_credential_reply(value(NOT_FOUND)).err().unwrap();
        assert_eq!(error.class, CredentialErrorClass::CredentialAbsent);
        let error = decode_report_auth_failure_reply(value(REPORT_NOT_FOUND)).unwrap_err();
        assert_eq!(error.class, CredentialErrorClass::CredentialAbsent);
        let status = decode_credential_status_reply(value(STATUS_NOT_FOUND)).unwrap();
        assert_eq!(status.last_error_code.as_deref(), Some("not_found"));
        assert!(!status.ready);
    }

    #[tokio::test]
    async fn a_credential_outside_the_share_is_answered_as_an_unknown_one_without_asking() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
        let mut unknown = Client::connect(&relay.launch(), "nobody").await;
        for outside in [
            "chatgpt:openai",
            "apikey:anthropic-platform",
            "github_app:plex-alfonso",
            "no:such",
        ] {
            let id = json!({"credential_id": outside});
            for op in ["credential.get_scoped", "credential.status"] {
                assert_eq!(
                    anthropic.call(op, id.clone()).await,
                    unknown.call(op, id.clone()).await,
                    "{op} {outside}"
                );
            }
            let report = json!({"credential_id": outside, "provider_status": 401, "record_version": 3, "reporter_source": "direct"});
            assert_eq!(
                anthropic
                    .call("credential.report_auth_failure", report.clone())
                    .await,
                unknown.call("credential.report_auth_failure", report).await
            );
            let usage = json!({"credential_id": outside, "reading": {"provider": "claude"}});
            assert_eq!(
                anthropic.call("usage.report_scoped", usage.clone()).await,
                unknown.call("usage.report_scoped", usage).await
            );
        }
        // Only listings went to the vault: nothing about those credentials.
        let methods: Vec<String> = vault
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|(_, body)| {
                serde_json::from_str::<Value>(body).unwrap()["method"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        assert!(
            methods
                .iter()
                .all(|method| method == "credential.list_scoped"),
            "{methods:?}"
        );
    }

    #[tokio::test]
    async fn a_receipt_passes_through_field_for_field_with_the_plugins_min_ttl() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        let reply = client
            .call(
                "credential.get_scoped",
                json!({"credential_id": "oauth:anthropic", "min_ttl_ms": 300000,
                    "enrollment_token": "tttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttt"}),
            )
            .await
            .unwrap();
        // Byte for byte what the vault answered.
        assert_eq!(reply, stand_in::receipt("oauth:anthropic"));
        let served = cortexkit_claustrum_client::decode_credential_reply(
            serde_json::from_str(&reply).unwrap(),
        )
        .unwrap();
        assert_eq!(
            served.account_id.as_deref(),
            Some("00000000-0000-4000-8000-000000000000")
        );
        // The request is the fixture's `credential.get_scoped` request under the module's
        // own principal: no enrollment token, the plugin's `min_ttl_ms` unchanged.
        let mut fixture: Value = serde_json::from_str(
            "{\"enrollment_token\":\"tttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttt\",\"min_ttl_ms\":300000,\"credential_id\":\"oauth:anthropic\"}",
        )
        .unwrap();
        fixture.as_object_mut().unwrap().remove("enrollment_token");
        assert_eq!(
            vault.sent(Service::Claustrum, "credential.get_scoped"),
            [json!({"method": "credential.get_scoped", "params": fixture})]
        );
        // Without one, none is sent.
        client
            .call(
                "credential.get_scoped",
                json!({"credential_id": "oauth:anthropic"}),
            )
            .await
            .unwrap();
        assert_eq!(
            vault.sent(Service::Claustrum, "credential.get_scoped")[1],
            json!({"method": "credential.get_scoped", "params": {"credential_id": "oauth:anthropic"}})
        );
    }

    #[tokio::test]
    async fn failure_and_usage_reports_reach_the_vault_as_the_plugin_made_them() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        // The fixture's scoped report, sent with an enrollment token the relay drops.
        let report: Value = serde_json::from_str("{\"credential_id\":\"oauth:anthropic\",\"enrollment_token\":\"tttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttttt\",\"provider_status\":401,\"record_version\":12,\"reporter_source\":\"direct\"}").unwrap();
        assert_eq!(
            client
                .call("credential.report_auth_failure", report.clone())
                .await
                .unwrap(),
            r#"{"result":{"accepted":true}}"#
        );
        let mut expected = report;
        expected.as_object_mut().unwrap().remove("enrollment_token");
        assert_eq!(
            vault.sent(Service::Claustrum, "credential.report_auth_failure"),
            [json!({"method": "credential.report_auth_failure", "params": expected})]
        );
        // The golden `usage.report_scoped` request (docs/wire-contract-v1.md §5a), for a
        // credential in the share; its reading reaches the vault byte for byte.
        let reading = r#"{"observedAtMs":1793600000000,"provider":"claude","headers":{"anthropic-ratelimit-unified-5h-utilization":"0.41"}}"#;
        client
            .send_raw(&format!(
                r#"{{"id":99,"op":"usage.report_scoped","params":{{"credential_id":"oauth:anthropic","reading":{reading}}}}}"#
            ))
            .await;
        assert_eq!(
            client.line().await.unwrap(),
            r#"{"id":99,"reply":{"result":{"accepted":true}}}"#
        );
        let sent: Vec<String> = vault
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body.contains("usage.report_scoped"))
            .map(|(_, body)| body.clone())
            .collect();
        assert_eq!(
            sent,
            [format!(
                r#"{{"method":"usage.report_scoped","params":{{"credential_id":"oauth:anthropic","reading":{reading}}}}}"#
            )]
        );
    }

    #[tokio::test]
    async fn one_vault_watch_serves_every_plugin_and_each_stops_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
        let mut openai = Client::connect(&relay.launch(), "openai-auth").await;
        let first = anthropic.watch("auth.watch_scoped").await;
        let second = openai.watch("auth.watch_scoped").await;
        eventually("both plugins watch", || {
            relay.shared().watching(Service::Claustrum) == 2
        })
        .await;
        assert_eq!(vault.open_watches(Service::Claustrum), 1);
        assert_eq!(
            vault.sent(Service::Claustrum, "auth.watch_scoped"),
            [json!({"method": "auth.watch_scoped", "params": {}})]
        );
        vault.notify(Service::Claustrum, NOTICES[0]);
        for (client, id) in [(&mut anthropic, first), (&mut openai, second)] {
            assert_eq!(
                client.line().await.unwrap(),
                format!(r#"{{"id":{id},"notice":{}}}"#, NOTICES[0])
            );
        }
        // One plugin stopping leaves the other's watch running.
        anthropic.stop(first).await;
        eventually("one plugin watches", || {
            relay.shared().watching(Service::Claustrum) == 1
        })
        .await;
        vault.notify(Service::Claustrum, NOTICES[1]);
        assert_eq!(
            openai.line().await.unwrap(),
            format!(r#"{{"id":{second},"notice":{}}}"#, NOTICES[1])
        );
        assert_eq!(vault.open_watches(Service::Claustrum), 1);
        // A plugin starting its watch now gets the newest notice at once.
        let late = anthropic.watch("auth.watch_scoped").await;
        assert_eq!(
            anthropic.line().await.unwrap(),
            format!(r#"{{"id":{late},"notice":{}}}"#, NOTICES[1])
        );
        assert_eq!(vault.opened.lock().unwrap().len(), 1);
        // The last one to stop closes the vault's watch.
        anthropic.stop(late).await;
        openai.stop(second).await;
        eventually("the vault watch closes", || {
            vault.open_watches(Service::Claustrum) == 0
        })
        .await;
    }

    #[tokio::test]
    async fn a_lost_vault_watch_is_transport_lost_to_every_plugin() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        for end in [End::Lost, End::Ended] {
            let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
            let mut claustrum = Client::connect(&relay.launch(), "claustrum-auth").await;
            let first = anthropic.watch("auth.watch_scoped").await;
            let second = claustrum.watch("auth.watch_scoped").await;
            eventually("both watch", || {
                relay.shared().watching(Service::Claustrum) == 2
            })
            .await;
            vault.notify(Service::Claustrum, NOTICES[0]);
            anthropic.event().await;
            claustrum.event().await;
            vault.end_watches(Service::Claustrum, end.clone());
            for (client, id) in [(&mut anthropic, first), (&mut claustrum, second)] {
                assert_eq!(
                    client.event().await,
                    json!({"id": id, "end": {"kind": "transport_lost"}}),
                    "{end:?}"
                );
            }
        }
        // A refusal ends it with the vault's own reply.
        let mut client = Client::connect(&relay.launch(), "openai-auth").await;
        let id = client.watch("auth.watch_scoped").await;
        eventually("it watches", || vault.open_watches(Service::Claustrum) == 1).await;
        vault.end_watches(
            Service::Claustrum,
            End::Reply(NOT_FOUND.as_bytes().to_vec()),
        );
        assert_eq!(
            client.event().await,
            json!({"id": id, "end": {"kind": "refused", "reply": serde_json::from_str::<Value>(NOT_FOUND).unwrap()}})
        );
        // A vault unreachable at open is transport_lost too.
        vault.set_unreachable(true);
        let id = client.watch("auth.watch_scoped").await;
        assert_eq!(
            client.event().await,
            json!({"id": id, "end": {"kind": "transport_lost"}})
        );
    }

    #[tokio::test]
    async fn usage_reads_and_notices_keep_only_the_plugins_accounts() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let usage: Value = serde_json::from_str(USAGE).unwrap();
        let entries = |reply: &str| -> Vec<Value> {
            serde_json::from_str::<Value>(reply).unwrap()["result"]
                .as_array()
                .unwrap()
                .clone()
        };
        let mut anthropic = Client::connect(&relay.launch(), "anthropic-auth").await;
        let reply = anthropic.call("usage.get", json!({})).await.unwrap();
        // By account id, never by email.
        assert_eq!(entries(&reply), [usage["result"][0].clone()]);
        assert_eq!(
            serde_json::from_str::<Value>(&reply).unwrap()["completeProviders"],
            usage["completeProviders"]
        );
        let mut openai = Client::connect(&relay.launch(), "openai-auth").await;
        // By credential id.
        assert_eq!(
            entries(&openai.call("usage.get", json!({})).await.unwrap()),
            [usage["result"][1].clone()]
        );
        let mut claustrum = Client::connect(&relay.launch(), "claustrum-auth").await;
        assert!(entries(&claustrum.call("usage.get", json!({})).await.unwrap()).is_empty());
        assert_eq!(vault.sent(Service::Insula, "usage.get").len(), 3);

        // One insula watch for both; a notice goes only to the plugin whose account it
        // names, and one naming none goes to both.
        let first = anthropic.watch("usage.watch").await;
        let second = openai.watch("usage.watch").await;
        eventually("both watch", || {
            relay.shared().watching(Service::Insula) == 2
        })
        .await;
        assert_eq!(vault.open_watches(Service::Insula), 1);
        assert_eq!(
            vault.sent(Service::Insula, "usage.watch"),
            [json!({"method": "usage.watch"})]
        );
        let opening = r#"{"epoch":"e1","kind":"changed","seq":1}"#;
        let others = r#"{"account":"99999999-9999-4999-8999-999999999999","epoch":"e1","kind":"changed","provider":"claude","seq":2}"#;
        let mine = r#"{"account":"00000000-0000-4000-8000-000000000000","epoch":"e1","kind":"changed","provider":"claude","seq":3}"#;
        for notice in [opening, others, mine] {
            vault.notify(Service::Insula, notice);
        }
        assert_eq!(
            anthropic.line().await.unwrap(),
            format!(r#"{{"id":{first},"notice":{opening}}}"#)
        );
        assert_eq!(
            anthropic.line().await.unwrap(),
            format!(r#"{{"id":{first},"notice":{mine}}}"#)
        );
        assert_eq!(
            openai.line().await.unwrap(),
            format!(r#"{{"id":{second},"notice":{opening}}}"#)
        );
        vault.end_watches(Service::Insula, End::Refused("usage_watch_limit".into()));
        assert_eq!(
            openai.event().await,
            json!({"id": second, "end": {"kind": "refused", "code": "usage_watch_limit"}})
        );
    }

    #[tokio::test]
    async fn an_unreachable_vault_reads_as_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        vault.set_unreachable(true);
        for (op, params) in [
            ("credential.list_scoped", json!({})),
            (
                "credential.get_scoped",
                json!({"credential_id": "oauth:anthropic"}),
            ),
            ("usage.get", json!({})),
        ] {
            assert_eq!(
                client.call(op, params).await.unwrap_err(),
                "unavailable",
                "{op}"
            );
        }
    }

    #[tokio::test]
    async fn a_credential_added_since_the_last_listing_is_found() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        client
            .call("credential.list_scoped", json!({}))
            .await
            .unwrap();
        let added = r#"{"account_id":"22222222-2222-4222-8222-222222222222","auth_method":"oauth","categories":["anthropic-native","llm-provider"],"id":"oauth:anthropic:second","operations":["read"],"provider_ids":["anthropic"],"record_version":1,"refresh_adapter":"anthropic","serves":["anthropic"],"state":"active","type":"oauth"}"#;
        *vault.listing.lock().unwrap() =
            stand_in::listing().replacen("[", &format!("[{added},"), 1);
        vault.receipts.lock().unwrap().insert(
            "oauth:anthropic:second".into(),
            stand_in::receipt("oauth:anthropic:second"),
        );
        assert_eq!(
            client
                .call(
                    "credential.get_scoped",
                    json!({"credential_id": "oauth:anthropic:second"})
                )
                .await
                .unwrap(),
            stand_in::receipt("oauth:anthropic:second")
        );
    }

    #[tokio::test]
    async fn a_restart_closes_the_socket_and_the_next_start_takes_only_its_own_token() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let old = relay.launch();
        let mut client = Client::connect(&old, "anthropic-auth").await;
        let watch = client.watch("auth.watch_scoped").await;
        eventually("it watches", || vault.open_watches(Service::Claustrum) == 1).await;
        relay.shutdown();
        // The plugin hears its watch lost, then sees its connection closed, and the
        // vault's watch is closed.
        let mut seen = Vec::new();
        while let Some(line) = client.line().await {
            seen.push(line);
        }
        assert!(
            seen.iter()
                .all(|line| *line
                    == format!(r#"{{"end":{{"kind":"transport_lost"}},"id":{watch}}}"#)),
            "{seen:?}"
        );
        eventually("the vault watch closes", || {
            vault.open_watches(Service::Claustrum) == 0
        })
        .await;
        let (relay, _) = start(dir.path());
        let new = relay.launch();
        assert_eq!(new.address, old.address);
        assert_ne!(new.token, old.token);
        let mut stale = Client::open(&new.address).await;
        stale
            .send(json!({"token": old.token, "plugin": "anthropic-auth"}))
            .await;
        assert_eq!(stale.line().await, None);
        let mut client = Client::connect(&new, "anthropic-auth").await;
        assert!(client
            .call("credential.list_scoped", json!({}))
            .await
            .is_ok());
    }

    /// The canary for turning the relay on: one read through a running module's relay,
    /// with the live vault behind it. Give it the relay's address and token
    /// (`THALAMUS_VAULT_RELAY`, `THALAMUS_VAULT_RELAY_TOKEN`, as the OpenCode 2 server's
    /// launch environment carries them) and, optionally, the plugin to read as
    /// (`VAULT_RELAY_CANARY_PLUGIN`, `anthropic-auth` by default). It prints the share's
    /// credential ids and one receipt's record version and account, never material.
    #[tokio::test]
    #[ignore = "reads the live vault through a running module's relay"]
    async fn canary_reads_through_a_running_relay() {
        let variable = |name: &str| {
            std::env::var(name).unwrap_or_else(|_| panic!("set {name} to the running relay's"))
        };
        let launch = Launch {
            address: variable(ADDRESS_ENV),
            token: variable(TOKEN_ENV),
        };
        let plugin =
            std::env::var("VAULT_RELAY_CANARY_PLUGIN").unwrap_or_else(|_| "anthropic-auth".into());
        let mut client = Client::connect(&launch, &plugin).await;
        let listing = client
            .call("credential.list_scoped", json!({}))
            .await
            .expect("the relay answered the listing");
        let listed = cortexkit_claustrum_client::decode_list_scoped_reply(
            serde_json::from_str(&listing).unwrap(),
        )
        .expect("the vault listed the share");
        let ids: Vec<&str> = listed
            .credentials
            .iter()
            .map(|row| row.id.as_str())
            .collect();
        println!("{plugin}'s share: {ids:?}");
        let first = *ids.first().expect("the share holds a credential");
        let receipt = client
            .call(
                "credential.get_scoped",
                json!({"credential_id": first, "min_ttl_ms": 300000}),
            )
            .await
            .expect("the relay answered the read");
        let served = cortexkit_claustrum_client::decode_credential_reply(
            serde_json::from_str(&receipt).unwrap(),
        )
        .expect("the vault served the credential");
        println!(
            "{first}: record version {}, account {:?}",
            served.record_version, served.account_id
        );
    }

    #[tokio::test]
    async fn the_relay_asks_the_vault_only_what_the_design_allows() {
        let dir = tempfile::tempdir().unwrap();
        let (relay, vault) = start(dir.path());
        let mut client = Client::connect(&relay.launch(), "anthropic-auth").await;
        for op in [
            "credential.get",
            "credential.sign",
            "admin.enroll_approve",
            "auth.enroll_propose",
        ] {
            assert_eq!(
                client
                    .call(op, json!({"credential_id": "oauth:anthropic"}))
                    .await
                    .unwrap_err(),
                "unknown_method"
            );
        }
        assert!(vault.requests.lock().unwrap().is_empty());
    }
}
