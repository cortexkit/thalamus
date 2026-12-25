//! Engram's `session-door` reached through the subc daemon as this module's attested
//! consumer. Engram admits only daemon-attested module callers. Without a registration
//! channel or fallback launch nonce, calls answer `caller_forbidden` before sending.
use super::discard::{Resolution, Resolver};
use super::door::{checked, DoorError, Offsets, Transport, OFFSETS_WATCH};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer, SubscribeOptions};
use subc_protocol::{BindIdentity, RouteTarget};

/// Reply deadline for every door method but `session.cover`.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Reply deadline for `session.cover`. Cover uploads everything admitted before it
/// answers, and a first fill covers up to the first-fill window at once: Engram's direct
/// fold of a 1 GiB window can take several minutes.
pub const COVER_TIMEOUT: Duration = Duration::from_secs(20 * 60);

/// Longest message kept from a failure, so one odd failure can't flood the log.
const TEXT_LIMIT: usize = 512;

pub fn call_timeout(method: &str) -> Duration {
    match method {
        "session.cover" => COVER_TIMEOUT,
        _ => CALL_TIMEOUT,
    }
}

pub struct SubcDoor {
    connection_file: PathBuf,
    attested: bool,
    consumer: tokio::sync::Mutex<Option<Arc<SubcConsumer>>>,
    unavailable: AtomicBool,
    upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
}

impl SubcDoor {
    pub fn new(connection_file: PathBuf, nonce: Option<&subc_os::LaunchNonce>) -> Self {
        Self::with_upgrade(connection_file, nonce, Default::default())
    }

    pub fn with_upgrade(
        connection_file: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Self {
        Self {
            connection_file,
            attested: nonce.is_some() || subc_os::registration_channel::supervised(),
            consumer: tokio::sync::Mutex::new(None),
            unavailable: AtomicBool::new(false),
            upgrade,
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(super) fn attested_for_test(connection_file: PathBuf) -> Self {
        Self {
            attested: true,
            ..Self::new(connection_file, None)
        }
    }

    async fn consumer(&self) -> Result<Arc<SubcConsumer>, CallError> {
        let mut slot = self.consumer.lock().await;
        if let Some(consumer) = slot.as_ref() {
            return Ok(consumer.clone());
        }
        let consumer = Arc::new(
            SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                .await
                .map_err(|error| {
                    crate::runner::daemon_upgrade::transport_unavailable(format!(
                        "daemon connect: {error}"
                    ))
                })?,
        );
        *slot = Some(consumer.clone());
        Ok(consumer)
    }

    fn report(
        &self,
        method: &str,
        params: &Value,
        elapsed: Duration,
        result: &Result<Value, DoorError>,
    ) {
        match result {
            Err(error) if error.code == "unavailable" => {
                if !self.unavailable.swap(true, Ordering::Relaxed) {
                    tracing::info!(target: "agent_streams", reason = %error.message,
                        "session-door unavailable; retrying in the background");
                }
            }
            // Engram answers `lease_acquiring` at once while it takes the stream's lease,
            // as designed, and the caller logs its retry; it is no failure to warn about.
            Err(error)
                if error.code == "lease_acquiring"
                    || super::refusals::ownership_stop(&error.code) =>
            {
                self.unavailable.store(false, Ordering::Relaxed);
            }
            result => {
                self.unavailable.store(false, Ordering::Relaxed);
                if let Err(error) = result {
                    log_failure(method, params, elapsed, error);
                }
            }
        }
    }
    pub(crate) async fn entorhinal(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        let body = json!({"method": method, "params": params})
            .to_string()
            .into_bytes();
        let reply = self
            .upgrade
            .replay(
                crate::runner::daemon_upgrade::Budget::Attempt(CALL_TIMEOUT),
                true,
                |budget| {
                    let body = body.clone();
                    async move {
                        self.consumer()
                            .await?
                            .call(
                                RouteTarget::ManagementSurface {
                                    module_id: "entorhinal".into(),
                                },
                                BindIdentity::new(crate::MODULE_ID, ""),
                                body,
                                CallOptions {
                                    timeout: budget,
                                    ..CallOptions::default()
                                },
                            )
                            .await
                    }
                },
            )
            .await
            .map_err(|error| call_failure(&error))?;
        reply_result(method, &reply)
    }
}

#[async_trait::async_trait]
impl Resolver for SubcDoor {
    async fn resolve(&self, agent: &str) -> Result<Resolution, DoorError> {
        self.entorhinal("agent.resolve", json!({"agent_id": agent}))
            .await
            .map(|result| Resolution::from_result(&result))
    }

    async fn fleet(&self) -> Result<Value, DoorError> {
        self.entorhinal("agent.fleet_identity", json!({})).await
    }

    async fn watch_fleet(
        &self,
        token: Option<String>,
        notices: tokio::sync::mpsc::Sender<Value>,
    ) -> Result<(), DoorError> {
        let params = token.map_or_else(|| json!({}), |token| json!({"token":token}));
        self.watch_entorhinal("agent.fleet_identity_watch", params, notices)
            .await
    }
}

#[async_trait::async_trait]
impl super::bring_back::Residence for SubcDoor {
    async fn residence(&self, session: &str) -> Result<Value, DoorError> {
        let params = json!({"runner": crate::MODULE_ID, "session": session});
        self.entorhinal("agent.session_residence", params).await
    }

    async fn watch(&self, changed: &tokio::sync::Notify) -> Result<(), DoorError> {
        let (notices, mut heard) = tokio::sync::mpsc::channel(1);
        let watch = self.watch_entorhinal("agent.where_watch", json!({}), notices);
        let hear = async {
            while heard.recv().await.is_some() {
                changed.notify_one();
            }
        };
        tokio::join!(watch, hear).0
    }
}

impl SubcDoor {
    async fn watch_entorhinal(
        &self,
        method: &str,
        params: Value,
        notices: tokio::sync::mpsc::Sender<Value>,
    ) -> Result<(), DoorError> {
        let body = json!({"method":method, "params":params})
            .to_string()
            .into_bytes();
        let mut subscription = self
            .upgrade
            .replay(
                crate::runner::daemon_upgrade::Budget::Attempt(CALL_TIMEOUT),
                true,
                |budget| {
                    let body = body.clone();
                    async move {
                        self.consumer()
                            .await?
                            .subscribe(
                                RouteTarget::ManagementSurface {
                                    module_id: "entorhinal".into(),
                                },
                                BindIdentity::new(crate::MODULE_ID, ""),
                                body,
                                SubscribeOptions {
                                    route_open_timeout: budget,
                                    ..SubscribeOptions::default()
                                },
                            )
                            .await
                    }
                },
            )
            .await
            .map_err(|error| call_failure(&error))?;
        while let Some(bytes) = subscription.events().recv().await {
            let notice =
                serde_json::from_slice(&bytes).map_err(|why| DoorError::malformed(method, why))?;
            if notices.send(notice).await.is_err() {
                return Ok(());
            }
        }
        subscription
            .closed()
            .await
            .map_err(|error| call_failure(&error))
    }
}

#[async_trait::async_trait]
impl Transport for SubcDoor {
    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        // Never fall back to an unattested consumer: Engram refuses every other caller.
        if !self.attested {
            return Err(DoorError::new(
                "caller_forbidden",
                "no launch nonce: the module can't attest a session-door call",
            ));
        }
        let started = std::time::Instant::now();
        let result = async {
            use crate::runner::daemon_upgrade::Budget;
            let body = serde_json::to_vec(&json!({"method": method, "params": params}))
                .map_err(|error| DoorError::new("unavailable", error.to_string()))?;
            // Door writes identify their position by offset. An answer lost in the
            // upgrade can be replayed; offset reconciliation still verifies the bytes.
            let reply = self
                .upgrade
                .replay(Budget::Attempt(call_timeout(method)), true, |budget| {
                    let body = body.clone();
                    async move {
                        self.consumer()
                            .await?
                            .call(
                                RouteTarget::InternalService {
                                    module_id: "engram".into(),
                                    service_id: "session-door".into(),
                                },
                                BindIdentity::new(crate::MODULE_ID, "agent-streams"),
                                body,
                                CallOptions {
                                    timeout: budget,
                                    ..CallOptions::default()
                                },
                            )
                            .await
                    }
                })
                .await
                .map_err(|error| call_failure(&error))?;
            reply_result(method, &reply)
        }
        .await;
        self.report(method, &params, started.elapsed(), &result);
        result
    }

    async fn follow_offsets(
        &self,
        container: &str,
        notice: &(dyn Fn(Offsets) + Send + Sync),
    ) -> DoorError {
        if !self.attested {
            return DoorError::new(
                "caller_forbidden",
                "no launch nonce: the module can't attest an offsets watch",
            );
        }
        let result = self
            .upgrade
            .replay(
                crate::runner::daemon_upgrade::Budget::Attempt(CALL_TIMEOUT),
                true,
                |budget| async move {
                    // The target, bind identity and scope stay the same across sessionRefs
                    // so the consumer multiplexes watches on one management route.
                    self.consumer()
                        .await?
                        .subscribe(
                            RouteTarget::ManagementSurface {
                                module_id: "engram".into(),
                            },
                            BindIdentity::new(crate::MODULE_ID, "agent-streams"),
                            watch_body(container),
                            SubscribeOptions {
                                route_open_timeout: budget,
                                ..SubscribeOptions::default()
                            },
                        )
                        .await
                },
            )
            .await;
        let mut subscription = match result {
            Ok(subscription) => subscription,
            Err(error) => return call_failure(&error),
        };
        // Engram promises an initial snapshot, but the subscription API has no
        // reply deadline after sending. Bound the wait for just that first notice.
        let mut body = match tokio::time::timeout(CALL_TIMEOUT, subscription.events().recv()).await
        {
            Ok(body) => body,
            Err(_) => return DoorError::new("unavailable", "offsets watch sent no initial notice"),
        };
        while let Some(bytes) = body {
            match watch_notice(&bytes) {
                Ok(offsets) => notice(offsets),
                Err(error) => return error,
            }
            body = subscription.events().recv().await;
        }
        match subscription.closed().await {
            Ok(()) => DoorError::new("unavailable", "offsets watch ended"),
            Err(error) => call_failure(&error),
        }
    }
}

fn watch_body(container: &str) -> Vec<u8> {
    json!({"method": OFFSETS_WATCH, "params": {"sessionRef": container}})
        .to_string()
        .into_bytes()
}

fn watch_notice(bytes: &[u8]) -> Result<Offsets, DoorError> {
    let offsets = serde_json::from_slice(bytes)
        .map_err(|error| DoorError::malformed(OFFSETS_WATCH, error))?;
    checked(OFFSETS_WATCH, offsets)
}

/// A failed subc call as the door's error: Engram's own refusal keeps its code and
/// detail; anything else (the daemon refused the route, the call timed out) is
/// `unavailable`, which retries.
fn call_failure(error: &CallError) -> DoorError {
    if let Some(body) = error.route_open_refusal() {
        return DoorError::new(
            "unavailable",
            truncated(&format!("{}: {}", body.code, body.message)),
        );
    }
    match error {
        CallError::Module(body) => DoorError {
            code: body.code.clone(),
            detail: body.detail.clone(),
            message: truncated(&body.message),
        },
        other => DoorError::new("unavailable", truncated(&other.to_string())),
    }
}

/// The reply's `result`, or its `error` member as a refusal.
fn reply_result(method: &str, reply: &[u8]) -> Result<Value, DoorError> {
    let mut value: Value =
        serde_json::from_slice(reply).map_err(|error| DoorError::malformed(method, error))?;
    if let Some(result) = value.get_mut("result") {
        return Ok(result.take());
    }
    let error = value
        .get("error")
        .filter(|error| error["code"].is_string())
        .ok_or_else(|| DoorError::malformed(method, "neither a result nor an error"))?;
    Err(DoorError {
        code: error["code"].as_str().unwrap_or_default().to_owned(),
        detail: error.get("detail").cloned(),
        message: truncated(error["message"].as_str().unwrap_or_default()),
    })
}

fn truncated(text: &str) -> String {
    text.chars().take(TEXT_LIMIT).collect()
}

/// A warning for a door refusal other than `unavailable`. The request's
/// `bytes` are reduced to a count: payloads never reach the log.
fn log_failure(method: &str, params: &Value, elapsed: Duration, error: &DoorError) {
    let container = params.get("sessionRef").and_then(|value| value.as_str());
    let from_offset = params.get("fromOffset").and_then(|value| value.as_u64());
    let byte_count = params
        .get("bytes")
        .and_then(|value| value.as_str())
        .map(|hex| hex.len() as u64 / 2);
    tracing::warn!(
        target: "agent_streams",
        method,
        container,
        from_offset,
        byte_count,
        elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        code = %error.code,
        detail = error.detail.as_ref().map(|detail| truncated(&detail.to_string())),
        error_message = %error.message,
        "session-door call failed"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entorhinal_agent_resolve_reply_fixtures() {
        for (fixture, expected) in [
            (
                json!({"status":"live", "gone":null, "merged_into":null}),
                Resolution::Live,
            ),
            (
                json!({"status":"retired", "gone":{"at":123, "reason":"deleted"}, "merged_into":null}),
                Resolution::Deleted,
            ),
            (
                json!({"status":"merged", "gone":{"at":123, "into_agent_id":"agent_new", "reason":"merged"}, "merged_into":"agent_new"}),
                Resolution::Merged,
            ),
            (json!({"status":"unknown"}), Resolution::Unknown),
            (
                json!({"status":"live", "gone":{"reason":"deleted"}}),
                Resolution::Unknown,
            ),
            (
                json!({"status":"retired", "gone":{"reason":true}}),
                Resolution::Unknown,
            ),
        ] {
            let reply = json!({"result": {"generation":5, "incarnation":"fixture"}});
            let mut reply = reply;
            reply["result"]
                .as_object_mut()
                .unwrap()
                .extend(fixture.as_object().unwrap().clone());
            let result = reply_result("agent.resolve", reply.to_string().as_bytes()).unwrap();
            assert_eq!(Resolution::from_result(&result), expected);
        }
    }

    /// Engram's own recording of what it answers about a chat's stream.
    #[test]
    fn engrams_recorded_status_answers_are_read_as_what_they_say() {
        use crate::agent_streams::door::{Place, Status};
        let samples: serde_json::Map<String, Value> = serde_json::from_str(include_str!(
            "../../test-vectors/engram-session-status-v1/samples.json"
        ))
        .unwrap();
        let mut read = Vec::new();
        for (name, sample) in &samples {
            let mut frame = sample["reply"].clone();
            if let Some(error) = sample.get("error") {
                frame = json!({ "error": error });
            }
            let method = sample["method"].as_str().unwrap();
            assert_eq!(method, "session.status", "{name}");
            let status: Result<Status, _> = reply_result(method, frame.to_string().as_bytes())
                .map(|result| serde_json::from_value(result).unwrap());
            read.push((
                name.as_str(),
                status
                    .map(|it| (it.place, it.in_use, it.computer_name))
                    .map_err(|error| error.code),
            ));
        }
        let place =
            |place, in_use, name: Option<&str>| Ok((place, in_use, name.map(str::to_owned)));
        assert_eq!(
            read,
            [
                (
                    "another_computer",
                    place(Place::AnotherComputer, false, Some("Studio"))
                ),
                (
                    "another_computer_in_use",
                    place(Place::AnotherComputer, true, Some("Studio"))
                ),
                (
                    "another_computer_without_name",
                    place(Place::AnotherComputer, false, None)
                ),
                ("backup_off", place(Place::None, false, None)),
                ("cloud_unreachable", Err("unavailable".to_owned())),
                ("free", place(Place::Free, false, None)),
                ("free_in_use", place(Place::Free, true, None)),
                ("moved_away", place(Place::MovedAway, false, None)),
                ("none", place(Place::None, false, None)),
                ("this_computer", place(Place::ThisComputer, false, None)),
            ]
        );
    }

    #[test]
    fn a_reply_error_member_keeps_engrams_code_and_detail() {
        let refused = reply_result(
            "session.admit",
            br#"{"error":{"code":"offset_mismatch","message":"m","detail":{"expectedOffset":7}}}"#,
        )
        .unwrap_err();
        assert_eq!(refused.code, "offset_mismatch");
        assert_eq!(refused.detail_u64("expectedOffset"), Some(7));
        assert_eq!(
            reply_result("session.admit", br#"{"result":{"a":1}}"#).unwrap(),
            json!({"a":1})
        );
        assert_eq!(
            reply_result("session.admit", b"not json").unwrap_err().code,
            "unavailable"
        );
    }

    #[tokio::test]
    async fn an_unattested_module_never_calls_the_door() {
        let door = SubcDoor::new("unused.json".into(), None);
        let refused = door
            .call("session.offsets", json!({"sessionRef": "00"}))
            .await
            .unwrap_err();
        assert_eq!(refused.code, "caller_forbidden");
        let refused = door.follow_offsets("00", &|_| unreachable!()).await;
        assert_eq!(refused.code, "caller_forbidden");
        assert!(door.consumer.lock().await.is_none());
    }

    #[tokio::test]
    async fn offsets_watch_uses_one_management_route_and_engram_bodies() {
        use subc_protocol::{Flags, Frame, FrameType, Priority};
        use subc_transport::{authenticate_server, connection_file, read_frame, write_frame};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("connection.json");
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let info = connection_file::ConnectionInfo {
            schema: 1,
            wire_version: Some(subc_protocol::PROTOCOL_VERSION),
            endpoints: vec![connection_file::Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: [7; 32].into(),
            daemon_id: [19; 16],
            pid: std::process::id(),
            daemon_ver: "0.53.0".into(),
        };
        connection_file::write_atomic(&path, &info).unwrap();
        let refs = ["00".repeat(16), "11".repeat(16)];
        let door = SubcDoor::attested_for_test(path);
        let serve = async {
            let (mut io, _) = listener.accept().await.unwrap();
            authenticate_server(
                &mut io,
                &info.key,
                &info.daemon_id,
                &info.daemon_ver,
                Duration::from_secs(3),
            )
            .await
            .unwrap();
            let mut route_opened = false;
            let mut seen = std::collections::BTreeSet::new();
            let flags = Flags::new(false, Priority::Interactive, false);
            while seen.len() < refs.len() {
                let request = read_frame(&mut io).await.unwrap().unwrap();
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                let (channel, epoch, corr) = (
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                );
                let send = |ty, body: Value| {
                    Frame::build_with_version(
                        request.header.ver,
                        ty,
                        flags,
                        channel,
                        epoch,
                        corr,
                        serde_json::to_vec(&body).unwrap(),
                    )
                    .unwrap()
                };
                if channel == 0 {
                    let reply = if body["op"] == "server.describe" {
                        json!({"op":"server.describe", "protocol_ver":request.header.ver,
                            "subc_ops":[], "capabilities":[], "connected_clients":1})
                    } else {
                        assert_eq!(body["op"], "route.open");
                        assert!(!route_opened, "both subscriptions should share a route");
                        assert_eq!(
                            body["target"],
                            json!({"kind":"management_surface","module_id":"engram"})
                        );
                        assert_eq!(
                            body["identity"],
                            serde_json::to_value(BindIdentity::new(
                                crate::MODULE_ID,
                                "agent-streams"
                            ))
                            .unwrap()
                        );
                        assert!(body["scope"].is_null());
                        route_opened = true;
                        json!({"op":"route.open", "route_channel":41, "route_epoch":2,
                            "request_window":32, "watch_window":24})
                    };
                    write_frame(&mut io, &send(FrameType::Response, reply))
                        .await
                        .unwrap();
                    continue;
                }
                assert_eq!((channel, epoch), (41, 2));
                assert!(request.header.flags.is_subscription());
                let session_ref = body["params"]["sessionRef"].as_str().unwrap();
                assert!(refs.iter().any(|expected| expected == session_ref));
                assert_eq!(
                    body,
                    json!({"method":"session.offsets_watch", "params":{"sessionRef":session_ref}})
                );
                assert!(seen.insert(session_ref.to_owned()));
                write_frame(
                    &mut io,
                    &send(
                        FrameType::StreamData,
                        json!({
                            "durableOffset":7, "cloudOffset":0, "cloudBackup":false,
                        }),
                    ),
                )
                .await
                .unwrap();
                let terminal = Frame::build_with_version(
                    request.header.ver,
                    FrameType::StreamEnd,
                    flags,
                    channel,
                    epoch,
                    corr,
                    vec![],
                )
                .unwrap();
                write_frame(&mut io, &terminal).await.unwrap();
            }
        };
        let check = |container: String| {
            let door = &door;
            async move {
                let notices = std::sync::Mutex::new(Vec::new());
                let end = door
                    .follow_offsets(&container, &|offsets| notices.lock().unwrap().push(offsets))
                    .await;
                assert_eq!(end.message, "offsets watch ended");
                assert_eq!(
                    notices.into_inner().unwrap(),
                    [Offsets {
                        durable_offset: 7,
                        cloud_offset: 0,
                        cloud_backup: false,
                    }]
                );
            }
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(serve, check(refs[0].clone()), check(refs[1].clone()));
        })
        .await
        .unwrap();
    }

    #[test]
    fn cover_waits_longer_than_every_other_method() {
        assert_eq!(call_timeout("session.cover"), COVER_TIMEOUT);
        assert_eq!(call_timeout("session.admit"), CALL_TIMEOUT);
    }
}
