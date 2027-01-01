//! Engram's `session-door` reached through the subc daemon as this module's attested
//! consumer. Engram admits only daemon-attested module callers. Without a registration
//! channel or fallback launch nonce, calls answer `caller_forbidden` before sending.
use super::discard::{Resolution, Resolver};
use super::door::{
    checked, fragment_error_code, fragment_method, fragment_process_changed, DoorError,
    FragmentCapability, Offsets, SpawnIdentity, Transport, FRAGMENT_BIND, FRAGMENT_DELETE,
    OFFSETS_WATCH,
};
use crate::native_tools::subc_route::{advertises, spawn_identity, CatalogCache};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, OnceLock,
    },
    time::Duration,
};
use subc_client_rs::{
    CallError, CallOptions, ConsumerOptions, RouteTargetPin, SubcConsumer, SubscribeOptions,
};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::watch;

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
    fragment_catalog: OnceLock<watch::Receiver<FragmentCapability>>,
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
            fragment_catalog: OnceLock::new(),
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
        // The fragment workers report their own retries; these aren't a stream outage.
        if matches!(method, FRAGMENT_BIND | FRAGMENT_DELETE) {
            return;
        }
        if fragment_method(method) {
            if let Err(error) = result {
                tracing::warn!(target: "agent_streams", method,
                    code = fragment_error_code(&error.code),
                    elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                    "session-door fragment call failed");
            }
            return;
        }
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

    fn fragment_catalog(&self) -> &watch::Receiver<FragmentCapability> {
        self.fragment_catalog.get_or_init(|| {
            let (source, catalog) = watch::channel(FragmentCapability::Unknown);
            tokio::spawn(follow_fragment_catalog(
                self.connection_file.clone(),
                self.upgrade.clone(),
                source,
            ));
            catalog
        })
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
    fn fragment_capability(&self) -> FragmentCapability {
        self.fragment_catalog().borrow().clone()
    }

    async fn fragment_capability_changed(&self, seen: &FragmentCapability) {
        let mut catalog = self.fragment_catalog().clone();
        if catalog.wait_for(|current| current != seen).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        self.call_session(method, params, None).await
    }

    async fn call_fragment(
        &self,
        engram: &SpawnIdentity,
        method: &str,
        params: Value,
    ) -> Result<Value, DoorError> {
        self.call_session(method, params, Some(engram)).await
    }

    async fn follow_offsets(
        &self,
        container: &str,
        notice: &(dyn Fn(Offsets) + Send + Sync),
    ) -> DoorError {
        self.follow_session_offsets(container, notice).await
    }
}

impl SubcDoor {
    async fn call_session(
        &self,
        method: &str,
        params: Value,
        engram: Option<&SpawnIdentity>,
    ) -> Result<Value, DoorError> {
        // Never fall back to an unattested consumer: Engram refuses every other caller.
        if !self.attested {
            return Err(DoorError::new(
                "caller_forbidden",
                "no launch nonce: the module can't attest a session-door call",
            ));
        }
        if fragment_method(method) != engram.is_some() {
            return Err(fragment_process_changed());
        }
        let fragment = engram.map(|engram| {
            (
                self.upgrade.generation(),
                FragmentCapability::Provided(engram.clone()),
            )
        });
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
                    let fragment = fragment.as_ref();
                    async move {
                        // A replay of a fragment call needs a fresh decision after reconnect.
                        if fragment.is_some_and(|(generation, capability)| {
                            self.upgrade.cut_off(*generation)
                                || self.fragment_capability() != *capability
                        }) {
                            return Err(crate::runner::daemon_upgrade::transport_unavailable(
                                "Engram's fragment capability changed",
                            ));
                        }
                        let consumer = self.consumer().await?;
                        if fragment.is_some_and(|(generation, capability)| {
                            self.upgrade.cut_off(*generation)
                                || self.fragment_capability() != *capability
                        }) {
                            return Err(crate::runner::daemon_upgrade::transport_unavailable(
                                "Engram's fragment capability changed",
                            ));
                        }
                        let target = RouteTarget::InternalService {
                            module_id: "engram".into(),
                            service_id: "session-door".into(),
                        };
                        let identity = BindIdentity::new(crate::MODULE_ID, "agent-streams");
                        let options = CallOptions {
                            timeout: budget,
                            ..CallOptions::default()
                        };
                        if let Some(engram) = engram {
                            // The SDK can reopen a route before resending. Pin the target so a
                            // replacement cannot receive a fragment call before the catalog
                            // reports whether it supports fragments.
                            let pin = RouteTargetPin {
                                incarnation: engram.incarnation.clone(),
                                spawn: engram.spawn,
                            };
                            consumer
                                .call_with_target_pin(target, identity, pin, body, options)
                                .await
                        } else {
                            consumer.call(target, identity, body, options).await
                        }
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

    async fn follow_session_offsets(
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

fn fragment_capability(catalog: &Value) -> FragmentCapability {
    let Some(rows) = catalog["modules"].as_array() else {
        return FragmentCapability::Unknown;
    };
    let Some(row) = rows.iter().find(|row| row["module_id"] == "engram") else {
        return FragmentCapability::Absent;
    };
    if !advertises(row, "session-fragments/v1") {
        return FragmentCapability::Absent;
    }
    match spawn_identity(row) {
        Some((incarnation, spawn)) => FragmentCapability::Provided(SpawnIdentity {
            incarnation: incarnation.into(),
            spawn,
        }),
        None => FragmentCapability::Unknown,
    }
}

async fn follow_fragment_catalog(
    connection: PathBuf,
    upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    source: watch::Sender<FragmentCapability>,
) {
    let cache = CatalogCache::default();
    loop {
        let ready = tokio::select! {
            _ = source.closed() => return,
            ready = upgrade.ready() => ready,
        };
        if !ready {
            return;
        }
        let generation = upgrade.generation();
        let follow = async {
            let Ok(mut catalog) = cache.watch_generation(&connection, generation).await else {
                return;
            };
            loop {
                let capability = catalog.borrow_and_update().as_ref().map_or(
                    FragmentCapability::Unknown,
                    |snapshot| match snapshot {
                        Ok(catalog) => fragment_capability(catalog),
                        Err(_) => FragmentCapability::Unknown,
                    },
                );
                source.send_if_modified(|current| {
                    if *current == capability {
                        return false;
                    }
                    *current = capability;
                    true
                });
                if catalog.changed().await.is_err() {
                    break;
                }
            }
        };
        tokio::select! {
            _ = source.closed() => return,
            _ = upgrade.generation_ended(generation) => {},
            _ = follow => {},
        }
        source.send_replace(FragmentCapability::Unknown);
        tokio::select! {
            _ = source.closed() => return,
            _ = tokio::time::sleep(Duration::from_secs(5)) => {},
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

/// A result or refusal returned inside the session door reply.
fn reply_result(method: &str, reply: &[u8]) -> Result<Value, DoorError> {
    let mut value: Value =
        serde_json::from_slice(reply).map_err(|error| DoorError::malformed(method, error))?;
    if let Some(result) = value.get_mut("result") {
        return Ok(result.take());
    }
    let error = value
        .get("error")
        // The held-fragment replies also carry a refusal body directly.
        .or_else(|| {
            matches!(
                method,
                "session.fragments" | "session.fragment_read" | "session.fragment_drop"
            )
            .then_some(&value)
        })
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
    fn fragments_catalog_requires_engrams_own_capability_and_spawn_identity() {
        let another = json!({"module_id":"another-module", "incarnation":"other", "spawn":8,
            "capabilities":{"provides":["session-fragments/v1"]}});
        let mut engram = json!({"module_id":"engram", "incarnation":"backup", "spawn":3,
            "capabilities":{"requires":["session-fragments/v1"], "provides":["session-fragments/v2"]}});
        assert_eq!(
            fragment_capability(&json!({"modules":[another, engram]})),
            FragmentCapability::Absent
        );
        engram["capabilities"]["provides"] = json!(["session-fragments/v1"]);
        assert_eq!(
            fragment_capability(&json!({"modules":[engram]})),
            FragmentCapability::Provided(SpawnIdentity {
                incarnation: "backup".into(),
                spawn: 3,
            })
        );
        engram["spawn"] = Value::Null;
        assert_eq!(
            fragment_capability(&json!({"modules":[engram]})),
            FragmentCapability::Unknown
        );
        assert_eq!(
            fragment_capability(&Value::Null),
            FragmentCapability::Unknown
        );
    }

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

    #[test]
    fn fragments_keep_bare_refusal_codes_and_details() {
        for (reply, code) in [
            (
                br#"{"code":"not_bound","message":"not_bound"}"#.as_slice(),
                "not_bound",
            ),
            (
                br#"{"code":"deletion_unknown","message":"deletion_unknown"}"#.as_slice(),
                "deletion_unknown",
            ),
            (
                br#"{"code":"fragment_gone","message":"fragment_gone"}"#.as_slice(),
                "fragment_gone",
            ),
        ] {
            let refused = reply_result("session.fragment_read", reply).unwrap_err();
            assert_eq!(refused.code, code);
            assert_eq!(refused.message, code);
        }
        let out_of_range = reply_result(
            "session.fragment_read",
            br#"{"code":"offset_out_of_range","message":"offset_out_of_range","detail":{"streamEnd":6}}"#,
        ).unwrap_err();
        assert_eq!(out_of_range.code, "offset_out_of_range");
        assert_eq!(out_of_range.detail_u64("streamEnd"), Some(6));
    }

    #[test]
    fn fragment_refusal_logs_never_include_service_supplied_text() {
        let text = super::super::tests::capture_log(|| {
            let door = SubcDoor::new("unused.json".into(), None);
            for code in ["unavailable", "/private/refusal-code"] {
                door.report(
                    "session.fragment_read",
                    &json!({"sessionRef":"/private/request"}),
                    Duration::from_millis(27),
                    &Err(DoorError {
                        code: code.into(),
                        message: "/private/message".into(),
                        detail: Some(json!({"path":"/private/detail"})),
                    }),
                );
            }
        });
        assert_eq!(text.matches("session-door fragment call failed").count(), 2);
        assert!(text.contains("elapsed_ms=27"));
        assert!(!text.contains("/private/"));
    }

    #[tokio::test]
    async fn fragment_call_pins_the_route_even_when_the_catalog_has_not_seen_the_replacement() {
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
        let door = SubcDoor::attested_for_test(path);
        let old = SpawnIdentity {
            incarnation: "backup".into(),
            spawn: 1,
        };
        let (_catalog, seen) = watch::channel(FragmentCapability::Provided(old.clone()));
        door.fragment_catalog.set(seen).unwrap();
        let attempts = std::cell::Cell::new(0);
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
            while let Some(request) = read_frame(&mut io).await.unwrap() {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                let (ty, reply) = if request.header.channel == 41 {
                    assert_eq!(attempts.get(), 1, "the replacement must receive no call");
                    assert_eq!(body["method"], "session.fragments");
                    (
                        FrameType::Error,
                        json!({"code":"module_reloading", "message":"old Engram is stopping"}),
                    )
                } else if body["op"] == "server.describe" {
                    (
                        FrameType::Response,
                        json!({"op":"server.describe", "protocol_ver":request.header.ver,
                        "subc_ops":[], "capabilities":["route-open-expect-target/v1"], "connected_clients":1}),
                    )
                } else {
                    assert_eq!(body["op"], "route.open");
                    assert_eq!(
                        body["expect_target"],
                        json!({"incarnation":"backup", "spawn":1})
                    );
                    attempts.set(attempts.get() + 1);
                    match attempts.get() {
                        1 => (
                            FrameType::Response,
                            json!({"op":"route.open", "route_channel":41,
                            "route_epoch":2, "request_window":32, "watch_window":24}),
                        ),
                        2 => (
                            FrameType::Error,
                            json!({"code":"target_changed", "message":"replacement spawn has no fragments"}),
                        ),
                        _ => panic!("the call must not reopen against a replacement"),
                    }
                };
                let flags = Flags::new(false, Priority::Interactive, false);
                let flags = if ty == FrameType::Error {
                    flags.with_daemon_origin()
                } else {
                    flags
                };
                let reply = Frame::build_with_version(
                    request.header.ver,
                    ty,
                    flags,
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                    serde_json::to_vec(&reply).unwrap(),
                )
                .unwrap();
                write_frame(&mut io, &reply).await.unwrap();
            }
        };
        let ask = door.call_fragment(&old, "session.fragments", json!({"after":null}));
        let error = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = ask => result.unwrap_err(),
                () = serve => panic!("the route closed before the fragment request ended"),
            }
        })
        .await
        .unwrap();
        assert_eq!(error.code, "unavailable");
        assert_eq!(
            attempts.get(),
            2,
            "the retry must keep the original Engram pin"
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
