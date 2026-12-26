//! The relay's channel and what it answers.
//!
//! The channel is a Unix domain socket, `vault-relay/relay.sock` in the module's data
//! folder: the folder is made owner-only (0700) and the socket 0600, so only this user
//! can connect. A data folder whose path is too long for a socket gets one with a short path
//! instead ([`super::place`]). On Windows it is a named pipe that admits only the current user's SID
//! and refuses remote clients. Never loopback TCP.
//!
//! A connection must present a valid launch token first; otherwise it closes without an
//! answer. The launch's allowlist decides whether the connection's named plugin may make
//! requests. Revoking the token also closes all of its existing connections.
//!
//! The protocol is one JSON object per line. A connection opens with
//! `{"token", "plugin"}`, the plugin's id ([`super::share::Plugin`]), and is answered
//! `{"ready": true}`. Then, each with an `id` the plugin picks:
//!
//! - `{"id", "op", "params"}`: `op` is `credential.list_scoped`,
//!   `credential.get_scoped`, `credential.status`, `credential.report_auth_failure`,
//!   `credential.report_condition`, `credential.clear_condition`, `usage.report_scoped`
//!   or `usage.get`. The answer is `{"id", "reply"}`, the reply
//!   body exactly as the vault or insula wrote it (a listing or a usage read keeps only
//!   the plugin's share), or `{"id", "error": {"code"}}` when there was none: the vault
//!   answered on its error lane with that code, or couldn't be reached (`unavailable`).
//! - `{"id", "op": "auth.watch_scoped" | "usage.watch"}` starts the plugin's watch:
//!   `{"id", "notice"}` per notice, as the service sent it (insula's numbered for the
//!   plugin, [`UsageNumbering`]), then `{"id", "end"}` naming
//!   how the shared watch ended ([`super::fanout::Ending`]). `{"id", "stop": true}` stops
//!   it.
//!
//! A request names only fields the relay reads; it never forwards an enrollment token or
//! anything else the plugin sends. Each request is answered as soon as the vault answers,
//! on its own task, so no request waits behind another.

use super::capability::{HostedRelay, Registry};
use super::fanout::{Ending, Event, Fanout, Subscription};
#[cfg(unix)]
use super::place::Place;
use super::share::{Plugin, Row};
use super::vault::{Failure, Service, Vault};
#[cfg(windows)]
use super::windows::Endpoint;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio::time::Instant;

/// How long a new connection has to name its token and plugin.
const HELLO_WITHIN: Duration = Duration::from_secs(5);
/// The longest line a plugin may send. A usage reading is at most 15,360 bytes.
const MAX_LINE: usize = 256 * 1024;
/// How long a listing decides shares before it is read again.
const LISTING_FRESH_FOR: Duration = Duration::from_secs(60);

/// The `credential.list_scoped` request, with no parameters: the module lists as itself,
/// with no enrollment token.
pub(crate) const LIST_REQUEST: &[u8] = br#"{"method":"credential.list_scoped","params":{}}"#;
/// Claustrum's refusal payload for a credential the caller may not read. The relay uses
/// it for out-of-share lookups so a plugin cannot distinguish a withheld credential
/// from one that does not exist.
pub const NOT_FOUND: &str = r#"{"result":{"error":{"class":"permanent","code":"not_found"}}}"#;
/// The refusal for `credential.report_auth_failure` and `credential.report_condition`:
/// not accepted, with the error beside it.
pub const REPORT_NOT_FOUND: &str =
    r#"{"result":{"accepted":false,"error":{"class":"permanent","code":"not_found"}}}"#;
/// The refusal for `credential.clear_condition`, from Claustrum's login condition vectors.
pub const CLEAR_CONDITION_NOT_FOUND: &str =
    r#"{"result":{"cleared":false,"error":{"class":"permanent","code":"not_found"}}}"#;
/// What `credential.status` answers for a credential id it doesn't resolve for the
/// caller: an ordinary status, with no id or version (the fixture's unresolved case).
pub const STATUS_NOT_FOUND: &str =
    r#"{"result":{"last_error_code":"not_found","lease_held":true,"ready":false}}"#;
/// No credential operation was forwarded: the vault's login list couldn't establish the share.
const SHARE_UNAVAILABLE: &str =
    r#"{"result":{"error":{"class":"transient","code":"share_unavailable"}}}"#;

/// What every connection shares: the vault, the listing that decides shares, and the
/// two watches.
pub(crate) struct Shared {
    vault: Arc<dyn Vault>,
    shares: Arc<Mutex<Shares>>,
    listing_read: tokio::sync::Mutex<()>,
    auth: Arc<Fanout>,
    usage: Arc<Fanout>,
}

#[derive(Default)]
struct Shares {
    listing: Option<Arc<Listing>>,
    /// A hint only while the watch that sent it is open.
    newest_view: Option<String>,
    /// Advance on watch loss so an outstanding read cannot restore an old listing.
    generation: u64,
}

/// One listing of the module's whole reach, as the shares are decided from it.
pub(crate) struct Listing {
    at: Instant,
    generation: u64,
    view: Option<String>,
    /// `None` when the vault refused the listing.
    pub(super) rows: Option<Vec<Row>>,
    /// False for a refusal or a listing with rows that could not be decoded.
    pub(super) complete: bool,
    refusal: Option<Vec<u8>>,
}

impl Listing {
    fn rows_of(&self, plugin: Plugin) -> impl Iterator<Item = &Row> {
        self.rows
            .iter()
            .flatten()
            .filter(move |row| plugin.shares(row))
    }

    fn holds(&self, plugin: Plugin, credential_id: &str) -> bool {
        self.rows_of(plugin).any(|row| row.id == credential_id)
    }

    fn undecided(&self) -> Answer {
        Answer::Reply(
            self.refusal
                .clone()
                .unwrap_or_else(|| SHARE_UNAVAILABLE.as_bytes().to_vec()),
        )
    }

    /// Whether one of `plugins` can use an active login for `provider`. A vault that names no
    /// state of a login says nothing against it.
    pub(super) fn has_login(&self, plugins: &[Plugin], provider: &str) -> bool {
        plugins.iter().any(|plugin| {
            self.rows_of(*plugin).any(|row| {
                row.state.as_deref().is_none_or(|state| state == "active")
                    && plugin.signs_in(row, provider)
            })
        })
    }

    /// The credential ids and account ids in `plugin`'s share.
    fn share(&self, plugin: Plugin) -> (HashSet<String>, HashSet<String>) {
        let mut ids = HashSet::new();
        let mut accounts = HashSet::new();
        for row in self.rows_of(plugin) {
            ids.insert(row.id.clone());
            if let Some(account) = row.account_id.as_ref().filter(|a| !a.is_empty()) {
                accounts.insert(account.clone());
            }
        }
        (ids, accounts)
    }
}

impl Shared {
    pub(crate) fn new(vault: Arc<dyn Vault>) -> Arc<Self> {
        let shares: Arc<Mutex<Shares>> = Arc::default();
        let watched = shares.clone();
        let auth = Fanout::new(
            Service::Claustrum,
            vault.clone(),
            Box::new(move |notice| {
                let mut shares = watched.lock().unwrap_or_else(|p| p.into_inner());
                let Some(body) = notice else {
                    shares.generation += 1;
                    shares.newest_view = None;
                    shares.listing = None;
                    return;
                };
                let view = serde_json::from_slice::<serde_json::Value>(body)
                    .ok()
                    .and_then(|notice| notice["view"].as_str().map(str::to_owned));
                if view.is_some() {
                    shares.newest_view = view;
                }
            }),
        );
        let usage = Fanout::new(Service::Insula, vault.clone(), Box::new(|_| {}));
        Arc::new(Self {
            vault,
            shares,
            listing_read: tokio::sync::Mutex::new(()),
            auth,
            usage,
        })
    }

    fn close(&self) {
        self.auth.close();
        self.usage.close();
    }

    /// One more watcher of the vault's notices on credentials, beside the plugins'.
    pub(super) fn watch_logins(&self) -> super::fanout::Subscription {
        self.auth.subscribe()
    }

    fn cached(&self) -> Option<Arc<Listing>> {
        self.shares().listing.clone()
    }

    fn shares(&self) -> std::sync::MutexGuard<'_, Shares> {
        self.shares.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn fresh(&self, listing: &Listing) -> bool {
        let shares = self.shares();
        listing.at.elapsed() < LISTING_FRESH_FOR
            && listing.generation == shares.generation
            && shares
                .newest_view
                .as_ref()
                .is_none_or(|view| listing.view.as_ref() == Some(view))
    }

    pub(super) fn has_no_login(&self, plugin: Plugin, provider: &str) -> bool {
        self.cached().is_some_and(|listing| {
            listing.complete
                && !listing
                    .rows_of(plugin)
                    .any(|row| plugin.signs_in(row, provider))
                && self.fresh(&listing)
        })
    }

    /// Whether the kept listing is current and has a login for `provider`.
    pub(super) fn has_current_login(&self, plugins: &[Plugin], provider: &str) -> bool {
        self.cached()
            .is_some_and(|listing| listing.has_login(plugins, provider) && self.fresh(&listing))
    }

    /// Keep the listing in `body` (a `credential.list_scoped` reply) for share decisions.
    fn remember(&self, body: &[u8], generation: u64) -> Option<Arc<Listing>> {
        let value: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
        let result = &value["result"];
        let refusal = result["error"].is_object().then(|| body.to_vec());
        let raw_rows = result["credentials"]
            .as_array()
            .filter(|_| refusal.is_none());
        let rows = raw_rows.map(|rows| {
            rows.iter()
                .filter_map(|row| serde_json::from_value::<Row>(row.clone()).ok())
                .collect::<Vec<_>>()
        });
        let listing = Arc::new(Listing {
            at: Instant::now(),
            generation,
            view: result["view"].as_str().map(str::to_owned),
            complete: rows
                .as_ref()
                .zip(raw_rows)
                .is_some_and(|(rows, raw)| rows.len() == raw.len()),
            rows,
            refusal,
        });
        let mut shares = self.shares();
        if generation != shares.generation {
            return None;
        }
        let known = shares.listing.as_ref().is_some_and(|last| !last.complete);
        if listing.rows.is_some() && !listing.complete && !known {
            tracing::warn!(target: "vault_relay",
                "the vault lists a login that this version can't read; no program gets it");
        }
        shares.listing = Some(listing.clone());
        Some(listing)
    }

    /// A listing read now, or by a read that started after this call did.
    pub(super) async fn read_listing(&self) -> Result<Arc<Listing>, Failure> {
        let asked = Instant::now();
        let _reading = self.listing_read.lock().await;
        if let Some(listing) = self.cached().filter(|listing| listing.at >= asked) {
            return Ok(listing);
        }
        loop {
            let generation = self.shares().generation;
            let body = self
                .vault
                .call(Service::Claustrum, LIST_REQUEST.to_vec())
                .await?;
            if let Some(listing) = self.remember(&body, generation) {
                return Ok(listing);
            }
        }
    }

    /// A listing fresh enough to decide shares by.
    async fn current_listing(&self) -> Result<Arc<Listing>, Failure> {
        match self.cached() {
            Some(listing) if listing.rows.is_some() && self.fresh(&listing) => Ok(listing),
            _ => self.read_listing().await,
        }
    }

    /// A positive share is usable only from the newest known listing. Read again on
    /// a miss so a credential shared since the last listing can also be found.
    async fn holds(&self, plugin: Plugin, credential_id: &str) -> Result<bool, Answer> {
        if self
            .cached()
            .is_some_and(|listing| listing.holds(plugin, credential_id) && self.fresh(&listing))
        {
            return Ok(true);
        }
        let listing = self.read_listing().await.map_err(from_failure)?;
        if self.fresh(&listing) {
            if listing.holds(plugin, credential_id) {
                return Ok(true);
            }
            if listing.complete {
                return Ok(false);
            }
        }
        Err(listing.undecided())
    }
}

/// A request line.
#[derive(Deserialize)]
struct Request {
    id: u64,
    #[serde(default)]
    op: Option<String>,
    #[serde(default)]
    params: Option<Box<RawValue>>,
    #[serde(default)]
    stop: bool,
}

/// The fields a credential request may name, as Claustrum's scoped requests name them.
/// Values pass on as written.
#[derive(Deserialize, Default)]
struct Params {
    #[serde(default)]
    credential_id: Option<Box<RawValue>>,
    #[serde(default)]
    min_ttl_ms: Option<Box<RawValue>>,
    #[serde(default, deserialize_with = "present_raw")]
    provider_status: Option<Box<RawValue>>,
    #[serde(default, deserialize_with = "present_raw")]
    record_version: Option<Box<RawValue>>,
    #[serde(default, deserialize_with = "present_raw")]
    reason: Option<Box<RawValue>>,
    #[serde(default, deserialize_with = "present_raw")]
    action_url: Option<Box<RawValue>>,
    #[serde(default)]
    reporter_source: Option<Box<RawValue>>,
    #[serde(default)]
    reading: Option<Box<RawValue>>,
}

/// What one request is answered with.
enum Answer {
    Reply(Vec<u8>),
    Error(String),
}

fn line(id: u64, answer: Answer) -> String {
    match answer {
        Answer::Reply(body) => match std::str::from_utf8(&body)
            .ok()
            .and_then(|text| serde_json::from_str::<&RawValue>(text).ok())
        {
            Some(raw) => format!(r#"{{"id":{id},"reply":{}}}"#, raw.get()),
            None => line(id, Answer::Error("invalid_response".into())),
        },
        Answer::Error(code) => serde_json::json!({"id": id, "error": {"code": code}}).to_string(),
    }
}

fn from_failure(failure: Failure) -> Answer {
    match failure {
        Failure::Refused(code) => Answer::Error(code),
        Failure::Unreachable => Answer::Error("unavailable".into()),
    }
}

fn json_string(text: &str) -> String {
    serde_json::Value::String(text.to_owned()).to_string()
}

/// A request body for Claustrum or insula: `method` and the parameters, as written.
fn request(method: &str, params: &[(&str, Option<&str>)]) -> Vec<u8> {
    let fields: Vec<String> = params
        .iter()
        .filter_map(|(name, value)| value.map(|value| format!("{}:{value}", json_string(name))))
        .collect();
    format!(
        r#"{{"method":{},"params":{{{}}}}}"#,
        json_string(method),
        fields.join(",")
    )
    .into_bytes()
}

/// A parameter's value as the plugin wrote it.
fn raw(value: &Option<Box<RawValue>>) -> Option<&str> {
    value.as_deref().map(RawValue::get)
}

/// Keep an explicit `null` distinct from an omitted condition parameter.
fn present_raw<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Box<RawValue>>, D::Error> {
    Box::deserialize(deserializer).map(Some)
}

/// The scoped credential operations, which name one credential.
#[derive(Clone, Copy)]
enum Scoped {
    Get,
    Status,
    Report,
    ReportCondition,
    ClearCondition,
    Usage,
}

impl Scoped {
    fn method(self) -> &'static str {
        match self {
            Self::Get => "credential.get_scoped",
            Self::Status => "credential.status",
            Self::Report => "credential.report_auth_failure",
            Self::ReportCondition => "credential.report_condition",
            Self::ClearCondition => "credential.clear_condition",
            Self::Usage => "usage.report_scoped",
        }
    }

    /// What the vault answers a caller asking about a credential it may not read.
    fn not_found(self) -> &'static str {
        match self {
            Self::Get | Self::Usage => NOT_FOUND,
            Self::Status => STATUS_NOT_FOUND,
            Self::Report | Self::ReportCondition => REPORT_NOT_FOUND,
            Self::ClearCondition => CLEAR_CONDITION_NOT_FOUND,
        }
    }
}

async fn answer(shared: &Arc<Shared>, plugin_id: &str, op: &str, params: Params) -> Answer {
    let plugin = Plugin::from_id(plugin_id);
    let scoped = match op {
        "credential.list_scoped" => return list(shared, plugin).await,
        "usage.get" => return usage(shared, plugin).await,
        "credential.get_scoped" => Scoped::Get,
        "credential.status" => Scoped::Status,
        "credential.report_auth_failure" => Scoped::Report,
        "credential.report_condition" => Scoped::ReportCondition,
        "credential.clear_condition" => Scoped::ClearCondition,
        "usage.report_scoped" => Scoped::Usage,
        _ => {
            // A plugin that asks for an operation the relay doesn't serve sees only
            // `unknown_method`, often reworded in its own log, so the operation is named here.
            tracing::warn!(target: "vault_relay", plugin = plugin.map_or("-", |plugin| plugin.id()), op,
                "an auth plugin asked the relay for an operation it doesn't serve");
            return Answer::Error("unknown_method".into());
        }
    };
    let credential_id =
        raw(&params.credential_id).and_then(|id| serde_json::from_str::<String>(id).ok());
    let answer = answer_scoped(shared, plugin, scoped, &params, credential_id.as_deref()).await;
    if matches!(scoped, Scoped::ReportCondition | Scoped::ClearCondition) {
        log_condition_answer(
            plugin_id,
            credential_id.as_deref(),
            scoped,
            &params,
            &answer,
        );
    }
    answer
}

async fn answer_scoped(
    shared: &Arc<Shared>,
    plugin: Option<Plugin>,
    scoped: Scoped,
    params: &Params,
    credential_id: Option<&str>,
) -> Answer {
    let Some(credential_id) = credential_id else {
        return Answer::Error("invalid_params".into());
    };
    let Some(plugin) = plugin else {
        return Answer::Reply(scoped.not_found().as_bytes().to_vec());
    };
    match shared.holds(plugin, credential_id).await {
        Ok(true) => {}
        Ok(false) => return Answer::Reply(scoped.not_found().as_bytes().to_vec()),
        Err(answer) => return answer,
    }
    let id = json_string(credential_id);
    let (service, body) = match scoped {
        // The plugin's own `min_ttl_ms`, unchanged: the vault refreshes on read to meet
        // it. The module never refreshes anything itself.
        Scoped::Get => (
            Service::Claustrum,
            request(
                scoped.method(),
                &[
                    ("credential_id", Some(&id)),
                    ("min_ttl_ms", raw(&params.min_ttl_ms)),
                ],
            ),
        ),
        Scoped::Status => (
            Service::Claustrum,
            request(scoped.method(), &[("credential_id", Some(&id))]),
        ),
        Scoped::Report => {
            let record_version = raw(&params.record_version).filter(|value| *value != "null");
            let provider_status = raw(&params.provider_status).filter(|value| *value != "null");
            // The vault records the module as the reporter, so this says which plugin
            // reported, for which credential and record version. Never any material.
            tracing::info!(target: "vault_relay", plugin = plugin.id(), credential = %credential_id,
                record_version = record_version.unwrap_or("-"),
                provider_status = provider_status.unwrap_or("-"),
                "an auth plugin reported a credential the provider refused");
            (
                Service::Claustrum,
                request(
                    scoped.method(),
                    &[
                        ("credential_id", Some(&id)),
                        ("provider_status", provider_status),
                        ("record_version", record_version),
                        ("reporter_source", raw(&params.reporter_source)),
                    ],
                ),
            )
        }
        Scoped::ReportCondition => (
            Service::Claustrum,
            request(
                scoped.method(),
                &[
                    ("credential_id", raw(&params.credential_id)),
                    ("record_version", raw(&params.record_version)),
                    ("reason", raw(&params.reason)),
                    ("provider_status", raw(&params.provider_status)),
                    ("action_url", raw(&params.action_url)),
                ],
            ),
        ),
        Scoped::ClearCondition => (
            Service::Claustrum,
            request(
                scoped.method(),
                &[
                    ("credential_id", raw(&params.credential_id)),
                    ("record_version", raw(&params.record_version)),
                ],
            ),
        ),
        // Only a credential in the plugin's share: the vault vouches for the reading as
        // the module's, and insula trusts that whoever sent it may read the credential.
        Scoped::Usage => (
            Service::Claustrum,
            request(
                scoped.method(),
                &[
                    ("credential_id", Some(&id)),
                    ("reading", raw(&params.reading)),
                ],
            ),
        ),
    };
    match shared.vault.call(service, body).await {
        Ok(reply) => Answer::Reply(reply),
        Err(failure) => from_failure(failure),
    }
}

/// The vault audits the module as the caller; record which plugin made the change here.
/// Never log the action URL or the full reply.
fn log_condition_answer(
    plugin_id: &str,
    credential_id: Option<&str>,
    scoped: Scoped,
    params: &Params,
    answer: &Answer,
) {
    let (reason, applied, unchanged) = if matches!(scoped, Scoped::ClearCondition) {
        ("clear".to_owned(), "cleared", "not_cleared")
    } else {
        let reason = raw(&params.reason)
            .and_then(|reason| serde_json::from_str::<String>(reason).ok())
            .unwrap_or_else(|| "-".into());
        (reason, "accepted", "not_accepted")
    };
    let reply;
    let outcome = match answer {
        Answer::Error(code) => code.as_str(),
        Answer::Reply(body) => {
            reply = serde_json::from_slice::<serde_json::Value>(body).unwrap_or_default();
            let result = &reply["result"];
            match (result["error"]["code"].as_str(), result[applied].as_bool()) {
                (Some(code), _) => code,
                (_, Some(true)) => applied,
                (_, Some(false)) => unchanged,
                _ => "invalid_response",
            }
        }
    };
    tracing::info!(target: "vault_relay", plugin = %plugin_id.escape_debug(),
        credential = %credential_id.unwrap_or("-").escape_debug(), reason = %reason.escape_debug(),
        outcome = %outcome.escape_debug(), "an auth plugin updated a credential condition");
}

/// The plugin's share of a listing: the vault's reply with only the plugin's rows, every
/// row and every other field as the vault wrote them.
async fn list(shared: &Arc<Shared>, plugin: Option<Plugin>) -> Answer {
    let Some(plugin) = plugin else {
        return Answer::Reply(NOT_FOUND.as_bytes().to_vec());
    };
    let generation = shared.shares().generation;
    let body = match shared
        .vault
        .call(Service::Claustrum, LIST_REQUEST.to_vec())
        .await
    {
        Ok(body) => body,
        Err(failure) => return from_failure(failure),
    };
    match shared.remember(&body, generation) {
        // One row that can't be read doesn't take the readable ones away.
        Some(listing) if listing.rows.is_some() => {
            share_of_listing(&body, plugin).map_or_else(|| listing.undecided(), Answer::Reply)
        }
        Some(listing) => listing.undecided(),
        None if super::fanout::refusal(&body) => Answer::Reply(body),
        None => Answer::Reply(SHARE_UNAVAILABLE.as_bytes().to_vec()),
    }
}

/// `body` with only `plugin`'s rows, or `None` when it lists no rows (a refusal, or a
/// reply the plugin's client refuses as it is).
pub(crate) fn share_of_listing(body: &[u8], plugin: Plugin) -> Option<Vec<u8>> {
    let mut reply: BTreeMap<String, Box<RawValue>> = serde_json::from_slice(body).ok()?;
    let mut result: BTreeMap<String, Box<RawValue>> =
        serde_json::from_str(reply.get("result")?.get()).ok()?;
    let rows: Vec<Box<RawValue>> = serde_json::from_str(result.get("credentials")?.get()).ok()?;
    let kept: Vec<Box<RawValue>> = rows
        .into_iter()
        .filter(|row| serde_json::from_str::<Row>(row.get()).is_ok_and(|row| plugin.shares(&row)))
        .collect();
    result.insert(
        "credentials".into(),
        serde_json::value::to_raw_value(&kept).ok()?,
    );
    reply.insert(
        "result".into(),
        serde_json::value::to_raw_value(&result).ok()?,
    );
    serde_json::to_vec(&reply).ok()
}

/// insula's usage read, keeping each entry the plugin may see ([`UsageNames::shared_with`]).
/// Never by email.
async fn usage(shared: &Arc<Shared>, plugin: Option<Plugin>) -> Answer {
    let Some(plugin) = plugin else {
        return Answer::Error("not_found".into());
    };
    let listing = match shared.current_listing().await {
        Ok(listing) => listing,
        Err(failure) => return from_failure(failure),
    };
    if listing.rows.is_none() || !shared.fresh(&listing) {
        return listing.undecided();
    }
    let body = match shared
        .vault
        .call(
            Service::Insula,
            br#"{"method":"usage.get","params":{}}"#.to_vec(),
        )
        .await
    {
        Ok(body) => body,
        Err(failure) => return from_failure(failure),
    };
    let (ids, accounts) = listing.share(plugin);
    match share_of_usage(&body, &ids, &accounts) {
        Some(share) => Answer::Reply(share),
        // A read the relay can't sort could hold other plugins' accounts.
        None => Answer::Error("invalid_response".into()),
    }
}

/// What an insula usage entry or watch notice names: a vault account id (`account`) and a
/// vault credential id (`credentialRef`). Both the usage read and the watch decide by
/// these alone, never by email.
#[derive(Deserialize, Default)]
pub(crate) struct UsageNames {
    #[serde(default)]
    account: Option<serde_json::Value>,
    #[serde(default, rename = "credentialRef")]
    credential: Option<serde_json::Value>,
}

impl UsageNames {
    pub(crate) fn of(body: &str) -> Option<Self> {
        serde_json::from_str(body).ok()
    }

    /// Whether it names an account or a credential at all. A field that is absent or
    /// null names nothing; any other value names something, which only a matching
    /// string can put in a share.
    fn names_any(&self) -> bool {
        let named = |value: &Option<serde_json::Value>| {
            value.as_ref().is_some_and(|value| !value.is_null())
        };
        named(&self.account) || named(&self.credential)
    }

    /// Whether a plugin whose share holds the credentials `ids` and the accounts
    /// `accounts` sees it. One that names neither an account nor a credential carries no
    /// credential, such as insula's provider-level error entries, and every plugin sees
    /// it.
    pub(crate) fn shared_with(&self, ids: &HashSet<String>, accounts: &HashSet<String>) -> bool {
        let named = |value: &Option<serde_json::Value>, set: &HashSet<String>| {
            value
                .as_ref()
                .and_then(serde_json::Value::as_str)
                .is_some_and(|name| set.contains(name.trim()))
        };
        !self.names_any() || named(&self.account, accounts) || named(&self.credential, ids)
    }
}

/// `body` (a `usage.get` reply, `{"result": [entries], ...}`) with only the entries the
/// share of `ids` and `accounts` sees ([`UsageNames::shared_with`]), or `None` when it
/// lists no entries.
pub(crate) fn share_of_usage(
    body: &[u8],
    ids: &HashSet<String>,
    accounts: &HashSet<String>,
) -> Option<Vec<u8>> {
    let mut reply: BTreeMap<String, Box<RawValue>> = serde_json::from_slice(body).ok()?;
    let entries: Vec<Box<RawValue>> = serde_json::from_str(reply.get("result")?.get()).ok()?;
    let kept: Vec<Box<RawValue>> = entries
        .into_iter()
        .filter(|entry| {
            UsageNames::of(entry.get()).is_some_and(|names| names.shared_with(ids, accounts))
        })
        .collect();
    reply.insert(
        "result".into(),
        serde_json::value::to_raw_value(&kept).ok()?,
    );
    serde_json::to_vec(&reply).ok()
}

/// One plugin's own numbering of insula's usage notices.
///
/// common-auth reads a watch's notices as one sequence: the first is `seq` 1 and names no
/// provider (it always re-reads `usage.get`), and each later one must be the next number
/// in the same `epoch`, or it re-reads everything (common-auth `ChangeNoticeReader`).
/// Because a plugin sees only the notices about its own share, the relay numbers the
/// notices it forwards to each plugin itself, so a notice left out for another plugin
/// leaves no gap. A gap is left only when notices were lost before the relay saw them:
/// insula's own sequence skipped a number, changed epoch, or sent a notice the relay
/// can't read, or the relay couldn't tell whose a notice is. Then the next notice every
/// plugin gets skips one number, so each re-reads; one about another plugin's share is
/// sent without its provider and account. A watch the relay itself lost ends as
/// `transport_lost` instead.
#[derive(Default)]
pub(crate) struct UsageNumbering {
    /// The number the plugin's next notice gets.
    next: u64,
    /// insula's epoch and sequence number of the last notice seen.
    upstream: Option<(String, u64)>,
    /// Notices may have been lost since the last one forwarded.
    broken: bool,
}

/// Whether a notice is about the plugin's share: `None` when the relay can't tell.
pub(crate) type Mine = Option<bool>;

impl UsageNumbering {
    /// The notice to forward for insula's notice `body`, which `mine` says is or isn't
    /// about the plugin's share, or `None` to forward nothing.
    pub(crate) fn pass(&mut self, body: &[u8], mine: Mine) -> Option<String> {
        let Some(mut fields) = serde_json::from_slice::<BTreeMap<String, Box<RawValue>>>(body)
            .ok()
            .filter(|fields| {
                matches!(
                    fields.get("seq").map(|seq| seq.get().parse::<u64>()),
                    Some(Ok(_))
                )
            })
        else {
            // Unreadable, so anything may have been lost.
            self.broken = true;
            return None;
        };
        let seq: u64 = fields["seq"].get().parse().unwrap_or_default();
        let epoch = fields
            .get("epoch")
            .map(|epoch| epoch.get().to_owned())
            .unwrap_or_default();
        let first = self.upstream.is_none();
        let follows = self
            .upstream
            .as_ref()
            .is_none_or(|(last_epoch, last)| *last_epoch == epoch && seq == last + 1);
        self.upstream = Some((epoch, seq));
        if !follows || mine.is_none() {
            self.broken = true;
        }
        let strip = |fields: &mut BTreeMap<String, Box<RawValue>>| {
            for name in ["provider", "account", "credentialRef"] {
                fields.remove(name);
            }
        };
        if first {
            // A plugin's first notice names nothing, as insula's first does, so the
            // plugin reads `usage.get` whatever the notice was about.
            strip(&mut fields);
            self.next = 1;
            self.broken = false;
        } else if self.broken {
            // Skip one number: the plugin re-reads everything.
            if mine != Some(true) {
                strip(&mut fields);
            }
            self.next += 1;
            self.broken = false;
        } else if mine != Some(true) {
            return None;
        }
        let number = serde_json::value::to_raw_value(&self.next).ok()?;
        fields.insert("seq".into(), number);
        self.next += 1;
        serde_json::to_string(&fields).ok()
    }
}

fn ending_line(id: u64, ending: &Ending) -> String {
    let end = match ending {
        Ending::TransportLost => serde_json::json!({"kind": "transport_lost"}),
        Ending::Ended => serde_json::json!({"kind": "ended"}),
        Ending::NotAccepting => serde_json::json!({"kind": "not_accepting"}),
        Ending::Refused(code) if code == "unknown_method" => {
            serde_json::json!({"kind": "unsupported", "code": code})
        }
        Ending::Refused(code) => serde_json::json!({"kind": "refused", "code": code}),
        Ending::RefusedReply(body) => {
            let reply = std::str::from_utf8(body)
                .ok()
                .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
                .unwrap_or_default();
            serde_json::json!({"kind": "refused", "reply": reply})
        }
    };
    serde_json::json!({"id": id, "end": end}).to_string()
}

/// Whether insula's notice `body` is about `plugin`'s share ([`UsageNames::shared_with`]),
/// by a listing fresh enough to decide shares, or the last one kept when no fresh one can
/// be read; `None` when there is none, or the notice can't be read.
async fn usage_notice_mine(shared: &Arc<Shared>, plugin: Plugin, body: &[u8]) -> Mine {
    let names = UsageNames::of(std::str::from_utf8(body).ok()?)?;
    if !names.names_any() {
        return Some(true);
    }
    let listing = match shared.current_listing().await {
        Ok(listing) => listing,
        Err(_) => shared.cached()?,
    };
    let (ids, accounts) = listing.share(plugin);
    let mine = names.shared_with(&ids, &accounts);
    (mine || listing.complete).then_some(mine)
}

/// Forward one plugin's watch to its connection until the watch ends.
async fn forward(
    shared: Arc<Shared>,
    plugin: Plugin,
    service: Service,
    id: u64,
    mut subscription: Subscription,
    out: mpsc::Sender<String>,
) {
    let mut numbering = UsageNumbering::default();
    loop {
        let event = subscription.events.recv().await;
        let notice = match event {
            Some(Event::Notice(body)) if service == Service::Insula => {
                let mine = usage_notice_mine(&shared, plugin, &body).await;
                match numbering.pass(&body, mine) {
                    Some(notice) => notice,
                    None => continue,
                }
            }
            // The vault's notices go to every plugin as the vault sent them.
            Some(Event::Notice(body)) => match std::str::from_utf8(&body)
                .ok()
                .and_then(|text| serde_json::from_str::<&RawValue>(text).ok())
            {
                Some(raw) => raw.get().to_owned(),
                None => continue,
            },
            Some(Event::End(ending)) => {
                let _ = out.send(ending_line(id, &ending)).await;
                return;
            }
            // Dropped for falling behind.
            None => {
                let _ = out.send(ending_line(id, &Ending::TransportLost)).await;
                return;
            }
        };
        if out
            .send(format!(r#"{{"id":{id},"notice":{notice}}}"#))
            .await
            .is_err()
        {
            return;
        }
    }
}

#[derive(Deserialize)]
struct Hello {
    token: String,
    plugin: String,
}

/// Read one line of at most [`MAX_LINE`] bytes; `None` at end of stream, on a read
/// error or on a longer line.
async fn read_line<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Option<String> {
    let mut bytes = Vec::new();
    loop {
        let available = reader.fill_buf().await.ok()?;
        if available.is_empty() {
            return None;
        }
        match available.iter().position(|b| *b == b'\n') {
            Some(at) => {
                bytes.extend_from_slice(&available[..at]);
                reader.consume(at + 1);
                break;
            }
            None => {
                let taken = available.len();
                bytes.extend_from_slice(available);
                reader.consume(taken);
            }
        }
        if bytes.len() > MAX_LINE {
            return None;
        }
    }
    if bytes.len() > MAX_LINE {
        return None;
    }
    String::from_utf8(bytes).ok()
}

/// Serve one connection until the plugin closes it, the grant ends or the relay stops.
async fn serve<S>(stream: S, shared: Arc<Shared>, registry: Registry)
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let (read, mut write) = tokio::io::split(stream);
    let mut reader = BufReader::new(read);
    let hello = match tokio::time::timeout(HELLO_WITHIN, read_line(&mut reader)).await {
        Ok(Some(line)) => serde_json::from_str::<Hello>(&line).ok(),
        _ => None,
    };
    let Some(hello) = hello else {
        return;
    };
    let plugin = Plugin::from_id(&hello.plugin);
    let Some(mut connection) = registry.authorize(&hello.token, plugin) else {
        return;
    };
    let plugin = plugin.filter(|_| connection.allowed);
    let (out, mut lines) = mpsc::channel::<String>(256);
    let writer = async move {
        while let Some(mut line) = lines.recv().await {
            line.push('\n');
            if write.write_all(line.as_bytes()).await.is_err() {
                return;
            }
        }
    };
    let requests = serve_requests(&mut reader, shared, plugin, out);
    tokio::select! {
        biased;
        _ = connection.revoked() => {},
        _ = async { tokio::join!(requests, writer); } => {},
    }
}

async fn serve_requests(
    reader: &mut (impl AsyncBufReadExt + Unpin),
    shared: Arc<Shared>,
    plugin: Option<Plugin>,
    out: mpsc::Sender<String>,
) {
    if out.send(r#"{"ready":true}"#.to_owned()).await.is_err() {
        return;
    }
    let mut tasks = tokio::task::JoinSet::new();
    let mut watches: HashMap<u64, tokio::task::AbortHandle> = HashMap::new();
    while let Some(text) = read_line(reader).await {
        let Ok(request) = serde_json::from_str::<Request>(&text) else {
            continue;
        };
        let id = request.id;
        if request.stop {
            if let Some(watch) = watches.remove(&id) {
                watch.abort();
            }
            continue;
        }
        let op = request.op.unwrap_or_default();
        let service = match op.as_str() {
            "auth.watch_scoped" => Some(Service::Claustrum),
            "usage.watch" => Some(Service::Insula),
            _ => None,
        };
        let Some(plugin) = plugin else {
            let refusal = if service.is_some() {
                ending_line(id, &Ending::Refused("plugin_not_allowed".into()))
            } else {
                line(id, Answer::Error("plugin_not_allowed".into()))
            };
            let _ = out.send(refusal).await;
            continue;
        };
        if let Some(service) = service {
            let subscription = match service {
                Service::Claustrum => shared.auth.subscribe(),
                Service::Insula => shared.usage.subscribe(),
            };
            let handle = tasks.spawn(forward(
                shared.clone(),
                plugin,
                service,
                id,
                subscription,
                out.clone(),
            ));
            if let Some(previous) = watches.insert(id, handle) {
                previous.abort();
            }
            continue;
        }
        let params: Params = request
            .params
            .as_deref()
            .and_then(|params| serde_json::from_str(params.get()).ok())
            .unwrap_or_default();
        let (shared, out) = (shared.clone(), out.clone());
        tasks.spawn(async move {
            let answer = answer(&shared, plugin.id(), &op, params).await;
            let _ = out.send(line(id, answer)).await;
        });
        // Finished tasks are collected as the connection goes on.
        while tasks.try_join_next().is_some() {}
    }
    tasks.abort_all();
}

/// A running relay: its listener, and every connection it serves. Dropping it closes
/// the socket and every connection, and ends every watch: plugins see the relay lost.
pub struct Relay {
    hosted: HostedRelay,
    shared: Arc<Shared>,
    accept: tokio::task::JoinHandle<()>,
    /// Removes the socket when the relay goes.
    #[cfg(unix)]
    _place: Place,
}

impl Relay {
    /// Open the relay at the same address on each start, with no grants installed yet.
    #[cfg(unix)]
    pub fn start(data: &Path, vault: Arc<dyn Vault>) -> Result<Self, crate::Error> {
        let place = Place::open(data, &super::place::parents())?;
        let shared = Shared::new(vault);
        let listener = bind(&place)?;
        let hosted = HostedRelay {
            address: place.socket().to_string_lossy().into_owned(),
            registry: Registry::default(),
            shared: Arc::downgrade(&shared),
        };
        let accept = tokio::spawn(accept_unix(
            listener,
            shared.clone(),
            hosted.registry.clone(),
        ));
        Ok(Self {
            hosted,
            shared,
            accept,
            _place: place,
        })
    }

    #[cfg(windows)]
    pub(super) async fn start_wait(
        data: &Path,
        vault: Arc<dyn Vault>,
    ) -> Result<Self, crate::Error> {
        let endpoint = Endpoint::new(data)?;
        let first = endpoint.claim().await?;
        Ok(Self::start_pipe(endpoint, first, vault))
    }

    #[cfg(all(windows, test))]
    pub fn start(data: &Path, vault: Arc<dyn Vault>) -> Result<Self, crate::Error> {
        let endpoint = Endpoint::new(data)?;
        let first = endpoint.create(true)?;
        Ok(Self::start_pipe(endpoint, first, vault))
    }

    #[cfg(windows)]
    fn start_pipe(
        endpoint: Endpoint,
        first: tokio::net::windows::named_pipe::NamedPipeServer,
        vault: Arc<dyn Vault>,
    ) -> Self {
        let shared = Shared::new(vault);
        let hosted = HostedRelay {
            address: endpoint.name.clone(),
            registry: Registry::default(),
            shared: Arc::downgrade(&shared),
        };
        let accept = tokio::spawn(accept_pipe(
            first,
            endpoint,
            shared.clone(),
            hosted.registry.clone(),
        ));
        Self {
            hosted,
            shared,
            accept,
        }
    }

    pub fn hosted(&self) -> HostedRelay {
        self.hosted.clone()
    }

    /// Stop serving: the socket closes, and every plugin sees its connection lost.
    pub fn shutdown(self) {
        drop(self);
    }

    /// The shared state, for tests.
    #[cfg(test)]
    #[cfg(unix)]
    pub(crate) fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.accept.abort();
        self.shared.close();
    }
}

#[cfg(test)]
impl Shared {
    #[cfg(unix)]
    pub(crate) fn watching(&self, service: Service) -> usize {
        match service {
            Service::Claustrum => self.auth.watching(),
            Service::Insula => self.usage.watching(),
        }
    }
}

/// The relay's socket in `place`, owner-only. A socket an earlier start left behind is
/// replaced.
#[cfg(unix)]
fn bind(place: &Place) -> std::io::Result<tokio::net::UnixListener> {
    use std::os::unix::fs::PermissionsExt;
    let socket = place.socket();
    // Each failure names what it was doing and where, for the log line that reports it.
    let at = |doing: &str| {
        let what = format!("{doing} {}", socket.display());
        move |error: std::io::Error| std::io::Error::new(error.kind(), format!("{what}: {error}"))
    };
    match std::fs::remove_file(&socket) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(at("removing")(error)),
    }
    let listener = tokio::net::UnixListener::bind(&socket).map_err(at("binding"))?;
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))
        .map_err(at("making owner-only"))?;
    Ok(listener)
}

#[cfg(unix)]
async fn accept_unix(listener: tokio::net::UnixListener, shared: Arc<Shared>, registry: Registry) {
    let mut connections = tokio::task::JoinSet::new();
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                connections.spawn(serve(stream, shared.clone(), registry.clone()));
            }
            Err(error) => {
                tracing::warn!(target: "vault_relay", %error, "the vault relay could not take a connection");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        while connections.try_join_next().is_some() {}
    }
}

#[cfg(windows)]
async fn accept_pipe(
    mut server: tokio::net::windows::named_pipe::NamedPipeServer,
    endpoint: Endpoint,
    shared: Arc<Shared>,
    registry: Registry,
) {
    let mut connections = tokio::task::JoinSet::new();
    loop {
        if let Err(error) = server.connect().await {
            tracing::warn!(target: "vault_relay", %error, "the vault relay could not take a connection");
            // A client that closes before ConnectNamedPipe can leave the instance in a
            // closing state. Reset it without releasing our claim on the name.
            let _ = server.disconnect();
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        let next = match endpoint.create(false) {
            Ok(next) => next,
            Err(error) => {
                tracing::error!(target: "vault_relay", %error, "the vault relay could not open its next pipe instance; it stops taking connections");
                connections.spawn(serve(server, shared.clone(), registry.clone()));
                while connections.join_next().await.is_some() {}
                return;
            }
        };
        let connected = std::mem::replace(&mut server, next);
        connections.spawn(serve(connected, shared.clone(), registry.clone()));
        while connections.try_join_next().is_some() {}
    }
}
