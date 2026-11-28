//! The relay's channel and what it answers.
//!
//! The channel is a Unix domain socket, `vault-relay/relay.sock` in the module's data
//! folder: the folder is made owner-only (0700) and the socket 0600, so only this user
//! can connect. On Windows it is a named pipe that admits only the current user's SID
//! and refuses remote clients. Never loopback TCP.
//!
//! A connection must name the start's token first, compared in constant time; a
//! connection naming another is closed without an answer. A start makes a new token,
//! kept in Claustrum as `vault-relay.token`, unless some holder record is not proven Gone:
//! that holder's host carries the token in its launch environment, so the start takes
//! the kept one again. The token and the
//! socket's address reach a host only through its launch environment.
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

use super::fanout::{Ending, Event, Fanout, Subscription};
use super::share::{Plugin, Row};
use super::vault::{Failure, Service, Vault};
#[cfg(windows)]
use super::windows::Endpoint;
use super::Launch;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

/// How long a new connection has to name its token and plugin.
const HELLO_WITHIN: Duration = Duration::from_secs(5);
/// The longest line a plugin may send. A usage reading is at most 15,360 bytes.
const MAX_LINE: usize = 256 * 1024;
/// How long a listing decides shares before it is read again.
const LISTING_FRESH_FOR: Duration = Duration::from_secs(60);

/// The `credential.list_scoped` request, with no parameters: the module lists as itself,
/// with no enrollment token.
pub(crate) const LIST_REQUEST: &[u8] = br#"{"method":"credential.list_scoped","params":{}}"#;
/// Claustrum's uniform refusal of a credential the caller may not read, byte for byte as
/// `credential.list_scoped`, `credential.get_scoped`, `usage.report_scoped` and
/// `auth.watch_scoped` answer it (claustrum `crates/credentials-module/tests/fixtures/
/// enrollment_wire_contract.json`, and `docs/wire-contract-v1.md` §5a). A plugin asking
/// about a credential outside its share, or a client of an unknown plugin, gets exactly
/// this, so the relay can't be used to find out what the vault holds.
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
    rows: Option<Vec<Row>>,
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

    /// Keep the listing in `body` (a `credential.list_scoped` reply) for share decisions.
    fn remember(&self, body: &[u8], generation: u64) -> Option<Arc<Listing>> {
        let value: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
        let rows = value["result"]["credentials"].as_array().map(|rows| {
            rows.iter()
                .filter_map(|row| serde_json::from_value::<Row>(row.clone()).ok())
                .collect()
        });
        let listing = Arc::new(Listing {
            at: Instant::now(),
            generation,
            view: value["result"]["view"].as_str().map(str::to_owned),
            rows,
        });
        let mut shares = self.shares();
        if generation != shares.generation {
            return None;
        }
        shares.listing = Some(listing.clone());
        Some(listing)
    }

    /// A listing read now, or by a read that started after this call did.
    async fn read_listing(&self) -> Result<Arc<Listing>, Failure> {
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
            Some(listing) if self.fresh(&listing) => Ok(listing),
            _ => self.read_listing().await,
        }
    }

    /// A positive share is usable only from the newest known listing. Read again on
    /// a miss so a credential shared since the last listing can also be found.
    async fn holds(self: &Arc<Self>, plugin: Plugin, credential_id: &str) -> Result<bool, Failure> {
        if self
            .cached()
            .is_some_and(|listing| listing.holds(plugin, credential_id) && self.fresh(&listing))
        {
            return Ok(true);
        }
        let listing = self.read_listing().await?;
        Ok(listing.holds(plugin, credential_id) && self.fresh(&listing))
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
        Err(failure) => return from_failure(failure),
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
    let _ = shared.remember(&body, generation);
    match share_of_listing(&body, plugin) {
        Some(share) => Answer::Reply(share),
        // A refusal lists nothing, and goes to the plugin as the vault wrote it.
        None if super::fanout::refusal(&body) => Answer::Reply(body),
        // A listing the relay can't read could hold other plugins' rows.
        None => Answer::Error("invalid_response".into()),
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
    Some(names.shared_with(&ids, &accounts))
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

/// Equal in time that doesn't depend on where the two first differ.
fn same_token(given: &[u8], expected: &[u8]) -> bool {
    if given.len() != expected.len() {
        return false;
    }
    given
        .iter()
        .zip(expected)
        .fold(0u8, |diff, (a, b)| diff | (a ^ b))
        == 0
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

/// Serve one connection until the plugin closes it or the relay stops.
pub(crate) async fn serve<S>(stream: S, shared: Arc<Shared>, token: Arc<str>)
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let (read, mut write) = tokio::io::split(stream);
    let mut reader = BufReader::new(read);
    let hello = match tokio::time::timeout(HELLO_WITHIN, read_line(&mut reader)).await {
        Ok(Some(line)) => serde_json::from_str::<Hello>(&line).ok(),
        _ => None,
    };
    let Some(hello) = hello.filter(|hello| same_token(hello.token.as_bytes(), token.as_bytes()))
    else {
        return;
    };
    let plugin = Plugin::from_id(&hello.plugin);
    if plugin.is_none() {
        tracing::warn!(target: "vault_relay", plugin = %hello.plugin.escape_debug(),
            "a host asked for a vault client for a plugin the relay doesn't know; it answers not_found");
    }
    let plugin_id: Arc<str> = hello.plugin.into();
    let (out, mut lines) = mpsc::channel::<String>(256);
    let writer = tokio::spawn(async move {
        while let Some(mut line) = lines.recv().await {
            line.push('\n');
            if write.write_all(line.as_bytes()).await.is_err() {
                return;
            }
        }
    });
    if out.send(r#"{"ready":true}"#.to_owned()).await.is_err() {
        return;
    }
    let mut tasks = tokio::task::JoinSet::new();
    let mut watches: HashMap<u64, tokio::task::AbortHandle> = HashMap::new();
    while let Some(text) = read_line(&mut reader).await {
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
        if let Some(service) = service {
            let Some(plugin) = plugin else {
                let ending = match service {
                    Service::Claustrum => Ending::RefusedReply(NOT_FOUND.as_bytes().to_vec()),
                    Service::Insula => Ending::Refused("not_found".into()),
                };
                let _ = out.send(ending_line(id, &ending)).await;
                continue;
            };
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
        let (shared, out, plugin_id) = (shared.clone(), out.clone(), plugin_id.clone());
        tasks.spawn(async move {
            let answer = answer(&shared, &plugin_id, &op, params).await;
            let _ = out.send(line(id, answer)).await;
        });
        // Finished tasks are collected as the connection goes on.
        while tasks.try_join_next().is_some() {}
    }
    tasks.abort_all();
    drop(out);
    let _ = writer.await;
}

/// A running relay: its listener, and every connection it serves. Dropping it closes
/// the socket and every connection, and ends every watch: plugins see the relay lost.
pub struct Relay {
    launch: Launch,
    shared: Arc<Shared>,
    accept: tokio::task::JoinHandle<()>,
    #[cfg(unix)]
    socket: std::path::PathBuf,
}

/// Whether some holder record in the data folder `data` is not proven Gone, judged by pid
/// and start time alone ([`crate::holder::record::absence`]), before any holder is asked
/// anything. Such a holder's host may still run and carries the relay's token in its
/// environment. A record or folder that can't be read counts as not proven Gone.
pub(crate) fn a_holder_may_live(data: &Path) -> bool {
    use crate::holder::record::{absence, read_record, Absence};
    let dir = crate::holder::holders_dir(data);
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return false,
        Err(_) => return true,
    };
    for entry in entries {
        let Ok(entry) = entry else {
            return true;
        };
        let path = entry.path();
        let hidden = path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with('.'));
        if hidden || path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        match read_record(&path) {
            Err(_) => return true,
            Ok(None) => {}
            Ok(Some(found)) => {
                if matches!(absence(&found), Absence::NotProven(_)) {
                    return true;
                }
            }
        }
    }
    false
}

/// Reuse the vault's token while any holder may live; otherwise replace its version.
pub(crate) async fn start_token(
    data: &Path,
    secrets: &crate::module_secrets::Secrets,
) -> Result<String, crate::Error> {
    let kept = secrets.get(crate::module_secrets::RELAY_TOKEN).await?;
    if a_holder_may_live(data) {
        if let Some(token) = kept.as_ref().and_then(|secret| {
            let bytes = secret.value.expose();
            (bytes.len() == 64
                && bytes
                    .iter()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte)))
            .then(|| String::from_utf8(bytes.clone()).ok())
            .flatten()
        }) {
            tracing::info!(target: "vault_relay",
                    "a held host may still run; the vault relay keeps its token");
            return Ok(token);
        }
    }
    let token = crate::holder::secret::random_hex(32);
    secrets
        .put(
            crate::module_secrets::RELAY_TOKEN,
            token.as_bytes(),
            kept.map(|secret| secret.version),
        )
        .await?;
    Ok(token)
}

impl Relay {
    /// Open the relay's channel for this start, in the data folder `data`, answering
    /// from `vault`. The socket's path is the same on every start, and so is the token
    /// while some held host may still run ([`start_token`]).
    #[cfg(unix)]
    pub fn start(data: &Path, vault: Arc<dyn Vault>, token: String) -> Result<Self, crate::Error> {
        let shared = Shared::new(vault);
        let token: Arc<str> = token.into();
        let (listener, socket) = bind(data)?;
        let accept = tokio::spawn(accept_unix(listener, shared.clone(), token.clone()));
        Ok(Self {
            launch: Launch {
                address: socket.to_string_lossy().into_owned(),
                token: token.to_string(),
            },
            shared,
            accept,
            socket,
        })
    }

    #[cfg(windows)]
    pub(super) async fn start_wait(
        data: &Path,
        vault: Arc<dyn Vault>,
        token: String,
    ) -> Result<Self, crate::Error> {
        let endpoint = Endpoint::new(data)?;
        let first = endpoint.claim().await?;
        Ok(Self::start_pipe(endpoint, first, vault, token))
    }

    #[cfg(all(windows, test))]
    pub fn start(data: &Path, vault: Arc<dyn Vault>, token: String) -> Result<Self, crate::Error> {
        let endpoint = Endpoint::new(data)?;
        let first = endpoint.create(true)?;
        Ok(Self::start_pipe(endpoint, first, vault, token))
    }

    #[cfg(windows)]
    fn start_pipe(
        endpoint: Endpoint,
        first: tokio::net::windows::named_pipe::NamedPipeServer,
        vault: Arc<dyn Vault>,
        token: String,
    ) -> Self {
        let shared = Shared::new(vault);
        let launch = Launch {
            address: endpoint.name.clone(),
            token,
        };
        let accept = tokio::spawn(accept_pipe(
            first,
            endpoint,
            shared.clone(),
            Arc::from(launch.token.as_str()),
        ));
        Self {
            launch,
            shared,
            accept,
        }
    }

    /// What a host's launch environment carries to reach this relay.
    pub fn launch(&self) -> Launch {
        self.launch.clone()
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
        #[cfg(unix)]
        {
            let _ = std::fs::remove_file(&self.socket);
        }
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

/// The relay's folder in `data`, owner-only, and its socket in it, owner-only. A socket
/// an earlier start left behind is replaced.
#[cfg(unix)]
fn bind(data: &Path) -> std::io::Result<(tokio::net::UnixListener, std::path::PathBuf)> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    // Each failure names what it was doing and where, for the log line that reports it.
    let at = |doing: &str, path: &Path| {
        let what = format!("{doing} {}", path.display());
        move |error: std::io::Error| std::io::Error::new(error.kind(), format!("{what}: {error}"))
    };
    let folder = data.join("vault-relay");
    match std::fs::symlink_metadata(&folder) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => {
            return Err(std::io::Error::other(format!(
                "{} isn't a folder",
                folder.display()
            )))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&folder)
                .map_err(at("creating", &folder))?;
        }
        Err(error) => return Err(at("reading", &folder)(error)),
    }
    std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o700))
        .map_err(at("making owner-only", &folder))?;
    let socket = folder.join("relay.sock");
    match std::fs::remove_file(&socket) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(at("removing", &socket)(error)),
    }
    let listener = tokio::net::UnixListener::bind(&socket).map_err(at("binding", &socket))?;
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))
        .map_err(at("making owner-only", &socket))?;
    Ok((listener, socket))
}

#[cfg(unix)]
async fn accept_unix(listener: tokio::net::UnixListener, shared: Arc<Shared>, token: Arc<str>) {
    let mut connections = tokio::task::JoinSet::new();
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                connections.spawn(serve(stream, shared.clone(), token.clone()));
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
    token: Arc<str>,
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
                connections.spawn(serve(server, shared.clone(), token.clone()));
                while connections.join_next().await.is_some() {}
                return;
            }
        };
        let connected = std::mem::replace(&mut server, next);
        connections.spawn(serve(connected, shared.clone(), token.clone()));
        while connections.try_join_next().is_some() {}
    }
}
