//! The account a request is sent with, and the token read for it.
//!
//! Claude Code holds only a placeholder key. The vault supplies subscriptions and,
//! only when routing chose one, company gateway credentials. Direct Anthropic API keys
//! never qualify for this host.
//!
//! Routing picks the account, as it does for the other hosts' auth plugins: the gateway
//! asks the module (`account_for`) for the run the request belongs to, and reports back
//! what the provider said about that account: a served answer in the same relay shape
//! the plugins use (`report`), and a rate-limit refusal as a typed report only the
//! module can make (`rate_limited`). Only when routing has no say (no router, or no run
//! to admit for) does the gateway keep the account it used last for the session, or take
//! the first subscription the vault lists; routing never chose that account, so nothing
//! about it is reported. When routing refuses, holds past the gateway's wait, or can't
//! answer, the request is refused: an account the gateway picked itself would bypass
//! routing, which would never hear of it.

use super::{GatewaySessions, Refusal, Upstream};
use crate::routing::{Admission, Choice, RateLimited, ResetSource};
use crate::runner::lost_login::LostLogin;
use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialResolver, CredentialResolverError, ListedCredential,
};
use hyper::{HeaderMap, StatusCode};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

mod live;

/// How long one vault call may take before the request is refused as unavailable.
const VAULT_BUDGET: Duration = Duration::from_secs(5);

/// How long a listing of the vault's subscriptions is reused.
const ROSTER_TTL: Duration = Duration::from_secs(60);

/// Maximum cache age when reusing a token. The next request after this age reads the
/// vault again rather than continuing to use a token the vault may have changed.
const LEASE_REUSE: Duration = Duration::from_secs(60);

/// The remaining lifetime requested from the vault on a fresh token read. A cached
/// token may be reused with more than half that remaining lifetime.
const MIN_TTL_MS: u64 = 10 * 60 * 1000;

/// The longest the gateway holds a request while routing keeps the session on a blocked
/// account. Claude Code gives up on a request that has no response headers after about
/// six minutes, and what this hold leaves of them has to be enough for the provider's answer.
pub(super) const HOLD_WAIT_MAX: Duration = Duration::from_secs(200);

/// The least time between two asks while routing holds the session, so a router that
/// answers with a hold that has already ended isn't asked again in a tight loop.
const HOLD_RECHECK_MIN: Duration = Duration::from_millis(100);

/// One subscription the vault lets the module read.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Account {
    pub credential_id: String,
    pub account_id: String,
    /// The subscription plan stated by the vault for this exact credential record.
    pub plan_tier: Option<String>,
    /// The exact routing answer; never set for an own subscription choice.
    pub routing: Option<Choice>,
}

impl Account {
    pub(super) fn paid_credits(&self) -> bool {
        self.routing
            .as_ref()
            .is_some_and(|choice| choice.paid_credits)
    }
}

/// An access token. Never printed; its bytes are overwritten when it is dropped.
#[derive(Clone)]
pub(super) struct Token(Box<[u8]>);

impl Token {
    pub(super) fn bytes(&self) -> &[u8] {
        &self.0
    }
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Token([redacted])")
    }
}

impl Drop for Token {
    fn drop(&mut self) {
        self.0.fill(0);
        std::hint::black_box(&mut self.0);
    }
}

/// A token read for one account, with the vault's version of it.
#[derive(Clone, Debug)]
pub(super) struct Lease {
    pub account: Account,
    pub record_version: u64,
    pub token: Token,
    pub upstream: Upstream,
    expires_at_ms: Option<i64>,
}

/// Supplies subscription endpoint metadata. Company gateway metadata always comes
/// from the same scoped vault read as its secret, never from this override.
pub trait UpstreamSource: Send + Sync {
    fn for_credential(&self, credential_id: &str) -> Result<Upstream, String>;
}

struct Subscriptions;

impl UpstreamSource for Subscriptions {
    fn for_credential(&self, _credential_id: &str) -> Result<Upstream, String> {
        Ok(Upstream::Subscription)
    }
}

/// A test build's endpoint metadata, keyed by credential id, never read from a vault.
#[cfg(feature = "test-support")]
pub struct TestUpstreams(pub HashMap<String, Upstream>);

#[cfg(feature = "test-support")]
impl UpstreamSource for TestUpstreams {
    fn for_credential(&self, credential_id: &str) -> Result<Upstream, String> {
        self.0
            .get(credential_id)
            .cloned()
            .ok_or_else(|| "gateway_credential_not_in_test_source".into())
    }
}

/// The subscriptions and tokens the gateway reads from the vault (Claustrum).
pub struct Vault {
    resolver: Arc<dyn CredentialResolver>,
    roster: Mutex<Option<(Instant, Vec<Account>)>>,
    leases: Mutex<HashMap<String, (Instant, Lease)>>,
    /// The account each session last used when routing gave no choice.
    own: Mutex<HashMap<String, String>>,
    upstreams: Arc<dyn UpstreamSource>,
}

impl Vault {
    pub fn new(resolver: Arc<dyn CredentialResolver>) -> Self {
        Self {
            resolver,
            roster: Mutex::new(None),
            leases: Mutex::new(HashMap::new()),
            own: Mutex::new(HashMap::new()),
            upstreams: Arc::new(Subscriptions),
        }
    }

    /// Install synthetic per-credential upstreams without enabling gateway vault reads
    /// or declaring a new routing auth method in a shipped build.
    #[cfg(feature = "test-support")]
    pub fn with_test_upstreams(mut self, source: TestUpstreams) -> Self {
        self.upstreams = Arc::new(source);
        self
    }

    /// The module's vault, reached lazily through an SDK consumer authenticated as
    /// the registered module, never through a caller-supplied identity override.
    /// Construction does no I/O, so a vault outage cannot prevent the host starting.
    pub fn claustrum(connection_file: std::path::PathBuf) -> Self {
        Self::new(Arc::new(live::ModuleResolver::new(connection_file)))
    }

    /// The sessions the gateway keeps an account for, for a test.
    #[cfg(test)]
    pub(super) fn kept_sessions(&self) -> Vec<String> {
        let mut kept: Vec<String> = self
            .own
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        kept.sort();
        kept
    }

    /// The subscriptions the vault lists for the module, in credential id order.
    async fn roster(&self) -> Result<Vec<Account>, Refusal> {
        if let Some((read, accounts)) = &*self.roster.lock().unwrap_or_else(|p| p.into_inner()) {
            if read.elapsed() < ROSTER_TTL {
                return Ok(accounts.clone());
            }
        }
        let listing = tokio::time::timeout(VAULT_BUDGET, self.resolver.list_scoped())
            .await
            .map_err(|_| Refusal::vault_unavailable("listing the accounts timed out"))?
            .map_err(|error| vault_refusal(&error, "listing the accounts"))?;
        let mut accounts: Vec<Account> = listing
            .credentials
            .into_iter()
            .filter_map(subscription)
            .collect();
        accounts.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        *self.roster.lock().unwrap_or_else(|p| p.into_inner()) =
            Some((Instant::now(), accounts.clone()));
        Ok(accounts)
    }

    fn forget_roster(&self) {
        *self.roster.lock().unwrap_or_else(|p| p.into_inner()) = None;
    }

    /// Verify the explicitly selected gateway in the module's scoped inventory.
    /// This inventory is never used by the subscription-only own-account chooser.
    async fn gateway_account(&self, choice: &Choice) -> Result<Account, Refusal> {
        let listing = tokio::time::timeout(VAULT_BUDGET, self.resolver.list_scoped())
            .await
            .map_err(|_| Refusal::vault_unavailable("gateway_vault_unavailable"))?
            .map_err(|error| gateway_vault_refusal(&error, "gateway_listing_decode_refused"))?;
        let row = listing
            .credentials
            .into_iter()
            .find(|row| row.id == choice.credential_id)
            .ok_or_else(|| Refusal::lost_login(LostLogin::Removed))?;
        let provider = choice
            .provider
            .as_deref()
            .filter(|provider| !provider.is_empty())
            .ok_or_else(|| Refusal::credential("gateway_provider_missing"))?;
        let account_id = row
            .account_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .unwrap_or(&row.id);
        if row.auth_method.as_deref() != Some(crate::routing::GATEWAY_METHOD)
            || !row.categories.iter().any(|c| c == "llm-gateway")
            || row.state != "active"
            || !row.operations.iter().any(|op| op == "read")
            || !row.provider_ids.iter().any(|id| id == provider)
            || !row.serves.iter().any(|id| id == "anthropic")
            || account_id != choice.account_id
        {
            return Err(Refusal::credential("gateway_credential_ineligible"));
        }
        Ok(Account {
            credential_id: row.id,
            account_id: choice.account_id.clone(),
            plan_tier: row.plan_tier.filter(|tier| !tier.trim().is_empty()),
            routing: Some(choice.clone()),
        })
    }

    /// The token for `account`. Reuse requires the same account, a cache hit less than
    /// a minute old and either no expiry or more than half of [`MIN_TTL_MS`] remaining.
    /// A `fresh` read always goes to the vault.
    pub(super) async fn lease(&self, account: &Account, fresh: bool) -> Result<Lease, Refusal> {
        let gateway = account
            .routing
            .as_ref()
            .is_some_and(|choice| choice.method.as_deref() == Some(crate::routing::GATEWAY_METHOD));
        let now_ms = now_ms();
        if !fresh {
            if let Some((read, lease)) = self
                .leases
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&account.credential_id)
            {
                let lasting = lease
                    .expires_at_ms
                    .is_none_or(|at| at > now_ms.saturating_add(MIN_TTL_MS as i64 / 2));
                if read.elapsed() < LEASE_REUSE && lasting && lease.account == *account {
                    return Ok(lease.clone());
                }
            }
        }
        let read = tokio::time::timeout(
            VAULT_BUDGET,
            self.resolver
                .get_scoped_with_min_ttl(&account.credential_id, MIN_TTL_MS),
        )
        .await
        .map_err(|_| Refusal::vault_unavailable("reading the account's token timed out"))?
        .map_err(|error| {
            if gateway {
                gateway_vault_refusal(&error, "gateway_credential_decode_refused")
            } else {
                vault_refusal(&error, "reading the account's token")
            }
        })?;
        let read_account = read
            .account_id
            .as_deref()
            .or_else(|| gateway.then_some(account.credential_id.as_str()));
        let same = match read_account {
            // A company gateway's credential names its account exactly.
            Some(read) if gateway => read == account.account_id,
            Some(read) => same_claude_account(read, &account.account_id),
            None => false,
        };
        if !same {
            return Err(Refusal::credential(if gateway {
                "gateway_account_mismatch"
            } else {
                "the vault's token belongs to another account than the one chosen"
            }));
        }
        let record_version = read
            .record_version
            .parse()
            .map_err(|_| Refusal::credential("the vault's token record has no usable version"))?;
        let token = read.expose();
        if token.is_empty() || !token.iter().all(u8::is_ascii_graphic) {
            return Err(Refusal::credential(if gateway {
                "gateway_auth_secret_invalid"
            } else {
                "the vault's token can't be sent in a header"
            }));
        }
        let lease = Lease {
            account: account.clone(),
            record_version,
            token: Token(token.into()),
            upstream: if gateway {
                super::vault_upstream::from_read(&read).map_err(|why| Refusal::credential(&why))?
            } else {
                self.upstreams
                    .for_credential(&account.credential_id)
                    .map_err(|why| Refusal::credential(&why))?
            },
            expires_at_ms: read.expires_at_ms,
        };
        self.leases
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(
                account.credential_id.clone(),
                (Instant::now(), lease.clone()),
            );
        Ok(lease)
    }

    /// Tell the vault the provider refused this token (401 or 403), and stop reusing it.
    pub(super) async fn report_auth_failure(&self, lease: &Lease, status: u16) {
        self.leases
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&lease.account.credential_id);
        let report = self.resolver.report_auth_failure(
            &lease.account.credential_id,
            lease.record_version,
            status,
        );
        if !matches!(tokio::time::timeout(VAULT_BUDGET, report).await, Ok(Ok(_))) {
            tracing::warn!(target: "claude_code", status,
                "the vault did not take the provider's refusal of a token");
        }
    }
}

/// Whether the gateway may send with a listed row: an active Anthropic OAuth subscription
/// the module may read, naming its account. API keys never qualify.
pub(crate) fn is_subscription(row: &ListedCredential) -> bool {
    row.state == "active" && takes_subscription(row)
}

pub(crate) fn takes_subscription(row: &ListedCredential) -> bool {
    row.auth_method.as_deref() == Some("oauth")
        && row.categories.iter().any(|c| c == "anthropic-native")
        && row.refresh_adapter.as_deref() == Some("anthropic")
        && row.operations.iter().any(|op| op == "read")
        && !row.id.is_empty()
        && row.account_id.as_deref().is_some_and(|id| !id.is_empty())
}

fn subscription(row: ListedCredential) -> Option<Account> {
    is_subscription(&row).then_some(Account {
        account_id: row.account_id?,
        credential_id: row.id,
        plan_tier: row.plan_tier.filter(|tier| !tier.trim().is_empty()),
        routing: None,
    })
}

fn vault_refusal(error: &CredentialResolverError, doing: &str) -> Refusal {
    if let Some(lost) = LostLogin::told_by(error.class) {
        return Refusal::lost_login(lost);
    }
    match error.class {
        CredentialErrorClass::Transport
        | CredentialErrorClass::Transient
        | CredentialErrorClass::Unavailable => {
            Refusal::vault_unavailable(&format!("{doing} failed: {}", error.code()))
        }
        _ => Refusal::credential(&format!("the vault refused {doing}: {}", error.code())),
    }
}

fn gateway_vault_refusal(error: &CredentialResolverError, decode_refusal: &str) -> Refusal {
    if let Some(lost) = LostLogin::told_by(error.class) {
        return Refusal::lost_login(lost);
    }
    match error.class {
        // An unavailable connection or a busy vault says nothing about the key's
        // validity. Claude may retry the request rather than asking for new auth.
        CredentialErrorClass::Transport
        | CredentialErrorClass::Transient
        | CredentialErrorClass::Unavailable => {
            Refusal::vault_unavailable("gateway_vault_unavailable")
        }
        _ => Refusal::credential(decode_refusal),
    }
}

/// The account one request goes out with.
pub(super) struct Chosen {
    pub lease: Lease,
    /// Who chose it. Only an account routing chose has the provider's answer reported
    /// back.
    pub by: ChosenBy,
}

/// Who chose a request's account, and why the gateway did when routing didn't.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ChosenBy {
    Routing,
    /// The gateway: no router chooses accounts here.
    NoRouter,
}

impl ChosenBy {
    pub(super) fn routed(self) -> bool {
        self == Self::Routing
    }

    /// The chooser and the gateway's reason, as the request's log line names them.
    pub(super) fn log_fields(self) -> (&'static str, &'static str) {
        match self {
            Self::Routing => ("routing", "-"),
            Self::NoRouter => ("gateway", "no_router"),
        }
    }
}

/// The account one request goes out on, before its token is read.
pub(super) struct Picked {
    pub account: Account,
    pub by: ChosenBy,
}

impl Picked {
    /// Read the account's token: the request is about to be sent.
    pub(super) async fn lease(self, vault: &Vault) -> Result<Chosen, Refusal> {
        Ok(Chosen {
            lease: vault.lease(&self.account, false).await?,
            by: self.by,
        })
    }
}

/// Choose the account for one model request of `session_ref`, and read its token. The
/// gateway itself picks first and reads the token later ([`pick`]); tests that need a
/// lease at once use this.
#[cfg(test)]
pub(super) async fn choose(
    sessions: &dyn GatewaySessions,
    vault: &Vault,
    session_ref: &str,
    model: &str,
) -> Result<Chosen, Refusal> {
    pick(sessions, vault, session_ref, model, None, "test-request")
        .await?
        .lease(vault)
        .await
}

/// The main-thread step an account is chosen for: its run, and the digest of the messages
/// Claude Code sent ([`crate::claude_code::spend_gate::messages_digest`]).
#[derive(Clone, Copy)]
pub(super) struct MainStep<'a> {
    pub run_id: &'a str,
    pub messages_digest: &'a str,
}

/// Choose the account for one model request of `session_ref` without reading its token,
/// which [`Picked::lease`] does once the request is ready to send. A request whose run is
/// known names its step (`main`), so a run resumed after a spending-limit pause takes back
/// the account routing granted it.
pub(super) async fn pick(
    sessions: &dyn GatewaySessions,
    vault: &Vault,
    session_ref: &str,
    model: &str,
    main: Option<MainStep<'_>>,
    request_id: &str,
) -> Result<Picked, Refusal> {
    let held_until = tokio::time::Instant::now() + HOLD_WAIT_MAX;
    loop {
        let admission = sessions
            .account_for_request(
                session_ref,
                request_id,
                "anthropic",
                model,
                HOLD_WAIT_MAX.as_secs(),
                main.map(|step| (step.run_id, step.messages_digest)),
            )
            .await;
        match admission {
            Admission::Chosen(choice) => {
                return Ok(Picked {
                    account: routed_account(vault, choice).await?,
                    by: ChosenBy::Routing,
                });
            }
            // Routing keeps the session on a blocked account for now. Once the hold is
            // over the gateway asks again, so the request goes out on an account routing
            // admitted for it, never on one an earlier answer named.
            Admission::Hold { retry_after_ms, .. } => {
                let left = held_until.saturating_duration_since(tokio::time::Instant::now());
                if left.is_zero() {
                    return Err(unanswered("routing is still holding the session's account"));
                }
                let wait = Duration::from_millis(retry_after_ms).max(HOLD_RECHECK_MIN);
                tokio::time::sleep(wait.min(left)).await;
            }
            Admission::NoRouter => {
                return own(sessions, vault, session_ref, ChosenBy::NoRouter).await
            }
            Admission::NoRun => return Err(Refusal::no_live_run()),
            Admission::Refused(code) => return Err(refused(&code)),
            Admission::Unavailable(why) => {
                return Err(unanswered(&format!(
                    "routing could not choose an account ({why})"
                )))
            }
        }
    }
}

/// The account routing continues a run on after a usage limit, with its token read.
pub(super) async fn renewed(vault: &Vault, choice: Choice) -> Result<Chosen, Refusal> {
    let picked = Picked {
        account: routed_account(vault, choice).await?,
        by: ChosenBy::Routing,
    };
    picked.lease(vault).await
}

/// Whether two Claude subscription account ids name the same account. The vault writes a
/// Claude login's id either as `<account>` or, once it knows the login's organization, as
/// `<account>:<organization>`, and it rewrites a login from the first form to the second
/// in place. Its listing, its token reads and routing's choice each pick up the rewrite
/// at their own moment, so for a short while they can disagree on the form. The rule is
/// the one the vault and the sign-in plugins use: the parts before the first `:` are
/// equal, and the organization parts are equal or one side has none.
fn same_claude_account(a: &str, b: &str) -> bool {
    let (a_account, a_org) = a.split_once(':').map_or((a, None), |(x, y)| (x, Some(y)));
    let (b_account, b_org) = b.split_once(':').map_or((b, None), |(x, y)| (x, Some(y)));
    a_account == b_account
        && match (a_org, b_org) {
            (Some(a_org), Some(b_org)) => a_org == b_org,
            _ => true,
        }
}

/// The vault's account for `choice`, an account routing admitted: a company gateway's
/// credential it names, or a Claude subscription the module can read.
pub(super) async fn routed_account(vault: &Vault, choice: Choice) -> Result<Account, Refusal> {
    // The test endpoint is an allowlist of synthetic credentials. Only the test
    // gateway can take an API-key choice rather than a Claude subscription.
    #[cfg(feature = "test-support")]
    if choice.method.as_deref() == Some("apikey")
        && matches!(
            vault.upstreams.for_credential(&choice.credential_id),
            Ok(Upstream::SubscriptionStandIn(_))
        )
    {
        return Ok(Account {
            credential_id: choice.credential_id.clone(),
            account_id: choice.account_id.clone(),
            plan_tier: None,
            routing: Some(choice),
        });
    }
    if choice.method.as_deref() == Some(crate::routing::GATEWAY_METHOD) {
        return vault.gateway_account(&choice).await;
    }
    let chosen = |roster: Vec<Account>| {
        roster.into_iter().find(|account| {
            account.credential_id == choice.credential_id
                && same_claude_account(&account.account_id, &choice.account_id)
        })
    };
    let mut found = chosen(vault.roster().await?);
    if found.is_none() {
        // The person may have signed in to it after the kept listing was read.
        vault.forget_roster();
        found = chosen(vault.roster().await?);
    }
    let mut account = found.ok_or_else(|| Refusal::lost_login(LostLogin::Removed))?;
    // While one side still has the bare form, keep the id that names the organization, so
    // the token read is checked against it as well.
    if !account.account_id.contains(':') {
        account.account_id = choice.account_id.clone();
    }
    account.routing = Some(choice);
    Ok(account)
}

/// The account the session used last when routing had no say, or the first subscription
/// the vault lists. Routing never chose it, so it is never reported to routing. The
/// account kept for a session the module no longer hosts is dropped here.
async fn own(
    sessions: &dyn GatewaySessions,
    vault: &Vault,
    session_ref: &str,
    by: ChosenBy,
) -> Result<Picked, Refusal> {
    let roster = vault.roster().await?;
    let kept = {
        let mut own = vault.own.lock().unwrap_or_else(|p| p.into_inner());
        own.retain(|kept, _| kept == session_ref || sessions.hosts(kept));
        own.get(session_ref).cloned()
    };
    let account = kept
        .and_then(|id| roster.iter().find(|account| account.credential_id == id))
        .or_else(|| roster.first())
        .ok_or_else(|| {
            Refusal::credential("the vault lists no Claude subscription the module can read")
        })?
        .clone();
    vault
        .own
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(session_ref.to_owned(), account.credential_id.clone());
    Ok(Picked { account, by })
}

/// Routing refused the session an account, with its refusal code. The request is
/// refused with that code rather than sent on an account routing didn't choose.
fn refused(code: &str) -> Refusal {
    match code {
        // Routing's word for a passing failure of its own: Claude Code may try again.
        "account_selection_unavailable" => {
            unanswered(&format!("routing could not choose an account ({code})"))
        }
        _ => Refusal::credential(&format!("routing refused the session an account ({code})")),
    }
}

/// Routing gave no account for now. Claude Code may send the request again after its
/// backoff, when routing is asked afresh.
fn unanswered(message: &str) -> Refusal {
    Refusal::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "overloaded_error",
        message,
        true,
    )
}

/// What a successful answer says about a routed account, in the relay's report shape:
/// `served` with its quota headers. Any other answer tells routing nothing through this
/// shape; a rate-limit refusal goes to routing as [`rate_limited`] instead.
pub(super) fn report(account: &Account, status: u16, headers: &HeaderMap) -> Option<Value> {
    if !(200..300).contains(&status) {
        return None;
    }
    // Only the subscription quota headers: they are what routing reads, and no other
    // provider header can carry anything routing should keep.
    let quota = cortexkit_anthropic_policy::collect_unified_quota_headers(
        headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes())),
    );
    Some(
        json!({"account_id": account.account_id, "credential_id": account.credential_id,
               "outcome": "served", "headers": quota}),
    )
}

/// A proved subscription limit on a 429, as distinct from an ordinary rate limit.
pub(super) fn rate_limited(
    account: &Account,
    headers: &HeaderMap,
    now: SystemTime,
) -> Option<RateLimited> {
    let limit = cortexkit_anthropic_policy::classify_account_limit_exhausted(
        429,
        header_pairs(headers),
        "",
        now,
    )?;
    let mut kept = cortexkit_anthropic_policy::collect_unified_quota_headers(
        headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes())),
    );
    for name in ["retry-after", "retry-after-ms"] {
        if let Some(value) = headers.get(name) {
            kept.insert(
                name.to_owned(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            );
        }
    }
    let limit_window = match limit.limit_window.as_deref() {
        Some("five_hour" | "5h") => Some("five_hour"),
        Some("seven_day" | "7d") => Some("seven_day"),
        Some("credit") => Some("credit"),
        _ => None,
    };
    let resets_at = limit
        .resets_at_ms
        .zip(limit.resets_at_source)
        .map(|(at, source)| {
            let source = match source.as_str() {
                "header" => ResetSource::Header,
                "body" => ResetSource::Body,
                _ => ResetSource::RetryAfter,
            };
            (at, source)
        });
    Some(RateLimited {
        account: account.routing.clone().unwrap_or_else(|| Choice {
            account_id: account.account_id.clone(),
            credential_id: account.credential_id.clone(),
            paid_credits: false,
            method: None,
            provider: None,
        }),
        limit_window,
        pool: None,
        resets_at,
        headers: kept,
    })
}

pub(super) fn gateway_retry_wait_secs(
    status: u16,
    headers: &HeaderMap,
    now: SystemTime,
) -> Option<f64> {
    retry_wait_secs(status, headers, now).or_else(|| {
        let date = headers.get("retry-after")?.to_str().ok()?;
        let date = jiff::civil::DateTime::strptime("%a, %d %b %Y %H:%M:%S GMT", date).ok()?;
        let timestamp = date.to_zoned(jiff::tz::TimeZone::UTC).ok()?.timestamp();
        let at = u64::try_from(timestamp.as_millisecond()).ok()?;
        Some(at.saturating_sub(millis(now)) as f64 / 1000.0)
    })
}

pub(super) fn backoff_at_ms(received_at: SystemTime, retry_after_secs: Option<f64>) -> u64 {
    let delay = retry_after_secs.map_or(5_000, |secs| (secs * 1_000.0).round() as u64);
    millis(received_at).saturating_add(delay)
}

/// How long the provider asked to wait before the next try, in seconds: its
/// `retry-after-ms` or `retry-after` header, or, for a refusal naming a spent
/// subscription window, the time until that window resets. A `retry-after` given as a
/// date isn't read.
pub(super) fn retry_wait_secs(status: u16, headers: &HeaderMap, now: SystemTime) -> Option<f64> {
    retry_after_secs(headers).or_else(|| {
        let limit = cortexkit_anthropic_policy::classify_account_limit_exhausted(
            status,
            header_pairs(headers),
            "",
            now,
        )?;
        let at = limit.resets_at_ms?;
        Some(at.saturating_sub(millis(now)) as f64 / 1000.0)
    })
}

fn retry_after_secs(headers: &HeaderMap) -> Option<f64> {
    let number = |name: &str| {
        headers
            .get(name)?
            .to_str()
            .ok()?
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite() && *n >= 0.0)
    };
    number("retry-after-ms")
        .map(|ms| ms / 1000.0)
        .or_else(|| number("retry-after"))
}

fn header_pairs(headers: &HeaderMap) -> impl Iterator<Item = (&str, &str)> {
    headers
        .iter()
        .filter_map(|(name, value)| value.to_str().ok().map(|v| (name.as_str(), v)))
}

pub(super) fn millis(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}
