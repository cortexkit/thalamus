//! A stand-in vault behind the relay's [`Vault`] seam: the only fake the relay's tests
//! use. Its replies follow the vault's credential, usage and login condition wire
//! examples, with extra rows so every share has members and non-members. It records
//! every request body, so a test can check what the module sent.

use super::server::NOT_FOUND;
use super::vault::{End, Failure, Service, Stream, Vault};
use async_trait::async_trait;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex};
use tokio::sync::mpsc;

/// The listing's rows. The first five are the fixture's `credential.list_scoped` reply
/// rows, unchanged; the rest follow their shape.
pub(crate) const ROWS: &[&str] = &[
    r#"{"auth_method":"antigravity","categories":["llm-provider"],"id":"antigravity:google","operations":["read"],"provider_ids":["google-antigravity"],"record_version":5,"refresh_adapter":"antigravity","serves":["google","anthropic","openai"],"state":"active","type":"oauth"}"#,
    r#"{"auth_method":"apikey","categories":["llm-provider"],"id":"apikey:openrouter","operations":["read"],"provider_ids":["openrouter"],"record_version":3,"serves":["anthropic","openai","google","xai","deepseek"],"state":"active","type":"apikey"}"#,
    r#"{"auth_method":"chatgpt","categories":["llm-provider"],"id":"chatgpt:openai","operations":["read"],"plan_tier":"pro_200","plan_tier_source":"detected","provider_ids":[],"record_version":11,"refresh_adapter":"openai","serves":["openai"],"state":"active","type":"oauth"}"#,
    r#"{"categories":["github-app-native"],"id":"github_app:example-app","operations":["read"],"provider_ids":[],"record_version":2,"refresh_adapter":"github_app","serves":[],"state":"active","type":"github_app"}"#,
    r#"{"account_id":"00000000-0000-4000-8000-000000000000","auth_method":"oauth","categories":["anthropic-native","llm-provider"],"email":"consumer@example.invalid","id":"oauth:anthropic","operations":["read"],"org_name":"Example Org","plan_tier":"max_20x","plan_tier_source":"operator","provider_ids":["anthropic","claude-code"],"record_version":232,"refresh_adapter":"anthropic","serves":["anthropic"],"state":"active","type":"oauth"}"#,
    r#"{"auth_method":"apikey","categories":["llm-provider"],"id":"apikey:anthropic","operations":["read"],"provider_ids":["anthropic-platform"],"record_version":4,"serves":["anthropic"],"state":"active","type":"apikey"}"#,
    r#"{"auth_method":"apikey","categories":["llm-provider"],"id":"apikey:openai","operations":["read"],"provider_ids":["openai-platform"],"record_version":6,"serves":["openai"],"state":"active","type":"apikey"}"#,
    r#"{"auth_method":"apikey","categories":["llm-provider"],"id":"apikey:openai:legacy","operations":["read"],"provider_ids":["openai"],"record_version":1,"serves":["openai"],"state":"active","type":"apikey"}"#,
    r#"{"auth_method":"apikey","categories":["llm-provider"],"id":"apikey:anthropic:legacy","operations":["read"],"provider_ids":["anthropic"],"record_version":1,"serves":["anthropic"],"state":"active","type":"apikey"}"#,
    r#"{"auth_method":"apikey","categories":["llm-provider"],"id":"apikey:google","operations":["read"],"provider_ids":["google"],"record_version":7,"serves":["google"],"state":"active","type":"apikey"}"#,
    r#"{"auth_method":"apikey","categories":["llm-provider"],"id":"apikey:deepseek","operations":["read"],"provider_ids":["deepseek"],"record_version":8,"serves":["deepseek"],"state":"active","type":"apikey"}"#,
    r#"{"account_id":"11111111-1111-4111-8111-111111111111","auth_method":"oauth","categories":["llm-provider"],"id":"oauth:cursor","operations":["read"],"provider_ids":["cursor"],"record_version":9,"refresh_adapter":"cursor","serves":["anthropic","openai"],"state":"active","type":"oauth"}"#,
    r#"{"auth_method":"apikey","categories":["anthropic-native"],"id":"apikey:anthropic:outside","operations":["read"],"provider_ids":["deepseek"],"record_version":1,"serves":["anthropic"],"state":"active","type":"apikey"}"#,
    r#"{"categories":["llm-provider"],"id":"signing:no-method","operations":["read"],"provider_ids":[],"record_version":1,"serves":[],"state":"active","type":"signing_key"}"#,
];

/// Each plugin's share of [`ROWS`], by credential id.
pub(crate) const SHARES: &[(&str, &[&str])] = &[
    ("anthropic-auth", &["oauth:anthropic"]),
    ("openai-auth", &["chatgpt:openai"]),
    ("antigravity-auth", &["antigravity:google"]),
    (
        "claustrum-auth",
        &[
            "apikey:openrouter",
            "apikey:anthropic",
            "apikey:openai",
            "apikey:google",
            "apikey:deepseek",
            "oauth:cursor",
        ],
    ),
];

/// The listing's `view` and grants, as the fixture's `list_only_reply` carries them.
pub(crate) const VIEW: &str = "0GMjpr28i6Slz1xMqyevm73ZGL6qMU/yR0DehAT6OsA=";

pub(crate) fn listing() -> String {
    format!(
        r#"{{"result":{{"credentials":[{}],"grant_tuples":[{{"operation":"read","selector":"llm-provider","selector_kind":"category"}}],"grants":1,"view":"{VIEW}"}}}}"#,
        ROWS.join(",")
    )
}

pub(crate) const CONDITION_OPS: &str =
    include_str!("../../test-vectors/claustrum-login-conditions-v1/consumer-ops.json");
static CONDITION_REPLIES: LazyLock<Value> =
    LazyLock::new(|| serde_json::from_str(CONDITION_OPS).unwrap());

pub(crate) fn condition_reply(sample: &str) -> String {
    CONDITION_REPLIES.get(sample).unwrap().to_string()
}

/// The fixture's `credential.get` reply with every optional field present, served for
/// `credential_id` (the scoped reply echoes the id it was asked for).
pub(crate) fn receipt(credential_id: &str) -> String {
    format!(
        r#"{{"result":{{"account_id":"00000000-0000-4000-8000-000000000000","credential_id":"{credential_id}","email":"consumer@example.invalid","expires_at_ms":1900000000000,"org_name":"Example Org","payload":[102,105,120,116,117,114,101,45,110,111,116,45,97,45,115,101,99,114,101,116],"project_id":"example-project-000000","record_version":42}}}}"#
    )
}

/// The fixture's two `auth.watch_scoped` notices.
pub(crate) const NOTICES: [&str; 2] = [
    r#"{"epoch":"00000000000000000000000000000000","keys":"gWYprQh+NPmmtg2ZrKBrOv9X/F9BYAiK+6rtaHR2xxA=","kind":"changed","seq":1,"view":"WJ4kwtxL+iITIKBjbo2xVnNBe5EIH6Xu+QGOrGBoIKs="}"#,
    r#"{"epoch":"00000000000000000000000000000000","keys":"gWYprQh+NPmmtg2ZrKBrOv9X/F9BYAiK+6rtaHR2xxA=","kind":"changed","seq":2,"view":"voJahchvv3WOVUvaYC1dqSvNT7k4hUZZrrLYEujPSkg="}"#,
];

/// An insula `usage.get` reply in the shape common-auth reads (`result` holds the
/// entries): one entry per share by account or credential, one naming nobody's account,
/// one naming nobody's account with the email of anthropic-auth's account (an email never
/// counts), and a provider-level error entry, which names no account or credential.
pub(crate) const USAGE: &str = r#"{"completeProviders":["claude","codex"],"result":[{"account":"00000000-0000-4000-8000-000000000000","fetchedAt":"2026-11-07T10:00:00Z","provider":"claude","usage":{"primary":{"usedPercent":41}}},{"credentialRef":"chatgpt:openai","fetchedAt":"2026-11-07T10:00:00Z","provider":"codex","usage":{"primary":{"usedPercent":12}}},{"account":"99999999-9999-4999-8999-999999999999","fetchedAt":"2026-11-07T10:00:00Z","provider":"claude","usage":{"primary":{"usedPercent":90}}},{"account":"88888888-8888-4888-8888-888888888888","email":"consumer@example.invalid","fetchedAt":"2026-11-07T10:00:00Z","provider":"claude","usage":{"primary":{"usedPercent":77}}},{"errorClass":"upstream_failed","fetchedAt":"2026-11-07T10:00:00Z","provider":"gemini"}]}"#;

enum Pushed {
    Notice(Vec<u8>),
    #[cfg(unix)]
    End(End),
}

struct OpenWatch {
    service: Service,
    events: mpsc::UnboundedSender<Pushed>,
}

/// The stand-in vault and insula.
pub(crate) struct StandIn {
    /// Every request body, by the service it went to, in order.
    pub requests: Mutex<Vec<(Service, String)>>,
    /// The listing reply.
    pub listing: Mutex<String>,
    /// `credential.get_scoped` replies by credential id; an id without one is answered
    /// with claustrum's uniform refusal.
    pub receipts: Mutex<HashMap<String, String>>,
    pub usage: Mutex<String>,
    /// Select a published reply without reproducing the vault's condition policy.
    pub condition_report: Mutex<&'static str>,
    pub condition_clear: Mutex<&'static str>,
    watches: Mutex<Vec<OpenWatch>>,
    /// How many watches were opened, by service.
    pub opened: Mutex<Vec<Service>>,
    unreachable: AtomicBool,
}

/// The account [`receipt`] and [`USAGE`] name.
pub(crate) const ACCOUNT: &str = "00000000-0000-4000-8000-000000000000";

impl StandIn {
    /// Answers `credential.get_scoped` for `credential` with `token`, as the listing's
    /// account [`ACCOUNT`].
    pub(crate) fn serve_account(&self, credential: &str, token: &str) {
        let mut listing = self.listing.lock().unwrap();
        let mut body: serde_json::Value = serde_json::from_str(&listing).unwrap();
        let row = body["result"]["credentials"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|row| row["id"] == credential)
            .unwrap();
        row["account_id"] = serde_json::json!(ACCOUNT);
        if credential == "chatgpt:openai" {
            row["categories"] = serde_json::json!(["llm-provider", "openai-native"]);
        }
        let record_version = row["record_version"].as_u64().unwrap();
        *listing = body.to_string();
        self.receipts.lock().unwrap().insert(
            credential.to_owned(),
            serde_json::json!({"result": {
                "account_id": ACCOUNT, "credential_id": credential,
                "expires_at_ms": 4_000_000_000_000_u64, "payload": token.as_bytes(),
                "record_version": record_version,
            }})
            .to_string(),
        );
    }

    /// Gives the Claude and ChatGPT accounts a usage reading taken now, with room left.
    pub(crate) fn refresh_usage(&self) {
        let mut usage = self.usage.lock().unwrap();
        let mut body: serde_json::Value = serde_json::from_str(&usage).unwrap();
        let now = jiff::Timestamp::now();
        let reset = (now + jiff::SignedDuration::from_secs(14_400)).to_string();
        for row in body["result"].as_array_mut().unwrap() {
            if row.get("usage").is_some() {
                row["fetchedAt"] = serde_json::json!(now.to_string());
            }
            let is_anthropic = row["provider"] == "claude" && row["account"] == ACCOUNT;
            if row["credentialRef"] == "chatgpt:openai" || is_anthropic {
                row["usage"] = serde_json::json!({
                    "primary": {"usedPercent": 1, "windowMinutes": 300, "resetsAt": reset},
                    "secondary": {"usedPercent": 1, "windowMinutes": 10080, "resetsAt": reset},
                });
            }
        }
        *usage = body.to_string();
    }

    /// A ChatGPT access token that names [`ACCOUNT`] and has no real signature.
    pub(crate) fn chatgpt_token() -> String {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let claims =
            serde_json::json!({"https://api.openai.com/auth": {"chatgpt_account_id": ACCOUNT}});
        format!(
            "e30.{}.fixture-not-a-signature",
            URL_SAFE_NO_PAD.encode(claims.to_string())
        )
    }

    pub(crate) fn new() -> std::sync::Arc<Self> {
        let receipts = ROWS
            .iter()
            .map(|row| serde_json::from_str::<serde_json::Value>(row).unwrap())
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .map(|id| (id.clone(), receipt(&id)))
            .collect();
        std::sync::Arc::new(Self {
            requests: Mutex::default(),
            listing: Mutex::new(listing()),
            receipts: Mutex::new(receipts),
            usage: Mutex::new(USAGE.to_owned()),
            condition_report: Mutex::new("report_verification_required"),
            condition_clear: Mutex::new("clear_applied"),
            watches: Mutex::default(),
            opened: Mutex::default(),
            unreachable: AtomicBool::new(false),
        })
    }

    /// From now on, list only the logins with these ids.
    pub(crate) fn list_only(&self, ids: &[&str]) {
        let mut body: Value = serde_json::from_str(&listing()).unwrap();
        let rows = body["result"]["credentials"].as_array_mut().unwrap();
        rows.retain(|row| ids.contains(&row["id"].as_str().unwrap()));
        assert_eq!(rows.len(), ids.len(), "no such login: {ids:?}");
        *self.listing.lock().unwrap() = body.to_string();
    }

    /// How often the vault was asked for its logins.
    pub(crate) fn listings(&self) -> usize {
        self.sent(Service::Claustrum, "credential.list_scoped")
            .len()
    }

    /// Answer every request as a daemon that can't be reached would.
    #[cfg(unix)]
    pub(crate) fn set_unreachable(&self, unreachable: bool) {
        self.unreachable.store(unreachable, Ordering::SeqCst);
    }

    /// The request bodies sent to `service` naming `method`, parsed.
    pub(crate) fn sent(&self, service: Service, method: &str) -> Vec<serde_json::Value> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(to, _)| *to == service)
            .map(|(_, body)| serde_json::from_str::<serde_json::Value>(body).unwrap())
            .filter(|body| body["method"] == method)
            .collect()
    }

    /// Send `notice` on every open watch of `service`.
    pub(crate) fn notify(&self, service: Service, notice: &str) {
        for watch in self.watches.lock().unwrap().iter() {
            if watch.service == service {
                let _ = watch
                    .events
                    .send(Pushed::Notice(notice.as_bytes().to_vec()));
            }
        }
    }

    /// End every open watch of `service` with `end`.
    #[cfg(unix)]
    pub(crate) fn end_watches(&self, service: Service, end: End) {
        let mut watches = self.watches.lock().unwrap();
        for watch in watches.iter().filter(|watch| watch.service == service) {
            let _ = watch.events.send(Pushed::End(end.clone()));
        }
        watches.retain(|watch| watch.service != service);
    }

    /// How many watches of `service` are open now: opened and neither ended nor dropped.
    pub(crate) fn open_watches(&self, service: Service) -> usize {
        let mut watches = self.watches.lock().unwrap();
        watches.retain(|watch| !watch.events.is_closed());
        watches
            .iter()
            .filter(|watch| watch.service == service)
            .count()
    }
}

#[async_trait]
impl Vault for StandIn {
    async fn call(&self, service: Service, body: Vec<u8>) -> Result<Vec<u8>, Failure> {
        let text = String::from_utf8(body).unwrap();
        self.requests.lock().unwrap().push((service, text.clone()));
        if self.unreachable.load(Ordering::SeqCst) {
            return Err(Failure::Unreachable);
        }
        let request: serde_json::Value = serde_json::from_str(&text).unwrap();
        let reply = match (service, request["method"].as_str().unwrap_or_default()) {
            (Service::Claustrum, "credential.list_scoped") => self.listing.lock().unwrap().clone(),
            (Service::Claustrum, "credential.get_scoped") => self
                .receipts
                .lock()
                .unwrap()
                .get(
                    request["params"]["credential_id"]
                        .as_str()
                        .unwrap_or_default(),
                )
                .cloned()
                .unwrap_or_else(|| NOT_FOUND.to_owned()),
            (Service::Claustrum, "credential.status") => format!(
                r#"{{"result":{{"credential_id":{},"last_error_code":null,"lease_held":true,"ready":true,"record_version":42,"stale_pending":false}}}}"#,
                request["params"]["credential_id"]
            ),
            (Service::Claustrum, "credential.report_auth_failure")
            | (Service::Claustrum, "usage.report_scoped") => {
                r#"{"result":{"accepted":true}}"#.into()
            }
            (Service::Claustrum, "credential.report_condition") => {
                condition_reply(*self.condition_report.lock().unwrap())
            }
            (Service::Claustrum, "credential.clear_condition") => {
                condition_reply(*self.condition_clear.lock().unwrap())
            }
            (Service::Insula, "usage.get") => self.usage.lock().unwrap().clone(),
            _ => return Err(Failure::Refused("unknown_method".into())),
        };
        Ok(reply.into_bytes())
    }

    async fn subscribe(&self, service: Service, body: Vec<u8>) -> Result<Box<dyn Stream>, Failure> {
        self.requests
            .lock()
            .unwrap()
            .push((service, String::from_utf8(body).unwrap()));
        if self.unreachable.load(Ordering::SeqCst) {
            return Err(Failure::Unreachable);
        }
        let (events, received) = mpsc::unbounded_channel();
        self.opened.lock().unwrap().push(service);
        self.watches
            .lock()
            .unwrap()
            .push(OpenWatch { service, events });
        Ok(Box::new(StandInStream {
            events: received,
            end: None,
        }))
    }
}

struct StandInStream {
    events: mpsc::UnboundedReceiver<Pushed>,
    end: Option<End>,
}

#[async_trait]
impl Stream for StandInStream {
    async fn next(&mut self) -> Option<Vec<u8>> {
        if self.end.is_some() {
            return None;
        }
        match self.events.recv().await {
            Some(Pushed::Notice(body)) => Some(body),
            #[cfg(unix)]
            Some(Pushed::End(end)) => {
                self.end = Some(end);
                None
            }
            None => {
                self.end = Some(End::Lost);
                None
            }
        }
    }

    async fn end(&mut self) -> End {
        self.end.clone().unwrap_or(End::Lost)
    }
}
