//! The auth plugins' `billing` report, as the module reads it, and the payer row a report
//! becomes.
//!
//! common-auth sends one report per physical model request through the routing accessor
//! (`handle.report`), after the request ends. Every member name the module reads is in
//! [`names`], so a rename the plugins make is one edit there.
//!
//! The report's `usage` is already normalized by the plugin (`input`, `output`,
//! `cache_read`, `cache_write` or `cache_write_5m` + `cache_write_1h`, `reasoning`,
//! `reasoning_included_in_output`), with counts the provider didn't report left out.
//! [`usage_json`] maps it onto the payer store's `bill-attempts/v1` usage shape.
//!
//! The end-of-request part may also carry `cache`, the step's actual cache facts
//! ([`cortexkit_role_llm_runner::cache::Report`]): `ttl_ms` or `implicit: true`, never
//! both, and `warming` or `chain` when the plugin knows them. A malformed `chain` is
//! dropped on its own. If the rest of `cache` is malformed, all cache facts are dropped.
//! The usage and the payer row are kept, and a warning names the attempt and the failing
//! field. A report without `cache` is read as before.
use cortexkit_role_llm_runner::cache::{Chain, Report as CacheReport};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Every member of a `billing` report the module reads, by its name in the report.
pub mod names {
    pub const KIND: &str = "kind";
    /// The value of [`KIND`] that makes a routing report a billing report.
    pub const BILLING: &str = "billing";
    pub const ATTEMPT_ID: &str = "attempt_id";
    pub const REQUEST_KIND: &str = "request_kind";
    pub const CREDENTIAL_ID: &str = "credential_id";
    pub const STEP_TOKEN: &str = "step_token";
    pub const ACCOUNT_ID: &str = "account_id";
    pub const PROVIDER: &str = "provider";
    pub const MODEL: &str = "model";
    pub const PROVIDER_REQUEST_ID: &str = "provider_request_id";
    pub const PROVIDER_RESPONSE_ID: &str = "provider_response_id";
    pub const USER_MESSAGE_ID: &str = "user_message_id";
    pub const STATUS: &str = "status";
    pub const OUTCOME: &str = "outcome";
    /// The step's cache facts, on the end-of-request part (the part that has `outcome`).
    pub const CACHE: &str = "cache";
    pub const CHAIN: &str = "chain";
    pub const USAGE: &str = "usage";
    pub const USAGE_BY_MODEL: &str = "usage_by_model";
    /// A `usage_by_model` entry's model.
    pub const MODEL_USED: &str = "model_used";
    pub const ATTEMPT: &str = "attempt";
    pub const CHARGE_BASIS: &str = "charge_basis";

    /// The counts inside a `usage` object.
    pub const INPUT: &str = "input";
    pub const OUTPUT: &str = "output";
    pub const CACHE_READ: &str = "cache_read";
    pub const CACHE_WRITE: &str = "cache_write";
    pub const CACHE_WRITE_5M: &str = "cache_write_5m";
    pub const CACHE_WRITE_1H: &str = "cache_write_1h";
    pub const REASONING: &str = "reasoning";
    /// Whether `output` already counts `reasoning`.
    pub const REASONING_INCLUDED: &str = "reasoning_included_in_output";

    /// The plugin's request kinds (OpenCode's hook kinds, and common-auth's own).
    pub const PRIMARY: &str = "primary";
    pub const TITLE: &str = "title";
    pub const COMPACTION: &str = "compaction";
    pub const GENERATE: &str = "generate";
    pub const KEEP_WARM: &str = "keep_warm";
    pub const PRIME: &str = "prime";

    /// The outcome of a request whose reply was handed back whole.
    pub const COMPLETED: &str = "completed";
    /// The outcome of a request whose reply was cut off partway.
    pub const CUT: &str = "cut";
    /// The outcome of a request the provider refused, or whose reply never arrived.
    pub const FAILED: &str = "failed";
}

/// The `request_kind` values a payer row may carry (contract §2). Any other value makes
/// the row unreadable to Astrocyte.
pub mod kinds {
    pub const MAIN: &str = "main";
    pub const KEEP_WARM: &str = "keep_warm";
    pub const PRIME: &str = "prime";
    pub const RESEND_FIRST_ATTEMPT: &str = "resend_first_attempt";
    pub const FAILED_BEFORE_ROW: &str = "failed_before_row";
    pub const TITLE: &str = "title";
    pub const COMPACTION_HOOK: &str = "compaction_hook";
    pub const GENERATE: &str = "generate";
    /// A fork's one model request on a Pi head (`runner::fork::pi`): it has no transcript
    /// row, and the module bills it from the answer the extension hands back.
    pub const FORK_ANSWER: &str = "fork_answer";
}

/// The charge bases a payer row may state; anything else is left out (NULL, unknown).
const CHARGE_BASES: &[&str] = &["subscription_included", "metered_api"];

/// A request's token counts, as the plugin normalized them. A count the provider didn't
/// report is `None`, never 0.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_5m: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_1h: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_included_in_output: Option<bool>,
}

impl Usage {
    /// The counts in the plugin's `usage` object. A member that isn't a non-negative
    /// integer is taken as not reported.
    fn read(value: &Value) -> Option<Self> {
        let object = value.as_object()?;
        let count = |name: &str| object.get(name).and_then(Value::as_u64);
        Some(Self {
            input: count(names::INPUT),
            output: count(names::OUTPUT),
            cache_read: count(names::CACHE_READ),
            cache_write: count(names::CACHE_WRITE),
            cache_write_5m: count(names::CACHE_WRITE_5M),
            cache_write_1h: count(names::CACHE_WRITE_1H),
            reasoning: count(names::REASONING),
            reasoning_included_in_output: object
                .get(names::REASONING_INCLUDED)
                .and_then(Value::as_bool),
        })
    }

    /// The total of cache writes: `cache_write` when the plugin gave it, otherwise the
    /// splits it gave added up.
    pub(crate) fn cache_write_total(&self) -> Option<u64> {
        self.cache_write
            .or_else(|| match (self.cache_write_5m, self.cache_write_1h) {
                (None, None) => None,
                (a, b) => Some(a.unwrap_or(0).saturating_add(b.unwrap_or(0))),
            })
    }

    /// Whether the plugin reported any count at all.
    pub(crate) fn has_counts(&self) -> bool {
        self.input.is_some()
            || self.output.is_some()
            || self.cache_read.is_some()
            || self.cache_write_total().is_some()
            || self.reasoning.is_some()
    }
}

/// One model's share of a request a fallback served with more than one model.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelUsage {
    pub model_used: String,
    pub usage: Usage,
}

/// One `billing` report, read and checked.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub attempt_id: String,
    /// The sign-in plugin saw an empty balance before any reply. This attempt
    /// has no transcript row, even when another key answers the same request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) billing_exhausted: bool,
    /// The plugin's request kind, as it sent it.
    pub request_kind: String,
    /// The vault record id of the login the request went out on.
    pub credential_id: String,
    /// Evidence fixed when this attempt's credential was selected, not its model provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sign_in: Option<cortexkit_role_routing::sign_in::AttemptSignIn>,
    #[serde(
        default,
        deserialize_with = "crate::routing::read_paid_credits",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub paid_credits: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    /// Runner-owned match key. The wire reader never accepts an admission ID from a plugin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_id: Option<String>,
    /// Opaque to the reporter; accepted only for Claude Code and validated at intake.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_token: Option<String>,
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_response_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<u64>,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_by_model: Option<Vec<ModelUsage>>,
    /// The request's attempt within the turn: 1 for a new request, more for a retry of
    /// the request before it.
    pub attempt: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub charge_basis: Option<String>,
    /// Cache lifetime and warming from the end-of-request part, when valid and reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<CacheReport>,
    /// Stored outside `cache` so an older runner can read a queued report after rollback:
    /// it ignores new members of this record but rejects unknown members inside `cache`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_chain: Option<Chain>,
    /// Kept as an optional outer member so an older runner can read a queued report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback: Option<Fallback>,
    /// Runner-owned attribution while an interrupted Claude Code response waits for its journal row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) gateway_run: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fallback {
    pub host_request_id: Option<String>,
    pub refused: bool,
}

/// What [`Report::read`] made of a routing report.
#[derive(Debug, PartialEq, Eq)]
pub enum Read {
    /// Not a billing report: the caller leaves it to the other report readers.
    NotBilling,
    /// The part of a billing report sent when the response starts, carrying only cache
    /// facts. Taken and ignored: the part sent when the request ends carries the rest.
    Early,
    /// A billing report missing a member the payer row needs, or carrying one of the
    /// wrong type: taken and dropped, with the member's name.
    Malformed(&'static str),
    Billing(Box<Report>),
}

/// How the module records a request of the report's kind.
#[derive(Debug, PartialEq, Eq)]
pub enum Class {
    /// OpenCode's `primary`: the reply becomes a transcript row, so the report waits to be
    /// matched to that row.
    Primary,
    /// A kind with no row by construction, written at once with its own usage.
    RowLess(&'static str),
}

/// Check the rest of `cache` before decoding `chain` separately, so only a bad
/// `chain` can be dropped without dropping all cache facts.
fn read_cache(value: Option<&Value>, attempt_id: &str) -> (Option<CacheReport>, Option<Chain>) {
    let Some(mut value) = value.cloned() else {
        return (None, None);
    };
    let chain = value
        .as_object_mut()
        .and_then(|cache| cache.remove(names::CHAIN));
    let chain_only = chain.is_some() && value.as_object().is_some_and(Map::is_empty);
    let facts = match serde_json::from_value::<CacheReport>(value) {
        Ok(facts) => facts,
        Err(error) => {
            tracing::warn!(target: "payer", reason = "cache_facts_unusable", attempt_id,
                field = names::CACHE, %error, "a billing report's cache facts were left out");
            return (None, None);
        }
    };
    // Serde also accepts positional arrays for structs. Only the named member split
    // out above can carry a chain; never store one inside the old, closed cache shape.
    if facts.chain.is_some() {
        warn_cache(attempt_id, names::CACHE);
        return (None, None);
    }
    if let Err(field) = facts.check() {
        warn_cache(attempt_id, field);
        return (None, None);
    }
    let chain = chain.and_then(|value| read_cache_chain(value, attempt_id));
    ((!chain_only).then_some(facts), chain)
}

fn read_cache_chain(value: Value, attempt_id: &str) -> Option<Chain> {
    let decoded = match value {
        Value::Object(_) => serde_json::from_value::<Chain>(value).map_err(|_| "cache.chain"),
        _ => Err("cache.chain"),
    };
    let checked = decoded
        .map(|chain| CacheReport::default().with_chain(chain))
        .and_then(|facts| facts.check().map(|()| facts));
    match checked {
        Ok(facts) => facts.chain,
        Err(field) => {
            tracing::warn!(target: "payer", reason = "cache_facts_unusable", attempt_id, field,
                "a billing report's cache chain was left out");
            None
        }
    }
}

fn warn_cache(attempt_id: &str, field: &str) {
    tracing::warn!(target: "payer", reason = "cache_facts_unusable", attempt_id, field,
        "a billing report's cache facts were left out");
}

/// The sign-in that a plugin names for the login of this request. A fact that is missing or
/// unusable is left out, and never makes the bill itself unreadable.
fn read_sign_in(value: &Value) -> Option<cortexkit_role_routing::sign_in::AttemptSignIn> {
    let fact = |name: &str| {
        value[name]
            .as_str()
            .filter(|text| !text.is_empty() && text.len() <= 256)
            .map(str::to_owned)
    };
    cortexkit_role_routing::sign_in::AttemptSignIn::known(fact("provider"), fact("auth_method"))
}

impl Report {
    /// Read `report`, a routing report the plugin sent.
    pub fn read(report: &Value) -> Read {
        if report[names::KIND] != names::BILLING {
            return Read::NotBilling;
        }
        // Only the part sent when the request ends has an outcome; ignore preliminary parts.
        if report.get(names::OUTCOME).is_none_or(Value::is_null) {
            return Read::Early;
        }
        let text = |name: &'static str| -> Result<String, &'static str> {
            report[name]
                .as_str()
                .filter(|text| !text.is_empty())
                .map(str::to_owned)
                .ok_or(name)
        };
        let optional = |name: &'static str| -> Option<String> {
            report[name]
                .as_str()
                .filter(|text| !text.is_empty())
                .map(str::to_owned)
        };
        let read = || -> Result<Report, &'static str> {
            let usage_by_model = match report.get(names::USAGE_BY_MODEL) {
                None | Some(Value::Null) => None,
                Some(Value::Array(entries)) => Some(
                    entries
                        .iter()
                        .map(|entry| {
                            Ok(ModelUsage {
                                model_used: entry[names::MODEL_USED]
                                    .as_str()
                                    .filter(|text| !text.is_empty())
                                    .ok_or(names::USAGE_BY_MODEL)?
                                    .to_owned(),
                                usage: Usage::read(&entry[names::USAGE])
                                    .ok_or(names::USAGE_BY_MODEL)?,
                            })
                        })
                        .collect::<Result<Vec<_>, &'static str>>()?,
                )
                .filter(|entries| !entries.is_empty()),
                Some(_) => return Err(names::USAGE_BY_MODEL),
            };
            let usage = match report.get(names::USAGE) {
                None | Some(Value::Null) => None,
                Some(value) => Some(Usage::read(value).ok_or(names::USAGE)?),
            };
            let attempt = match report.get(names::ATTEMPT) {
                None | Some(Value::Null) => 1,
                Some(value) => value
                    .as_u64()
                    .filter(|attempt| *attempt > 0)
                    .ok_or(names::ATTEMPT)?,
            };
            let attempt_id = text(names::ATTEMPT_ID)?;
            let fallback = &report["fallback"];
            let host_request_id = fallback["host_request_id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .map(str::to_owned);
            let refused = fallback["role"] == "refused";
            let mut parsed = Report {
                attempt_id,
                billing_exhausted: report["billing_exhausted"] == true,
                request_kind: text(names::REQUEST_KIND)?,
                credential_id: text(names::CREDENTIAL_ID)?,
                sign_in: read_sign_in(&report["sign_in"]),
                paid_credits: report["paid_credits"] == true,
                account_id: optional(names::ACCOUNT_ID),
                admission_id: None,
                step_token: optional(names::STEP_TOKEN),
                provider: text(names::PROVIDER)?,
                model: text(names::MODEL)?,
                provider_request_id: optional(names::PROVIDER_REQUEST_ID),
                provider_response_id: optional(names::PROVIDER_RESPONSE_ID),
                user_message_id: optional(names::USER_MESSAGE_ID),
                status: report[names::STATUS].as_u64(),
                outcome: text(names::OUTCOME)?,
                usage,
                usage_by_model,
                attempt,
                charge_basis: optional(names::CHARGE_BASIS)
                    .filter(|basis| CHARGE_BASES.contains(&basis.as_str())),
                cache: None,
                cache_chain: None,
                gateway_run: None,
                fallback: (host_request_id.is_some() || refused).then_some(Fallback {
                    host_request_id,
                    refused,
                }),
            };
            // A malformed payer report is refused without also warning about its cache.
            (parsed.cache, parsed.cache_chain) =
                read_cache(report.get(names::CACHE), &parsed.attempt_id);
            Ok(parsed)
        };
        match read() {
            Ok(report) => Read::Billing(Box::new(report)),
            Err(member) => Read::Malformed(member),
        }
    }

    pub(crate) fn fallback_host_request_id(&self) -> Option<&str> {
        self.fallback.as_ref()?.host_request_id.as_deref()
    }

    pub(crate) fn is_refused_fallback(&self) -> bool {
        self.fallback
            .as_ref()
            .is_some_and(|fallback| fallback.refused)
    }

    /// How a request of this report's kind is recorded, or `None` for a kind the module
    /// doesn't know, which no payer row may carry.
    pub fn class(&self) -> Option<Class> {
        Some(match self.request_kind.as_str() {
            names::PRIMARY
                if self.billing_exhausted
                    && self.outcome == names::FAILED
                    && self.status == Some(402)
                    && self.usage.is_none()
                    && self.usage_by_model.is_none() =>
            {
                Class::RowLess(kinds::FAILED_BEFORE_ROW)
            }
            names::PRIMARY => Class::Primary,
            names::TITLE => Class::RowLess(kinds::TITLE),
            // Hook-kind compaction, told apart from an agent named `compaction`, whose
            // requests are `primary`.
            names::COMPACTION => Class::RowLess(kinds::COMPACTION_HOOK),
            names::GENERATE => Class::RowLess(kinds::GENERATE),
            names::KEEP_WARM => Class::RowLess(kinds::KEEP_WARM),
            names::PRIME => Class::RowLess(kinds::PRIME),
            _ => return None,
        })
    }

    /// Whether the provider handed the reply back whole.
    pub(crate) fn completed(&self) -> bool {
        self.outcome == names::COMPLETED
    }

    /// Whether the report carries any count, in `usage` or `usage_by_model`.
    pub(crate) fn has_usage(&self) -> bool {
        self.usage_by_model
            .as_ref()
            .is_some_and(|entries| entries.iter().any(|entry| entry.usage.has_counts()))
            || self.usage.as_ref().is_some_and(Usage::has_counts)
    }

    /// The request's counts summed over the models that served it, as a transcript row
    /// holding the whole request stores them: `usage_by_model` added up when there is
    /// one, otherwise `usage`.
    pub fn total(&self) -> Option<Usage> {
        let Some(entries) = &self.usage_by_model else {
            return self.usage.clone();
        };
        let add = |a: Option<u64>, b: Option<u64>| match (a, b) {
            (None, None) => None,
            (a, b) => Some(a.unwrap_or(0).saturating_add(b.unwrap_or(0))),
        };
        let mut total = Usage::default();
        for entry in entries {
            total.input = add(total.input, entry.usage.input);
            total.output = add(total.output, entry.usage.output);
            total.cache_read = add(total.cache_read, entry.usage.cache_read);
            total.cache_write = add(total.cache_write, entry.usage.cache_write_total());
            total.reasoning = add(total.reasoning, entry.usage.reasoning);
        }
        // A summed output has a known convention only if every contributing model
        // explicitly states the same one; a missing or mixed flag cannot be guessed.
        total.reasoning_included_in_output = entries
            .first()
            .and_then(|entry| entry.usage.reasoning_included_in_output)
            .filter(|flag| {
                entries
                    .iter()
                    .all(|entry| entry.usage.reasoning_included_in_output == Some(*flag))
            });
        Some(total)
    }
}

/// One `payer_record` row as the module writes it, without the two members the store
/// sets as it inserts the row (`seq` and `recorded_at_ms`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    pub attempt_id: String,
    #[serde(
        default,
        deserialize_with = "crate::routing::read_paid_credits",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub paid_credits: bool,
    /// The step feed's host name: `claude-code`, `opencode` or `pi`.
    pub harness: String,
    /// The host's own session id.
    pub session: String,
    pub request_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_ref: Option<String>,
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub charge_basis: Option<String>,
    pub auth_selection: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sign_in: Option<cortexkit_role_routing::sign_in::AttemptSignIn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_response_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_json: Option<String>,
}

/// The `usage_json` of a row-less request that reported no counts: a call whose usage
/// is unknown, which Astrocyte records without pricing it at zero.
pub const NO_COUNTS: &str = r#"{"usage":{}}"#;

impl Row {
    /// A sign-in that the plugin's own report named stands. Otherwise only the choice made
    /// for this attempt can name it: a fork may instead have billed a fallback account, or
    /// an older head's credential.
    pub fn record_sign_in(&mut self, choice: &crate::routing::Choice) {
        if self.sign_in.is_none()
            && self.auth_selection == choice.credential_id
            && self
                .account_ref
                .as_ref()
                .is_none_or(|a| a == &choice.account_id)
        {
            self.sign_in = choice.plan_sign_in();
        }
    }

    pub(crate) fn record_applied_tier(&mut self, tier: &str) -> rusqlite::Result<()> {
        let mut usage: Map<String, Value> = self
            .usage_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?
            .unwrap_or_default();
        usage.insert("service_tier_applied".into(), Value::String(tier.into()));
        self.usage_json = Some(Value::Object(usage).to_string());
        Ok(())
    }
    fn from_report(report: &Report, harness: &str, session: &str, kind: &str) -> Self {
        Self {
            attempt_id: report.attempt_id.clone(),
            paid_credits: report.paid_credits,
            harness: harness.to_owned(),
            session: session.to_owned(),
            request_kind: kind.to_owned(),
            step_ref: None,
            provider: report.provider.clone(),
            model: report.model.clone(),
            charge_basis: report.charge_basis.clone(),
            auth_selection: report.credential_id.clone(),
            sign_in: report.sign_in.clone(),
            account_ref: report.account_id.clone(),
            admission_id: None,
            run_id: None,
            turn_id: None,
            outcome: Some(report.outcome.clone()),
            provider_request_id: report.provider_request_id.clone(),
            provider_response_id: report.provider_response_id.clone(),
            usage_json: None,
        }
    }

    pub(crate) fn attribute_run(&mut self, session_ref: &str, run_id: &str) {
        use thalamus_harness::session_events::{SessionRef, TurnToken};

        if let Ok(session) = SessionRef::try_from(session_ref) {
            self.run_id = Some(run_id.to_owned());
            self.turn_id = Some(TurnToken::derive(&session, run_id).into());
        }
    }

    /// The row of a request whose reply is a transcript row: `step_ref` names that row when
    /// the module matched it. The transcript supplies usage; OpenCode and Pi can add
    /// reported cache-write lifetimes because their transcripts keep only the total.
    pub fn main(report: &Report, harness: &str, session: &str, step_ref: Option<String>) -> Self {
        let mut row = Self::from_report(report, harness, session, kinds::MAIN);
        row.step_ref = step_ref;
        // Claude Code's session file already records both lifetimes per request.
        if harness == super::CLAUDE_CODE {
            return row;
        }
        let Some(usage) = &report.usage else {
            return row;
        };
        let Some((five, hour)) = usage.cache_write_5m.zip(usage.cache_write_1h) else {
            return row;
        };
        if let Some(total) = usage
            .cache_write
            .filter(|total| five.checked_add(hour) != Some(*total))
        {
            tracing::warn!(target: "payer", session, attempt_id = %report.attempt_id,
                cache_write = total, cache_write_5m = five, cache_write_1h = hour,
                "a billing report's cache-write split disagrees with its total; the main row keeps the split for comparison with the transcript");
        }
        // Only the complete pair is allowed on main rows. An envelope or a missing
        // part would make Astrocyte discard the payer fact, not just the split.
        row.usage_json = Some(Value::Object(cache_write_splits(usage)).to_string());
        row
    }

    /// The row of a request with no transcript row, billed from its own usage. A request
    /// that reported no counts is `failed_before_row` whatever its kind, with an empty
    /// `usage`: a call whose usage is unknown.
    pub fn row_less(report: &Report, harness: &str, session: &str, kind: &str) -> Self {
        let (kind, usage) = if report.has_usage() {
            (kind, usage_json(report))
        } else {
            (kinds::FAILED_BEFORE_ROW, NO_COUNTS.to_owned())
        };
        let mut row = Self::from_report(report, harness, session, kind);
        row.admission_id = report.admission_id.clone();
        row.usage_json = Some(usage);
        row
    }
}

impl crate::routing::Choice {
    /// Only direct plan providers can charge these extras. The served model's
    /// catalog name and a company gateway's provider are not sign-in evidence.
    pub fn plan_sign_in(&self) -> Option<cortexkit_role_routing::sign_in::AttemptSignIn> {
        let provider = self.provider.as_deref().filter(|name| !name.is_empty());
        let method = self
            .method
            .as_deref()
            .filter(|name| !name.is_empty() && *name != "unknown");
        match (provider, method) {
            (Some("anthropic"), Some("oauth") | None)
            | (Some("openai"), Some("chatgpt") | None)
            | (None, Some("oauth" | "chatgpt")) => {
                cortexkit_role_routing::sign_in::AttemptSignIn::known(
                    provider.map(str::to_owned),
                    method.map(str::to_owned),
                )
            }
            _ => None,
        }
    }
}

/// The `bill-attempts/v1` counts object for `usage`, and the cache-write splits that go
/// beside it. `reasoning` is the reasoning flag the whole report states, `None` when it
/// states none, in which case `reasoning_tokens` is left out rather than guessed at.
fn counts(usage: &Usage, reasoning: Option<bool>) -> (Value, Map<String, Value>) {
    let mut counts = Map::new();
    let mut put = |key: &str, value: Option<u64>| {
        if let Some(value) = value {
            counts.insert(key.to_owned(), value.into());
        }
    };
    put("input_tokens", usage.input);
    put("cached_input_tokens", usage.cache_read);
    put("cache_write_tokens", usage.cache_write_total());
    put("output_tokens", usage.output);
    if reasoning.is_some() {
        put("reasoning_tokens", usage.reasoning);
    }
    let total = usage.cache_write_total();
    let both = usage.cache_write_5m.zip(usage.cache_write_1h);
    // When both splits are given they must add up to the total, or Astrocyte can't tell
    // which is right; a pair that doesn't is left out, keeping the total.
    let consistent = both.is_none_or(|(five, hour)| Some(five.saturating_add(hour)) == total);
    let splits = if consistent {
        cache_write_splits(usage)
    } else {
        tracing::warn!(target: "payer", reason = "cache_write_split_mismatch",
            "a billing report's cache-write split doesn't add up to its total; the split is left out");
        Map::new()
    };
    (Value::Object(counts), splits)
}

fn cache_write_splits(usage: &Usage) -> Map<String, Value> {
    let mut splits = Map::new();
    if let Some(five) = usage.cache_write_5m {
        splits.insert("cache_write_5m_tokens".into(), five.into());
    }
    if let Some(hour) = usage.cache_write_1h {
        splits.insert("cache_write_1h_tokens".into(), hour.into());
    }
    splits
}

/// The report's usage as the payer row's `usage_json`: `bill-attempts/v1` envelope usage,
/// `{"usage": {...}, "cache_write_5m_tokens"?, "cache_write_1h_tokens"?,
/// "reasoning_included_in_output"?}`, or for a request a fallback served with more than one
/// model `{"usage_by_model": [{model_used, usage, cache_write_5m_tokens?,
/// cache_write_1h_tokens?}], "reasoning_included_in_output"?}` in the provider's order.
///
/// - Counts the provider didn't report are left out; absent never means 0.
/// - `reasoning_included_in_output` is required beside any `reasoning_tokens`. The flag
///   comes only from the report: a report that gives reasoning without stating whether its
///   output already counts it has its reasoning left out, and is logged, because a wrong
///   guess makes Astrocyte count reasoning twice or never.
/// - Nothing but the five count names ever goes inside a `usage` object, which Astrocyte
///   refuses an unknown key in.
pub fn usage_json(report: &Report) -> String {
    let flags: Vec<bool> = match &report.usage_by_model {
        Some(entries) => entries
            .iter()
            .filter_map(|entry| entry.usage.reasoning_included_in_output)
            .chain(
                report
                    .usage
                    .as_ref()
                    .and_then(|usage| usage.reasoning_included_in_output),
            )
            .collect(),
        None => report
            .usage
            .iter()
            .filter_map(|usage| usage.reasoning_included_in_output)
            .collect(),
    };
    let reasoning_given = match &report.usage_by_model {
        Some(entries) => entries.iter().any(|entry| entry.usage.reasoning.is_some()),
        None => report
            .usage
            .as_ref()
            .is_some_and(|usage| usage.reasoning.is_some()),
    };
    let flag = match flags.as_slice() {
        [] => None,
        [first, rest @ ..] if rest.iter().all(|flag| flag == first) => Some(*first),
        _ => None,
    };
    if reasoning_given && flag.is_none() {
        tracing::warn!(target: "payer", reason = "reasoning_flag_missing", attempt_id = %report.attempt_id,
            "a billing report gives reasoning tokens without saying whether its output counts them; they are left out");
    }
    let flag = flag.filter(|_| reasoning_given);
    let mut envelope = Map::new();
    match &report.usage_by_model {
        Some(entries) => {
            let list: Vec<Value> = entries
                .iter()
                .map(|entry| {
                    let (usage, splits) = counts(&entry.usage, flag);
                    let mut item = Map::new();
                    item.insert("model_used".into(), entry.model_used.clone().into());
                    item.insert("usage".into(), usage);
                    item.extend(splits);
                    Value::Object(item)
                })
                .collect();
            envelope.insert("usage_by_model".into(), list.into());
        }
        None => {
            let (usage, splits) = counts(&report.usage.clone().unwrap_or_default(), flag);
            envelope.insert("usage".into(), usage);
            envelope.extend(splits);
        }
    }
    if let Some(flag) = flag {
        envelope.insert("reasoning_included_in_output".into(), flag.into());
    }
    Value::Object(envelope).to_string()
}

/// A stand-in report with the members a real one carries, for tests.
#[cfg(any(test, feature = "test-seams"))]
pub fn stand_in(attempt_id: &str, request_kind: &str, outcome: &str) -> Value {
    serde_json::json!({
        "kind": "billing",
        "attempt_id": attempt_id,
        "request_kind": request_kind,
        "credential_id": "cred-1",
        "account_id": "acct-1",
        "provider": "anthropic",
        "model": "claude-opus-5-5",
        "provider_request_id": format!("req_{attempt_id}"),
        "provider_response_id": format!("msg_{attempt_id}"),
        "user_message_id": "msg_user",
        "status": 200,
        "outcome": outcome,
        "attempt": 1,
        "charge_basis": "subscription_included",
    })
}
