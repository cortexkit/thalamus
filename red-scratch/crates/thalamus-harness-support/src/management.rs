//! The launch settings a session's host is started with.
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use thalamus_harness::{contract::*, ledger::*};

pub type SharedLedger = Arc<Mutex<Ledger>>;

/// The model a new session starts with.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OpenModel {
    pub id: String,
    pub provider: String,
}

/// Immutable host instructions and native tool policy for a session.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Bootstrap {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<Permissions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_builtins: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Permissions {
    pub deny: Vec<serde_json::Value>,
}

impl Permissions {
    /// Native fragments are restricted to denies so bootstrap cannot widen module policy.
    pub fn valid(&self) -> bool {
        self.deny.iter().all(|rule| match rule {
            serde_json::Value::String(name) => !name.is_empty(),
            serde_json::Value::Object(tools) => {
                !tools.is_empty()
                    && tools.iter().all(|(tool, rule)| {
                        !tool.is_empty()
                            && (rule == "deny"
                                || rule.as_object().is_some_and(|patterns| {
                                    !patterns.is_empty()
                                        && patterns.values().all(|action| action == "deny")
                                }))
                    })
            }
            _ => false,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionScope {
    #[serde(deserialize_with = "scope_owner")]
    pub owner: subc_protocol::Principal,
    #[serde(rename = "ref")]
    pub scope_ref: String,
    pub epoch: u64,
    /// Project attribution from the scope stamp, not part of delivery authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
}
fn scope_owner<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<subc_protocol::Principal, D::Error> {
    let mut owner = serde_json::Value::deserialize(deserializer)?;
    if let Some(module) = owner
        .as_str()
        .and_then(|owner| owner.strip_prefix("reserved:"))
    {
        owner = serde_json::json!({"kind":"reserved","module_id":module});
    }
    // Accept the short reserved:<module> spelling as well as the object form, then use
    // the daemon wire crate's owner decoder to reject a direct local client's non-module identity.
    let selector: subc_protocol::scope::ScopeSelector = serde_json::from_value(
        serde_json::json!({"owner":owner,"ref":"decode-owner","scope_epoch":1}),
    )
    .map_err(serde::de::Error::custom)?;
    Ok(selector.owner)
}
impl SessionScope {
    pub fn selector(&self) -> subc_protocol::scope::ScopeSelector {
        subc_protocol::scope::ScopeSelector::new(
            self.owner.clone(),
            self.scope_ref.clone(),
            Some(self.epoch),
        )
    }
    pub fn ledger_id(&self) -> ScopeId {
        // Preserve owner and epoch as well as ref: reuse of a scope name must
        // not grant a provider the old epoch's delivery authority. Project
        // attribution must not change that authority or its persisted ledger key.
        let mut identity = self.clone();
        identity.project_id = None;
        ScopeId(serde_json::to_string(&identity).expect("scope is JSON"))
    }
}
