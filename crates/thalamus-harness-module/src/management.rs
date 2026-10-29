//! The launch settings the runner hands the private-host manager.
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

/// One private-host launch as the runner asks the manager for it. It is serialized only
/// to compute the launch digest that guards the manager's open idempotency key.
#[derive(Debug, Serialize)]
pub struct OpenParams {
    pub project_root: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<OpenModel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_id: Option<NativeSessionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<SessionScope>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub native_tools: Vec<crate::native_tools::Selection>,
    pub open_id: uuid::Uuid,
    #[serde(flatten)]
    pub bootstrap: Bootstrap,
    /// The OpenCode 1 model variant every prompt carries, from the first send's
    /// `model.variant`.
    #[serde(skip)]
    pub model_variant: Option<String>,
    /// The runner session this host serves.
    #[serde(skip)]
    pub runner_session_ref: Option<String>,
    /// Create the native session with every tool denied. This is never taken from a
    /// request body: the runner sets it when it admits a session whose first send asks
    /// for no tools (`tools: []`).
    #[serde(skip)]
    pub no_tools: bool,
    /// The runner's `submit_result` definition the host offers, set by the runner for a
    /// session admitted with `structured_output` in `submit_tool` mode.
    #[serde(skip)]
    pub submit: Option<serde_json::Value>,
    /// The agent the session's published events name when the open has no route stamp
    /// to read it from, set by the runner from the session's admission.
    #[serde(skip)]
    pub agent: Option<String>,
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

    pub(crate) fn apply(&self, settings: &mut serde_json::Value) {
        if settings["permission"] == "deny" {
            return;
        }
        let mut tools = settings["permission"]
            .as_object()
            .cloned()
            .unwrap_or_default();
        if let Some(action) = settings["permission"].as_str() {
            tools.insert("*".into(), serde_json::json!(action));
        }
        for rule in &self.deny {
            let fragment = match rule {
                serde_json::Value::String(name) => {
                    serde_json::Map::from_iter([(name.clone(), serde_json::json!("deny"))])
                }
                serde_json::Value::Object(tools) => tools.clone(),
                _ => unreachable!("permissions validated before launch"),
            };
            for (tool, rule) in fragment {
                if tools.get(&tool).is_some_and(|rule| rule == "deny") {
                    continue;
                }
                if let Some(patterns) = rule.as_object() {
                    let mut merged = tools
                        .get(&tool)
                        .and_then(serde_json::Value::as_object)
                        .cloned()
                        .unwrap_or_default();
                    if let Some(action) = tools.get(&tool).and_then(serde_json::Value::as_str) {
                        merged.insert("*".into(), serde_json::json!(action));
                    }
                    merged.extend(patterns.clone());
                    tools.insert(tool, serde_json::json!(merged));
                } else {
                    tools.insert(tool, rule);
                }
            }
        }
        settings["permission"] = serde_json::json!(tools);
    }
}

/// The source of an already-open session's project root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RootSource {
    NativeTools,
    OpenSession,
}

/// Named launch refusals, sent as `{"ok":false,"error":<name>}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenRefusal {
    ProjectRootRelative,
    ModelInvalid,
    ProjectRootMismatch(RootSource),
}
impl OpenRefusal {
    pub fn reply(self) -> serde_json::Value {
        let error = match self {
            Self::ProjectRootRelative => "project_root_relative",
            Self::ModelInvalid => "model_invalid",
            Self::ProjectRootMismatch(source) => {
                return serde_json::json!({"ok":false,"error":"project_root_mismatch","differs_from":source})
            }
        };
        serde_json::json!({"ok":false,"error":error})
    }
}

impl OpenParams {
    /// Validate what the module can judge without a host, and return the project root.
    pub fn check(&self) -> Result<std::path::PathBuf, OpenRefusal> {
        if !std::path::Path::new(&self.project_root).is_absolute() {
            return Err(OpenRefusal::ProjectRootRelative);
        }
        if self
            .model
            .as_ref()
            .is_some_and(|model| model.provider.is_empty() || model.id.is_empty())
        {
            return Err(OpenRefusal::ModelInvalid);
        }
        Ok(self.project_root.clone().into())
    }
}

/// The manager's answer to a successful launch: the session and the native tools the
/// host registered.
pub fn open_reply(
    session: SessionHandle,
    native_tools: Vec<crate::native_tools::Registration>,
) -> serde_json::Value {
    serde_json::json!({"ok":true,"session":session,"native_tools":native_tools})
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
    // SUBC's owner decoder to reject a direct local client's non-module identity.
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
