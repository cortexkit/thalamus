//! A reader's declarations belong to a route, not to the session it reads.
use cortexkit_role_llm_runner::SESSION_NEUTRAL_ROLES_CAPABILITY as NEUTRAL_ROLES;
use serde_json::Value;
use std::collections::BTreeMap;

pub(super) struct Reader {
    pub role_versions: Option<BTreeMap<String, String>>,
    pub neutral_roles: bool,
}

impl Reader {
    pub(super) fn from_bind(body: &Value) -> Self {
        Self {
            role_versions: serde_json::from_value(body["role_versions"].clone()).ok(),
            neutral_roles: body["consumer_capabilities"]
                .as_array()
                .is_some_and(|names| names.iter().any(|name| name == NEUTRAL_ROLES)),
        }
    }
}

#[test]
fn the_reader_can_declare_neutral_roles_independently_of_its_role_version() {
    use serde_json::json;
    let mut bind = json!({"role_versions":{"llm-runner":"v1"}});
    let old = Reader::from_bind(&bind);
    assert!(!old.neutral_roles);
    bind["consumer_capabilities"] = json!(["session-neutral-roles/v10"]);
    assert!(!Reader::from_bind(&bind).neutral_roles);
    bind["consumer_capabilities"] = json!(["causes/v1", "session-neutral-roles/v1"]);
    let new = Reader::from_bind(&bind);
    assert!(new.neutral_roles);
    assert_eq!(new.role_versions, old.role_versions);
    assert!(Reader::from_bind(&json!({"consumer_capabilities":[NEUTRAL_ROLES]})).neutral_roles);
}
