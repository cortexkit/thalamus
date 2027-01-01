//! A reader's declarations belong to a route, not to the session it reads.
use cortexkit_role_llm_runner::SESSION_NEUTRAL_ROLES_CAPABILITY as NEUTRAL_ROLES;
use serde_json::Value;
use std::collections::BTreeMap;
use subc_protocol::{peer::RouteBindPeer, scope::ScopeStamp, Principal, RouteTarget};

// Replace this with the confined member of subc_protocol's RouteBindBody when published.
#[derive(Clone, Copy, Debug, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Confined {
    Yes,
    No,
    Unknown,
}

pub(super) fn confined(raw: Value) -> Result<Option<Confined>, crate::Error> {
    serde_json::from_value(raw).map_err(|_| "the route's confinement can't be read".into())
}

/// Linux build servers forbid every process new privileges, which the daemon reads as a sandbox.
/// A trial of a real app there says that it isn't one.
#[cfg(feature = "test-support")]
fn trial_is_unconfined() -> bool {
    std::env::var_os("THALAMUS_TEST_PEER_UNCONFINED").is_some()
}

#[cfg(not(feature = "test-support"))]
fn trial_is_unconfined() -> bool {
    false
}

pub(super) fn scope(mut raw: Value) -> (bool, Result<Option<ScopeStamp>, crate::Error>) {
    // Replace this removal with the typed ScopeAttributes::personal once it is published.
    // Leave every other attribute in place for the old decoder to validate.
    let personal = raw
        .get_mut("attributes")
        .and_then(Value::as_object_mut)
        .and_then(|attributes| attributes.remove("personal"))
        .and_then(|value| value.as_bool())
        == Some(true);
    (
        personal,
        serde_json::from_value(raw).map_err(|_| "the route's scope can't be read".into()),
    )
}

pub(super) struct Reader {
    pub role_versions: Option<BTreeMap<String, String>>,
    pub neutral_roles: bool,
    pub personal: bool,
    pub app: bool,
    pub(crate) has_scope: bool,
    pub confined: Option<Confined>,
    pub spend_keys_exhausted: bool,
    pub person_app: bool,
}

impl Reader {
    pub(super) fn from_bind(body: &Value, target: &RouteTarget) -> (Self, Option<ScopeStamp>) {
        let has_scope = !body["scope"].is_null();
        let (personal, stamp) = scope(body["scope"].clone());
        let app = !has_scope
            && matches!(target, RouteTarget::ManagementSurface { .. })
            && matches!(
                body["identity"]["harness"].as_str(),
                Some("opencode2" | "pi")
            )
            && body["identity"]["session"]
                .as_str()
                .is_some_and(|session| session.starts_with("own-app-"));
        let reader = Self {
            personal,
            app,
            person_app: is_person_app(body, target),
            has_scope,
            confined: if app && trial_is_unconfined() {
                Some(Confined::No)
            } else {
                confined(body["confined"].clone()).ok().flatten()
            },
            role_versions: serde_json::from_value(body["role_versions"].clone()).ok(),
            neutral_roles: body["consumer_capabilities"]
                .as_array()
                .is_some_and(|names| names.iter().any(|name| name == NEUTRAL_ROLES)),
            spend_keys_exhausted: body["consumer_capabilities"]
                .as_array()
                .is_some_and(|names| {
                    names
                        .iter()
                        .any(|name| name == cortexkit_role_budget::SPEND_KEYS_EXHAUSTED_CONSUMER)
                }),
        };
        (reader, stamp.ok().flatten())
    }
}

fn is_person_app(body: &Value, target: &RouteTarget) -> bool {
    if !matches!(target, RouteTarget::ManagementSurface { .. })
        || !body["identity"]["session"]
            .as_str()
            .is_some_and(|session| !session.is_empty())
    {
        return false;
    }
    // Connected Devices opens session routes on behalf of paired devices.
    let paired = matches!(serde_json::from_value(body["principal"].clone()),
        Ok(Principal::Reserved { module_id }) if module_id == "callosum");
    paired
        || serde_json::from_value::<RouteBindPeer>(body.clone())
            .is_ok_and(|peer| peer.operator_app.is_some())
}

#[cfg(test)]
fn reader(bind: &Value) -> Reader {
    Reader::from_bind(
        bind,
        &RouteTarget::ManagementSurface {
            module_id: crate::MODULE_ID.into(),
        },
    )
    .0
}

#[test]
fn kept_part_person_app_comes_only_from_daemon_session_bind_facts() {
    use serde_json::json;

    let mut bind =
        json!({"identity":{"harness":"pi","session":"chat"}, "principal":{"kind":"direct"}});
    assert!(!reader(&bind).person_app);
    bind["operator_app"] = json!({"app":"the-desktop", "pid":42});
    assert!(reader(&bind).person_app);
    bind["operator_app"]["pid"] = json!("bogus");
    assert!(!reader(&bind).person_app);
    bind["principal"] = json!({"kind":"reserved", "module_id":"callosum"});
    assert!(reader(&bind).person_app);
    bind["identity"]["session"] = json!("");
    assert!(!reader(&bind).person_app);
}

#[test]
fn the_reader_can_declare_neutral_roles_independently_of_its_role_version() {
    use serde_json::json;
    let mut bind = json!({"role_versions":{"llm-runner":"v1"}});
    let old = reader(&bind);
    assert!(!old.neutral_roles);
    bind["consumer_capabilities"] = json!(["session-neutral-roles/v10"]);
    assert!(!reader(&bind).neutral_roles);
    bind["consumer_capabilities"] = json!(["causes/v1", "session-neutral-roles/v1"]);
    let new = reader(&bind);
    assert!(new.neutral_roles);
    assert_eq!(new.role_versions, old.role_versions);
    assert!(reader(&json!({"consumer_capabilities":[NEUTRAL_ROLES]})).neutral_roles);
}

#[test]
fn personal_bind_preserves_the_typed_stamps_rule_for_other_attributes() {
    use serde_json::json;
    let mut stamp = serde_json::to_value(crate::runner::stand_in::owner().stamp.unwrap()).unwrap();
    let valid = stamp.clone();
    stamp["attributes"]["a_future_attribute"] = json!({"opaque":true});
    let without_personal = serde_json::from_value::<ScopeStamp>(stamp.clone());
    stamp["attributes"]["personal"] = json!(true);
    let (_, with_personal) = scope(stamp);
    match (without_personal, with_personal) {
        (Ok(previous), Ok(Some(parsed))) => assert_eq!(
            serde_json::to_value(parsed).unwrap(),
            serde_json::to_value(previous).unwrap()
        ),
        (Err(_), Err(_)) => {}
        _ => panic!("a foreign attribute was treated differently after adding personal"),
    }
    for value in [json!(false), json!(1), json!("true"), json!(true)] {
        let mut stamp = valid.clone();
        stamp["attributes"]["personal"] = value.clone();
        assert!(scope(stamp.clone()).1.unwrap().is_some());
        assert_eq!(
            reader(&json!({"scope":stamp})).personal,
            value == json!(true)
        );
    }
    assert!(matches!(
        reader(&json!({"confined":"yes"})).confined,
        Some(Confined::Yes)
    ));
    assert!(matches!(
        reader(&json!({"confined":"no"})).confined,
        Some(Confined::No)
    ));
    assert!(matches!(
        reader(&json!({"confined":"unknown"})).confined,
        Some(Confined::Unknown)
    ));
}
