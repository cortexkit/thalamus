//! The user's grants as records keep them.
//!
//! A grant on `pre_user` has no `tools`. Builds from before such grants existed need the member
//! to decode a session's record at all, so it is written with an empty list, which allows
//! nothing there, and read back without it.
use cortexkit_role_step_transform_provider::{grant::UserGrant, subscription::Hook};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub(crate) fn serialize<S: Serializer>(
    grants: &[UserGrant],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut stored = grants.to_vec();
    for grant in &mut stored {
        grant.tools.get_or_insert_default();
    }
    stored.serialize(serializer)
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<UserGrant>, D::Error> {
    let mut grants = Vec::<UserGrant>::deserialize(deserializer)?;
    for grant in &mut grants {
        if grant.hook == Hook::PreUser {
            grant.tools = None;
        }
    }
    Ok(grants)
}

#[cfg(test)]
#[test]
fn a_grant_on_messages_is_stored_so_that_an_earlier_build_reads_it() {
    use crate::runner::step_transform::in_force::HookSet;
    let set = HookSet {
        items: Vec::new(),
        grants: vec![
            UserGrant::pre_user("hide"),
            UserGrant::post_tool("hide", vec!["read".into()]),
        ],
    };
    let stored = serde_json::to_value(&set).unwrap();
    assert_eq!(
        stored["grants"][0],
        serde_json::json!({"module": "hide", "hook": "pre_user", "tools": []})
    );
    assert_eq!(serde_json::from_value::<HookSet>(stored).unwrap(), set);
}
