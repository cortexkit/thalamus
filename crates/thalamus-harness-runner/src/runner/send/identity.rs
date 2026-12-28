//! What makes two sends the same: the members a retry has to repeat.
use super::*;

/// A delivery's deadline is not part of a send's identity (llm-runner 0.7.42): a retry
/// that computed a later deadline still matches, and keeps the one first accepted.
const DEADLINE_FIELD: &str = "expires_at_ms";

/// The digest of every member that makes up a send's identity. `delivery` is part of it,
/// with an absent value meaning `queue`.
pub(in crate::runner) fn field_digests(
    object: &Map<String, Value>,
) -> Result<BTreeMap<String, String>, Refusal> {
    let mut fields = BTreeMap::new();
    for (name, value) in object.iter().filter(|(k, v)| {
        // A `session_class` label is ignored by this runner, which doesn't declare its
        // group, so it is no part of the send's identity: a retry with another label is
        // the same send, and nothing of the label is stored.
        !matches!(
            k.as_str(),
            "send_id" | "session_class" | DEADLINE_FIELD | super::super::plan_wait::FIELD
        ) && !v.is_null()
    }) {
        // For a selected-turn retry, omitting `service_tier` means `standard`,
        // unlike an ordinary send which may inherit the session's current speed.
        if name == "service_tier"
            && value == "standard"
            && object.get("delivery").and_then(Value::as_str) == Some(selected_turn::MODE)
        {
            continue;
        }
        // The default is omitted so a stored send from before the option still matches `wait`.
        if name != super::super::spend_limit::FIELD
            || value.as_str() != Some(super::super::spend_limit::WAIT)
        {
            fields.insert(name.clone(), digest(name, value)?);
        }
    }
    if !fields.contains_key("delivery") {
        fields.insert("delivery".into(), digest("delivery", &json!("queue"))?);
    }
    Ok(fields)
}

/// The first member, by name, whose digest differs between two sends. A `notice` or
/// `keep` mark that is `false` is the same send as one without it (llm-runner
/// `message_marks`, `notice_keep`), so a retry that flips between the two replays.
/// Records hold such a mark's digest as it was sent, so it is set aside here, on both
/// sides, never left out of what is stored: a record kept before this rule still
/// matches its exact retry.
pub(in crate::runner) fn reused_field(
    old: &BTreeMap<String, String>,
    new: &BTreeMap<String, String>,
) -> Option<String> {
    let unset = composition_digest(&Value::Bool(false)).ok();
    let member = |fields: &BTreeMap<String, String>, name: &str| -> Option<String> {
        fields
            .get(name)
            .filter(|digest| {
                !(matches!(name, "notice" | "keep") && Some(*digest) == unset.as_ref())
            })
            .cloned()
    };
    // Older records may still hold these digests. A retry keeps the original deadline and wait.
    old.keys()
        .chain(new.keys())
        .filter(|k| !matches!(k.as_str(), DEADLINE_FIELD | super::super::plan_wait::FIELD))
        .filter(|k| member(old, k) != member(new, k))
        .min()
        .cloned()
}
