// The rename from prefrontal-core to prefrontal requires readers to accept both
// spellings before modules restart so stored principals remain usable. Remove this
// alias table after the fleet has completed the rename; never rewrite stored identities.
pub(crate) const PREFRONTAL_IDS: [&str; 2] = ["prefrontal", "prefrontal-core"];

pub(crate) fn same_module(left: &str, right: &str) -> bool {
    left == right || (PREFRONTAL_IDS.contains(&left) && PREFRONTAL_IDS.contains(&right))
}

pub(crate) fn same_principal(
    left: &subc_protocol::Principal,
    right: &subc_protocol::Principal,
) -> bool {
    match (left, right) {
        (
            subc_protocol::Principal::Reserved { module_id: left },
            subc_protocol::Principal::Reserved { module_id: right },
        ) => same_module(left, right),
        _ => left == right,
    }
}

pub(crate) fn is_prefrontal(principal: &subc_protocol::Principal) -> bool {
    matches!(principal, subc_protocol::Principal::Reserved { module_id }
        if PREFRONTAL_IDS.contains(&module_id.as_str()))
}

pub(crate) fn same_principal_text(left: &str, right: &str) -> bool {
    match (
        left.strip_prefix("reserved:"),
        right.strip_prefix("reserved:"),
    ) {
        (Some(left), Some(right)) => same_module(left, right),
        _ => left == right,
    }
}

// Contract helpers compare strings exactly. Use a plan's spelling only for the check,
// preferring an exact entry so two differently granted aliases cannot borrow grants.
pub(crate) fn matching_module<'a>(
    caller: &'a str,
    modules: impl IntoIterator<Item = &'a str>,
) -> &'a str {
    let mut alias = None;
    for module in modules {
        if module == caller {
            return module;
        }
        if same_module(module, caller) && alias.is_none() {
            alias = Some(module);
        }
    }
    alias.unwrap_or(caller)
}

pub(crate) fn canonical_for_check(module: &str) -> &str {
    if PREFRONTAL_IDS.contains(&module) {
        PREFRONTAL_IDS[0]
    } else {
        module
    }
}

pub(crate) fn sender_plan_for_check(plan: &mut serde_json::Map<String, serde_json::Value>) {
    if let Some(senders) = plan
        .get_mut("senders")
        .and_then(serde_json::Value::as_array_mut)
    {
        for sender in senders {
            if let Some(module) = sender.get_mut("module") {
                if let Some(id) = module.as_str() {
                    *module = serde_json::Value::String(canonical_for_check(id).into());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefrontal_aliases_are_symmetric_and_exclusive() {
        for left in PREFRONTAL_IDS {
            for right in PREFRONTAL_IDS {
                assert!(same_module(left, right));
            }
            assert!(!same_module(left, "other"));
            assert!(!same_module("other", left));
            assert!(!same_module(left, "reserved:prefrontal"));
        }
        assert!(same_module("other", "other"));
        assert!(!same_module("other", "another"));
    }
}
