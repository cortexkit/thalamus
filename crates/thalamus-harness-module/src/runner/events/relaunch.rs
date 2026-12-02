//! What a relaunch of a host keeps from the launch it replaces: the session's frozen tool
//! selections and registrations, and an open id a retried relaunch reuses.

/// Narrows each selection that took a provider's whole preset to the names that preset
/// gave when the session froze its tools. A relaunch then registers the same tools even
/// after the provider adds more to the preset; offering the new ones is a plan change
/// the owner sends with `session.refresh`.
pub(super) fn frozen_selections(
    selections: &mut [crate::native_tools::Selection],
    registrations: &[crate::native_tools::Registration],
) {
    for selection in selections {
        if !matches!(selection.allow, crate::native_tools::Allow::All(_)) {
            continue;
        }
        if let Some(registered) = registrations
            .iter()
            .find(|r| r.module_id == selection.module_id && r.preset == selection.preset)
        {
            selection.allow = crate::native_tools::Allow::Names(registered.names.clone());
        }
    }
}

/// Whether a relaunch registered the same tools per provider as the session froze,
/// whatever order the provider now lists them in.
pub(super) fn same_registrations(
    launched: &[crate::native_tools::Registration],
    frozen: &[crate::native_tools::Registration],
) -> bool {
    let key = |registrations: &[crate::native_tools::Registration]| {
        let mut out: Vec<_> = registrations
            .iter()
            .map(|r| {
                let mut names = r.names.clone();
                names.sort();
                let mut dropped = r.dropped.clone();
                dropped.sort();
                (r.module_id.clone(), r.preset.clone(), names, dropped)
            })
            .collect();
        out.sort();
        out
    };
    key(launched) == key(frozen)
}

/// The open id of a relaunch. A retried relaunch of the same launch reuses it, so the
/// host already started for it is found instead of a second one. The tools it selects
/// are part of the launch: a relaunch that narrows them is a different open, and must
/// not collide with the id a refused earlier attempt left in the ledger.
pub(super) fn relaunch_open_id(
    session_ref: &str,
    lineage_no: u64,
    launches: u64,
    selections: &[crate::native_tools::Selection],
) -> uuid::Uuid {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(format!("{session_ref}:{lineage_no}:{launches}"));
    hasher.update(serde_json::to_vec(selections).unwrap_or_default());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_random_bytes(bytes).into_uuid()
}
