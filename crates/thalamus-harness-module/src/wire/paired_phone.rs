//! A paired phone may list or install agent programs, or choose the folder of a chat waiting
//! after restore. Removing a program stays with the computer.
//!
//! Connected Devices (`callosum`) opens the route for the phone. The daemon stamps who opened
//! it and whether the phone proved, on this connection, that it runs the released app. A phone
//! can't choose any of that, and nothing it says in a request counts for it.

use serde_json::{json, Value};
use subc_protocol::Principal;

use crate::harness_ops::{INSTALL, STATUS};

/// Connected Devices names a phone's route `fed-phone:<fingerprint, 32 lowercase hex digits>`.
const PHONE: &str = "fed-phone:";
const FINGERPRINT_LEN: usize = 32;

/// Whether this `route.bind` comes from a paired phone that proved it runs the released app.
pub(super) fn proven(bind: &Value) -> bool {
    let callosum = Principal::Reserved {
        module_id: "callosum".into(),
    };
    bind["principal"] == json!(callosum)
        && bind["peer_build"] == "production"
        && bind["target"]["kind"] == "management_surface"
        && bind["identity"]["harness"].as_str().is_some_and(is_phone)
}

fn is_phone(harness: &str) -> bool {
    harness.strip_prefix(PHONE).is_some_and(|fingerprint| {
        fingerprint.len() == FINGERPRINT_LEN
            && fingerprint
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

/// The operations such a phone gets. The person still confirms an install, as from anywhere
/// else (`operator_confirm`).
pub(super) fn may_ask(operation: &str) -> bool {
    matches!(
        operation,
        STATUS | INSTALL | crate::harness_ops::CHOOSE_FOLDER
    )
}
