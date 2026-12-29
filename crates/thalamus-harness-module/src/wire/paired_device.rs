//! What a paired phone or computer may ask about this computer's agent programs.
//!
//! Connected Devices (`callosum`) opens the route for the other device. The daemon stamps who
//! opened it and, for a phone, whether that phone proved on this connection that it runs the
//! released app. The device can't choose any of that, and nothing it says in a request counts
//! for it.

use serde_json::{json, Value};
use subc_protocol::Principal;

use crate::harness_ops::{CHOOSE_FOLDER, INSTALL, STATUS};

/// Connected Devices names a device's route by its kind and its fingerprint of 32 lowercase
/// hex digits.
const PHONE: &str = "fed-phone:";
const COMPUTER: &str = "fed-app:";
const FINGERPRINT_LEN: usize = 32;

#[derive(Clone, Copy)]
pub(super) enum Device {
    /// A phone that proved it runs the released app.
    Phone,
    /// The app on a paired computer. There is no such proof for a computer.
    Computer,
}

impl Device {
    /// The device that this `route.bind` belongs to, if it may ask anything here.
    pub(super) fn of(bind: &Value) -> Option<Self> {
        let callosum = Principal::Reserved {
            module_id: "callosum".into(),
        };
        if bind["principal"] != json!(callosum) || bind["target"]["kind"] != "management_surface" {
            return None;
        }
        let harness = bind["identity"]["harness"].as_str()?;
        if is_named(harness, PHONE) {
            return (bind["peer_build"] == "production").then_some(Self::Phone);
        }
        is_named(harness, COMPUTER).then_some(Self::Computer)
    }

    /// The person still confirms an install, as from anywhere else (`operator_confirm`).
    /// Removing a program stays with the computer that has it.
    pub(super) fn may_ask(self, operation: &str) -> bool {
        match self {
            Self::Phone => matches!(operation, STATUS | INSTALL | CHOOSE_FOLDER),
            Self::Computer => operation == STATUS,
        }
    }
}

fn is_named(harness: &str, kind: &str) -> bool {
    harness.strip_prefix(kind).is_some_and(|fingerprint| {
        fingerprint.len() == FINGERPRINT_LEN
            && fingerprint
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}
