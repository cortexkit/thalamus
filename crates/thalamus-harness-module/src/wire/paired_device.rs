//! What a paired phone or computer may ask about this computer's agent programs.
//!
//! Connected Devices (`callosum`) opens the route for the other device. The daemon stamps who
//! opened it and, for a phone, whether that phone proved on this connection that it runs the
//! released app. The device can't choose any of that, and nothing it says in a request counts
//! for it.

use std::path::Path;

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

/// Writes `~` for the home folder in an answer about this computer's programs, because its name
/// is that of the person's account here. The rest of a path stays: it tells an app whether the
/// person's own program is still the one that they were asked about.
pub(super) fn without_home(answer: &mut Value, home: Option<&Path>) {
    let result = &mut answer["result"];
    let rows = match result.get_mut("harnesses") {
        Some(rows) => rows.as_array_mut().map_or(&mut [][..], Vec::as_mut_slice),
        // An install answers with the one row that it's about.
        None => std::slice::from_mut(result),
    };
    // A path can name the home folder's real place, where the home itself is a link.
    let real = home.and_then(|home| home.canonicalize().ok());
    for folder in [real.as_deref(), home].into_iter().flatten() {
        let folder = folder.to_string_lossy();
        let folder = folder.trim_end_matches(['/', '\\']);
        // A service can have the root of the disk as its home.
        if folder.is_empty() || folder.ends_with(':') {
            continue;
        }
        for row in rows.iter_mut().filter_map(Value::as_object_mut) {
            for member in ["path", "reason"] {
                if let Some(Value::String(text)) = row.get_mut(member) {
                    *text = replace_folder(text, folder);
                }
            }
        }
    }
}

/// `text` with `~` for `folder`, but only for that folder itself: `/home/ann` stays in
/// `/home/anna` and in `/mnt/home/ann`.
fn replace_folder(text: &str, folder: &str) -> String {
    let in_a_name = |next: char| next.is_alphanumeric() || "-_.".contains(next);
    let mut replaced = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(folder) {
        let after = &rest[at + folder.len()..];
        replaced.push_str(&rest[..at]);
        let longer = replaced.ends_with(in_a_name) || after.starts_with(in_a_name);
        replaced.push_str(if longer { folder } else { "~" });
        rest = after;
    }
    replaced + rest
}

fn is_named(harness: &str, kind: &str) -> bool {
    harness.strip_prefix(kind).is_some_and(|fingerprint| {
        fingerprint.len() == FINGERPRINT_LEN
            && fingerprint
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

#[test]
fn another_device_does_not_get_the_home_folder() {
    let row = json!({"harness": "pi", "state": "failed", "path": "/Users/ann/bin/pi",
        "reason": "/Users/ann/bin/pi: permission denied, unlike /Users/anna/bin/pi and /mnt/Users/ann"});
    let mut status = json!({"result": {"harnesses": [row, {"harness": "opencode"}]}});
    let mut install = json!({"result": row});
    for answer in [&mut status, &mut install] {
        without_home(answer, Some(Path::new("/Users/ann/")));
    }
    let left = json!({"harness": "pi", "state": "failed", "path": "~/bin/pi",
        "reason": "~/bin/pi: permission denied, unlike /Users/anna/bin/pi and /mnt/Users/ann"});
    assert_eq!(
        status["result"]["harnesses"],
        json!([left, {"harness": "opencode"}])
    );
    assert_eq!(install["result"], left);

    let mut windows = json!({"result": {"path": r"C:\Users\Ann B\npm\pi.cmd"}});
    without_home(&mut windows, Some(Path::new(r"C:\Users\Ann B")));
    assert_eq!(windows["result"]["path"], r"~\npm\pi.cmd");

    let chosen = json!({"result": {"state": "restoring"}});
    for (answer, home) in [(json!({"result": row}), "/"), (chosen, "/Users/ann")] {
        let mut same = answer.clone();
        without_home(&mut same, Some(Path::new(home)));
        assert_eq!(same, answer);
    }
}
