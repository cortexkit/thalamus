//! What `ck harness` says of Pi, where it isn't what it says of the other programs:
//! CortexKit installs no Pi. It uses the one the person installed, once `ck harness install pi`,
//! a Pi chat or an import of one asks for it.

use super::{
    flow::Row,
    texts::{self, Asked, SEND_REPORT},
    versions,
};
use crate::pi_program::Kept;

pub(super) const PI: &str = "pi";

const GET_PI: &str = "npm install -g @earendil-works/pi-coding-agent";

/// The module's own reason, which it writes for the person where Pi can't be used.
fn reason(row: &Row) -> String {
    match row.reason.as_deref().map(str::trim) {
        None | Some("") => SEND_REPORT.into(),
        Some(reason) if reason.ends_with('.') => reason.into(),
        Some(reason) => format!("{reason}."),
    }
}

/// One line of `ck harness status`, for a Pi that `config.json` doesn't name.
pub(super) fn status(row: &Row) -> Option<String> {
    if row.harness != PI || row.source.as_deref() == Some("config") {
        return None;
    }
    let title = texts::title(row);
    Some(match row.state.as_str() {
        "installing" => match texts::amount(row) {
            Some(amount) => format!("Pi: being set up now ({amount})"),
            None => "Pi: being set up now".into(),
        },
        "not_installed" if row.version.is_some() => format!(
            "{title}: found on this computer{}, but CortexKit doesn't use it yet. To set it up, run {}.",
            versions::mark(row),
            Asked::Install(PI).command()
        ),
        "not_installed" => format!(
            "{title}: not installed. CortexKit uses the one you install. To get it, run `{GET_PI}`."
        ),
        "needs_update" => format!("{title}: found on this computer. {}", reason(row)),
        "failed" if row.received_bytes.is_some() => {
            format!("{title}: the last set-up didn't work. {}", why_failed(row))
        }
        "failed" => {
            let place = row.path.as_ref().map(|path| format!(" ({path})"));
            format!(
                "{title}: found on this computer{}, but it can't be used. {}",
                place.unwrap_or_default(),
                reason(row)
            )
        }
        _ => format!(
            "{title}: found on this computer{}{}",
            versions::mark(row),
            versions::newer(row)
        ),
    })
}

fn why_failed(row: &Row) -> String {
    match row.reason_code.as_deref() {
        // No program was downloaded: the person's own can't be used, and the reason says why.
        // An earlier service names a cause for that, too.
        None | Some("doesnt_start") => reason(row),
        _ => texts::why_failed(row),
    }
}

/// The set-up's progress. It downloads the sign-ins only, and copies Pi before that.
pub(super) fn progress(row: &Row) -> String {
    match texts::amount(row) {
        Some(amount) if row.received_bytes.unwrap_or(0) > 0 => {
            format!("Downloading the sign-in plugins for Pi: {amount}")
        }
        _ => "Setting up Pi".into(),
    }
}

/// Why a set-up that ran ended without a usable Pi.
pub(super) fn not_installed(row: &Row) -> Option<String> {
    match row.state.as_str() {
        "failed" => Some(format!("Pi wasn't set up. {}", why_failed(row))),
        "needs_update" => Some(format!("Pi wasn't set up. {}", reason(row))),
        _ => None,
    }
}

/// After a removal.
pub(super) fn removed(before: &Row, after: &Row) -> String {
    if before.source.as_deref() == Some("config") {
        return "CortexKit's settings name the Pi it runs, so there was nothing to remove.".into();
    }
    // Whether CortexKit still kept a copy, or there was nothing to remove, the rows don't tell.
    if before.state == "not_installed" {
        return "CortexKit doesn't use a Pi on this computer.".into();
    }
    let own = after
        .version
        .as_ref()
        .map(|version| format!(" Pi {version} stays: CortexKit didn't install that copy."));
    format!(
        "CortexKit doesn't use Pi any more.{}",
        own.unwrap_or_default()
    )
}

/// The refusal of a set-up, where the texts for the other programs don't fit.
pub(super) fn refused(code: &str, message: &str) -> Option<String> {
    match code {
        "harness_not_installed" => Some(format!(
            "Pi isn't installed on this computer, so there is nothing to set up. CortexKit uses the one you install. Run `{GET_PI}`, then run {} again.",
            Asked::Install(PI).command()
        )),
        "harness_broken" => Some(format!("CortexKit can't use the Pi on this computer. {message}")),
        _ => None,
    }
}

/// The refusal of a removal.
pub(super) fn not_removed(code: &str, message: &str) -> Option<String> {
    let again = Asked::Remove(PI).command();
    if code != "busy" {
        return None;
    }
    Some(if message == Kept::Working.reason() {
        format!("A chat is working in Pi right now, so nothing was removed. Wait until it is done or stop it, then run {again} again.")
    } else if message == Kept::Running.reason() {
        format!(
            "A Pi is still running, so nothing was removed. Wait a minute, then run {again} again."
        )
    } else {
        format!("Pi is being set up right now, so nothing was removed. Wait until that is done, then run {again} again.")
    })
}
