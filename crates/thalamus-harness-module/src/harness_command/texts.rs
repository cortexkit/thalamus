//! Every sentence `ck harness` prints for a person. A refusal or a failure says what
//! happened and what to do next, never a code, and only rarely the module's own message,
//! which is mostly written for whoever reads logs.

use subc_protocol::ErrorBody;

use super::{confirmation, flow::Row, pi, versions, Failed};

pub(super) const OPENCODE: &str = "opencode";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Asked<'a> {
    Status,
    Install(&'a str),
    Remove(&'a str),
}

impl Asked<'_> {
    pub(super) fn command(self) -> String {
        match self {
            Self::Status => "`ck harness status`".into(),
            Self::Install(harness) => format!("`ck harness install {harness}`"),
            Self::Remove(harness) => format!("`ck harness remove {harness}`"),
        }
    }

    /// The end of a sentence that says the request changed nothing.
    fn nothing_done(self) -> &'static str {
        match self {
            Self::Status => "so nothing can be shown",
            Self::Install(_) => "so nothing was installed",
            Self::Remove(_) => "so nothing was removed",
        }
    }
}

pub(super) fn name(harness: &str) -> &str {
    match harness {
        "claude-code" => "Claude Code",
        "antigravity" => "Antigravity",
        "opencode" => "OpenCode",
        "pi" => "Pi",
        other => other,
    }
}

/// The program's name, with its version when that is known.
pub(super) fn title(row: &Row) -> String {
    match &row.version {
        Some(version) => format!("{} {version}", name(&row.harness)),
        None => name(&row.harness).to_owned(),
    }
}

/// Only these have an install of CortexKit's own.
fn installable(harness: &str) -> bool {
    matches!(harness, "claude-code" | "antigravity" | "opencode")
}

fn whence(row: &Row) -> &'static str {
    match row.source.as_deref() {
        Some("thalamus") => "installed by CortexKit",
        Some("config") => "found on this computer, named in CortexKit's settings",
        _ => "found on this computer",
    }
}

/// The person's own OpenCode or Pi, which can run. CortexKit adds only its sign-in plugins.
fn is_own(row: &Row) -> bool {
    matches!(&*row.harness, "opencode" | pi::PI)
        && row.source.as_deref() == Some("person")
        && row.state != "needs_update"
}

/// One line of `ck harness status`.
pub(super) fn status(row: &Row) -> String {
    if let Some(line) = pi::status(row) {
        return line;
    }
    let title = title(row);
    let install = Asked::Install(&row.harness).command();
    let named = row.source.as_deref() == Some("config");
    match row.state.as_str() {
        "ready" => format!(
            "{title}: {}{}{}",
            whence(row),
            versions::mark(row),
            versions::newer(row)
        ),
        "installing" => {
            let far = amount(row).map(|amount| format!(" ({amount})"));
            let doing = if is_own(row) {
                "being set up"
            } else {
                "being installed"
            };
            format!(
                "{}: {doing} now{}",
                name(&row.harness),
                far.unwrap_or_default()
            )
        }
        "not_installed" if is_own(row) => format!(
            "{title}: found on this computer{}, but CortexKit doesn't use it yet. To set it up, run {install}.",
            versions::mark(row)
        ),
        "not_installed" if installable(&row.harness) => {
            format!("{title}: not installed. To install it, run {install}.")
        }
        "not_installed" => format!("{title}: not installed"),
        "needs_update" if row.harness == "opencode" && !named && too_old(row).is_some() => {
            format!(
                "{} To install one for CortexKit, run {install}. Yours stays as it is.",
                too_old(row).unwrap_or_default()
            )
        }
        "needs_update" if installable(&row.harness) && !named => format!(
            "{title}: {}, but this version doesn't work with CortexKit. To install one that does, run {install}.",
            whence(row)
        ),
        "needs_update" => format!(
            "{title}: {}, but this version doesn't work with CortexKit. Update it.",
            whence(row)
        ),
        // A job that failed has its counts. Without them, the copy itself can't be used.
        "failed" if row.received_bytes.is_some() => format!(
            "{}: the last install didn't work. {}",
            name(&row.harness),
            why_failed(row)
        ),
        "failed" if row.reason_code.as_deref() == Some("took_too_long") => format!(
            "{title}: {}, but it took too long to start. Close other programs, then run {} again.",
            whence(row),
            Asked::Status.command()
        ),
        "failed" => {
            let place = row.path.as_ref().map(|path| format!(" ({path})"));
            format!(
                "{title}: {}{}, but it can't be started. {}",
                whence(row),
                place.unwrap_or_default(),
                if named || !installable(&row.harness) {
                    "Install that program again.".into()
                } else {
                    format!("Run {install}.")
                }
            )
        }
        _ => format!("{title}: {}", whence(row)),
    }
}

/// The sentence about an OpenCode that this build can't run.
fn too_old(row: &Row) -> Option<String> {
    thalamus_harness_opencode::host::unsupported(row.version.as_deref()?)
}

const MB: u64 = 1_000_000;

fn megabytes(bytes: u64) -> u64 {
    // A size under one megabyte isn't nothing.
    bytes.div_ceil(MB)
}

/// How much has been downloaded, as far as that is known.
pub(super) fn amount(row: &Row) -> Option<String> {
    let received = row.received_bytes.unwrap_or(0);
    match row.total_bytes.or(row.download_bytes) {
        Some(total) => Some(format!(
            "{} of {} MB",
            megabytes(received),
            megabytes(total)
        )),
        None => (received > 0).then(|| format!("{} MB", megabytes(received))),
    }
}

pub(super) fn progress(row: &Row) -> String {
    if row.harness == pi::PI {
        return pi::progress(row);
    }
    let name = if is_own(row) {
        "the sign-in plugins for OpenCode"
    } else {
        name(&row.harness)
    };
    let received = row.received_bytes.unwrap_or(0);
    if row.total_bytes.is_some_and(|total| received >= total) {
        return format!("Unpacking and checking {name}");
    }
    match amount(row) {
        Some(amount) => format!("Downloading {name}: {amount}"),
        None => format!("Downloading {name}"),
    }
}

pub(super) fn installed(row: &Row) -> String {
    if is_own(row) {
        return format!("CortexKit now uses {} on this computer.", title(row));
    }
    format!("{} is installed.", title(row))
}

pub(super) fn already_installed(row: &Row) -> String {
    if is_own(row) {
        return format!("CortexKit already uses {} on this computer.", title(row));
    }
    format!("{} is already installed.", title(row))
}

/// Why an install that ran ended without a program.
pub(super) fn not_installed(row: &Row) -> String {
    if let Some(why) = (row.harness == pi::PI)
        .then(|| pi::not_installed(row))
        .flatten()
    {
        return why;
    }
    let name = name(&row.harness);
    match row.state.as_str() {
        "failed" if is_own(row) => {
            format!("{name} wasn't set up. {}", why_failed(row))
        }
        "failed" => format!("{name} wasn't installed. {}", why_failed(row)),
        "needs_update" => format!(
            "{} is there, but this version doesn't work with CortexKit, and no other one was installed. {}",
            title(row),
            SEND_REPORT
        ),
        _ => format!(
            "The install stopped before it was done, probably because CortexKit was restarted. Run {} again.",
            Asked::Install(&row.harness).command()
        ),
    }
}

pub(super) const SEND_REPORT: &str =
    "Run `ck doctor` and send its report, so that this can be repaired.";

pub(super) fn why_failed(row: &Row) -> String {
    let again = Asked::Install(&row.harness).command();
    match row.reason_code.as_deref() {
        Some("download_failed") if row.connection.is_some() => {
            no_connection(row.connection.as_deref().unwrap_or_default(), &again)
        }
        Some("download_failed") => format!(
            "The download was cut off or refused. Check this computer's internet connection, then run {again} again."
        ),
        Some("checksum_mismatch") => format!(
            "The downloaded file wasn't the expected one, so it was thrown away. Run {again} once more. If that doesn't help, run `ck doctor` and send its report."
        ),
        Some("disk_full") => format!(
            "This computer's disk is full. Free some space, then run {again} again."
        ),
        Some("doesnt_start") => format!(
            "The downloaded program doesn't start on this computer. {SEND_REPORT}"
        ),
        Some("took_too_long") => format!(
            "The program took too long to start. Close other programs, then run {again} again."
        ),
        Some("unsafe_path") => format!(
            "Something else changed the folder where CortexKit keeps it, so CortexKit left it alone. {SEND_REPORT}"
        ),
        _ => format!("Something went wrong inside CortexKit. {SEND_REPORT}"),
    }
}

/// Why the download found no connection, and what helps. The page
/// `docs/module/thalamus-harness.md` says the same of a chat.
fn no_connection(connection: &str, again: &str) -> String {
    const CHECK: &str = "Check the proxy's address where it is set: in CortexKit's own proxy setting, in the variables `HTTPS_PROXY` and `HTTP_PROXY`, or in the network settings of macOS or Windows.";
    match connection {
        "proxy_unreachable" => format!(
            "The proxy that is set on this computer can't be reached. {CHECK} If it is right, ask whoever manages the network. Then run {again} again."
        ),
        "proxy_refused" => format!(
            "The proxy refused the connection. {CHECK} If it is right, ask whoever manages the network to let CortexKit download its programs. Then run {again} again."
        ),
        "proxy_wants_sign_in" => format!(
            "The proxy wants a sign-in. Ask whoever manages the network for a name and password for the proxy, or to let CortexKit through without them. Then run {again} again."
        ),
        "tls_untrusted" => format!(
            "This computer doesn't trust the certificate that came with the connection. Usually an antivirus program or a company network looks into encrypted connections with a certificate of its own. CortexKit accepts it once it is on this computer's own list of trusted certificates, where whoever manages the network can put it. Then run {again} again."
        ),
        "tls_expired" => format!(
            "The certificate that came with the connection has expired or isn't valid yet. Check this computer's clock, then run {again} again."
        ),
        "tls_wrong_host" => format!(
            "The certificate that came with the connection belongs to another address. You may be on a Wi-Fi that wants a sign-in in the browser first. Open a page in the browser, then run {again} again."
        ),
        // A newer service can know more causes than this command.
        _ => format!(
            "The download found no connection. Check this computer's internet connection, then run {again} again."
        ),
    }
}

/// After a removal. `before` and `after` are the program's rows around it.
pub(super) fn removed(before: &Row, after: &Row) -> String {
    if before.harness == pi::PI {
        return pi::removed(before, after);
    }
    let name = name(&before.harness);
    let stays = match after.source.as_deref() {
        Some("thalamus") | None => false,
        Some(_) => after.state == "ready" || is_own(after),
    };
    let own = stays.then(|| {
        format!(
            "{} stays: CortexKit didn't install that copy.",
            title(after)
        )
    });
    match (before.source.as_deref(), own) {
        (Some("thalamus"), None) => format!("{name} was removed."),
        (Some("thalamus"), Some(own)) => format!("CortexKit's own copy was removed. {own}"),
        // The copy found first hides one of CortexKit's own, so the row can't tell whether
        // there was one.
        (_, Some(own)) => format!("{own} CortexKit has no copy of its own now."),
        (_, None) => nothing_to_remove(&before.harness),
    }
}

pub(super) fn nothing_to_remove(harness: &str) -> String {
    format!(
        "There is nothing to remove: CortexKit hasn't installed {} on this computer.",
        name(harness)
    )
}

pub(super) fn left(harness: &str) -> String {
    format!(
        "The install of {} goes on without this command. Run `ck harness status` to see how far it is.",
        name(harness)
    )
}

pub(super) const WAITS_FOR_CONFIRMATION: &str = "CortexKit waits until you confirm on this computer that it's you. If nothing asks you, press Ctrl-C and run the command in a terminal.";

pub(super) fn lost_sight(harness: &str) -> String {
    format!(
        "The CortexKit service stopped answering, so it isn't known whether {} was installed. Run `ck harness status` to see.",
        name(harness)
    )
}

pub(super) fn no_service(connection: Option<&std::path::Path>) -> String {
    match connection {
        None => {
            "The CortexKit service can't be reached on this computer. Run `ck doctor` to see why."
                .into()
        }
        Some(path) => format!(
            "No CortexKit service can be reached through the connection file {}.",
            path.display()
        ),
    }
}

pub(super) fn failed(asked: Asked<'_>, why: &Failed) -> String {
    match why {
        Failed::Refused(body) => refused(asked, body),
        Failed::NotReached => format!(
            "The part of CortexKit that looks after these programs doesn't run, {}. Run `ck doctor` to see why.",
            asked.nothing_done()
        ),
        Failed::Lost => match asked {
            Asked::Install(harness) => lost_sight(harness),
            Asked::Status => "The CortexKit service didn't answer. Run `ck doctor` to see why.".into(),
            Asked::Remove(harness) => format!(
                "The CortexKit service stopped answering, so it isn't known whether {} was removed. Run `ck harness status` to see.",
                name(harness)
            ),
        },
    }
}

fn refused(asked: Asked<'_>, body: &ErrorBody) -> String {
    let nothing_done = asked.nothing_done();
    let again = asked.command();
    let harness = match asked {
        Asked::Install(harness) | Asked::Remove(harness) => name(harness),
        Asked::Status => "",
    };
    let found = " If you install it yourself, CortexKit finds it.";
    if let Some(sentence) = confirmation::sentence(body.detail.as_ref()) {
        return sentence;
    }
    let of_pi = match asked {
        Asked::Install(pi::PI) => pi::refused(&body.code, &body.message),
        Asked::Remove(pi::PI) => pi::not_removed(&body.code, &body.message),
        _ => None,
    };
    if let Some(sentence) = of_pi {
        return sentence;
    }
    let reason = body
        .detail
        .as_ref()
        .and_then(|detail| detail["reason"].as_str());
    match reason {
        Some("not_answered_in_time") => {
            return format!("Nobody confirmed within five minutes, {nothing_done}. Run {again} again.")
        }
        Some("already_asking") => {
            return "CortexKit is already asking you to confirm this. Answer that question first."
                .into()
        }
        Some("too_many_questions") => {
            return "CortexKit is already asking you to confirm several other things. Answer one of those questions first."
                .into()
        }
        _ => {}
    }
    match (body.code.as_str(), asked) {
        // The module writes these two for the person, with the date.
        ("list_expired", _) => body.message.clone(),
        ("clock_wrong", _) => {
            format!("{} Set it right, then run {again} again.", body.message)
        }
        ("operator_declined", _) => format!("It wasn't confirmed that it's you, {nothing_done}."),
        ("operator_presence_unavailable" | "operator_verification_unavailable", _) => {
            format!("This computer couldn't ask whether it's you, {nothing_done}.")
        }
        ("busy", Asked::Remove(_)) => format!(
            "{harness} is in use or being installed, {nothing_done}. End its chats, then run {again} again."
        ),
        ("busy", _) => format!(
            "CortexKit has too much to do at the moment, {nothing_done}. Wait a minute, then run {again} again."
        ),
        ("harness_broken", _) => format!(
            "CortexKit's settings name one particular copy of {harness}, and that copy can't be used, {nothing_done}. Update or replace that copy. `ck harness status` shows which one it is."
        ),
        ("no_list", _) => format!(
            "CortexKit doesn't have a current list of the versions it may install, {nothing_done}. Check this computer's internet connection, then run {again} again."
        ),
        ("not_listed", _) => format!(
            "CortexKit doesn't offer {harness} at the moment, {nothing_done}.{found}"
        ),
        ("unsupported_platform", _) => {
            format!("CortexKit can't install {harness} on this kind of computer.{found}")
        }
        ("update_required", _) => format!(
            "This version of CortexKit is too old to install {harness}. Run `ck upgrade`, then run {again} again."
        ),
        ("unsafe_path", _) => format!(
            "Something else changed the folder where CortexKit keeps {harness}, {nothing_done}. {SEND_REPORT}"
        ),
        ("list_damaged" | "install_state_damaged", _) => format!(
            "CortexKit's own records about its installs are damaged, {nothing_done}. {SEND_REPORT}"
        ),
        _ => format!("Something went wrong inside CortexKit, {nothing_done}. {SEND_REPORT}"),
    }
}

/// [`status`], with the switch in the settings: a program that is there and fine still answers no
/// chat while it is switched off.
pub(super) fn status_with_switch(row: &Row) -> String {
    if !row.switched_off {
        return status(row);
    }
    if row.state == "ready" {
        return format!(
            "{}: installed, but switched off in Alfonso's settings",
            title(row)
        );
    }
    let line = status(row);
    let end = if line.ends_with('.') { "" } else { "." };
    format!("{line}{end} It is switched off in Alfonso's settings.")
}

/// The last line of an install of a program that no chat may use yet.
pub(super) fn switched_off(row: &Row) -> String {
    format!(
        "{} is switched off, so no chat can run in it. Switch it on in Alfonso's settings, under Third-Party Harnesses.",
        name(&row.harness)
    )
}
