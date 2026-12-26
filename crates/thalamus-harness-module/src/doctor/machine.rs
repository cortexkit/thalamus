use super::{count, evidence, finding, path_value};
use crate::antigravity::company;
use crate::claude_code::host::managed_settings;
use crate::opencode2::machine_config::Paths;
use crate::settings::Settings;
use cortexkit_doctor::{Finding, PathCategory};
use std::io;

pub(super) fn check(settings: &Settings, out: &mut Vec<Finding>) {
    check_at(
        settings,
        Paths::system,
        managed_settings::check_computer,
        || company::check(&company::platform_path()),
        out,
    );
}

pub(super) fn check_at(
    settings: &Settings,
    opencode: impl FnOnce() -> io::Result<Paths>,
    claude: impl FnOnce() -> Result<(), String>,
    antigravity: impl FnOnce() -> Result<(), String>,
    out: &mut Vec<Finding>,
) {
    if let Some(path) = settings
        .opencode2
        .enabled
        .then(opencode)
        .and_then(Result::ok)
        .and_then(|paths| paths.blocking_entry())
    {
        finding(
            out,
            "opencode.machine_config",
            evidence([
                ("count", count(1)),
                ("path", path_value(&path, PathCategory::Other)),
            ]),
        );
    }
    if settings.claude_code.enabled && claude().is_err() {
        finding(
            out,
            "claude_code.managed_policy",
            evidence([("count", count(1))]),
        );
    }
    if settings.antigravity.enabled && antigravity().is_err() {
        finding(
            out,
            "antigravity.managed_policy",
            evidence([("count", count(1))]),
        );
    }
}
