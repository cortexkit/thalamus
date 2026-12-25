use super::{count, evidence, finding, path_value};
use crate::claude_code::host::managed_settings;
use crate::opencode2::machine_config::Paths;
use crate::settings::Settings;
use cortexkit_doctor::{Finding, PathCategory};
use std::io;
use std::path::Path;

pub(super) fn check(settings: &Settings, out: &mut Vec<Finding>) {
    check_at(
        settings,
        Paths::system,
        managed_settings::platform_path(),
        out,
    );
}

pub(super) fn check_at(
    settings: &Settings,
    opencode: impl FnOnce() -> io::Result<Paths>,
    claude: &Path,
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
    if settings.claude_code.enabled && managed_settings::check(claude).is_err() {
        finding(
            out,
            "claude_code.managed_policy",
            evidence([("count", count(1))]),
        );
    }
}
