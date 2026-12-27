use super::{causes::Problem, count, evidence, finding_saying, path_value};
use crate::antigravity::company;
use crate::claude_code::host::managed_settings;
use crate::harness_versions::Harness;
use crate::opencode2::machine_config::Paths;
use crate::settings::Settings;
use cortexkit_doctor::{Finding, PathCategory};
use std::io;

pub(super) fn check(settings: &Settings, out: &mut Vec<Finding>) {
    check_at(
        settings,
        Paths::system,
        managed_settings::diagnose_computer,
        || company::blocking(&company::platform_path()),
        out,
    );
}

pub(super) fn check_at(
    settings: &Settings,
    opencode: impl FnOnce() -> io::Result<Paths>,
    claude: impl FnOnce() -> Result<(), (String, Option<String>)>,
    antigravity: impl FnOnce() -> Result<(), (String, Option<String>)>,
    out: &mut Vec<Finding>,
) {
    if let Some(path) = settings
        .opencode2
        .enabled
        .then(opencode)
        .and_then(Result::ok)
        .and_then(|paths| paths.blocking_entry())
    {
        finding_saying(
            out,
            "opencode.machine_config",
            None,
            evidence([
                ("count", count(1)),
                ("path", path_value(&path, PathCategory::Other)),
            ]),
            [Problem::MachineSettingsInWay {
                program: Harness::OpenCode,
                file: &path,
            }
            .into()],
        );
    }
    let policies = [
        (
            settings.claude_code.enabled.then(claude),
            "claude_code.managed_policy",
            Harness::ClaudeCode,
        ),
        (
            settings.antigravity.enabled.then(antigravity),
            "antigravity.managed_policy",
            Harness::Antigravity,
        ),
    ];
    for (checked, id, program) in policies {
        if let Some(Err((why, rule))) = checked {
            let said = blocked(program.name(), &why);
            finding_saying(
                out,
                id,
                said.as_deref(),
                evidence([("count", count(1))]),
                rule.as_deref()
                    .map(|rule| Problem::CompanyForbids { program, rule }.into()),
            );
        }
    }
}

/// Whoever manages the computer has to know which rule it is. `why` names it first and then its
/// place, whose end is left out when the text is longer than that of a finding may be.
pub(super) fn blocked(program: &str, why: &str) -> Option<String> {
    let said = format!(
        "{program} chats can't start. Ask whoever manages this computer to change this: {why}"
    );
    if said.chars().any(char::is_control) {
        return None;
    }
    Some(match said.char_indices().nth(199) {
        Some((end, _)) if said.chars().count() > 200 => format!("{}…", &said[..end]),
        _ => said,
    })
}
