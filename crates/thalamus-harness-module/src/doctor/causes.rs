use crate::harness_versions::Harness;
use cortexkit_causes::{Cause, Value};
use cortexkit_doctor::Finding;
use std::path::Path;

pub(super) enum Program {
    Harness(Harness),
    Node,
}

impl From<Harness> for Program {
    fn from(harness: Harness) -> Self {
        Self::Harness(harness)
    }
}

impl Program {
    fn value(self) -> Value {
        match self {
            Self::Harness(harness) => Value::thing_named(harness.as_str(), harness.name()),
            Self::Node => Value::thing_named("node", "Node.js"),
        }
    }
}

pub(super) enum Problem<'a> {
    FolderClosed(&'a Path),
    #[cfg(unix)]
    OthersCanRead(&'a Path),
    InstallationDamaged,
    SettingUnusable {
        setting: Option<&'a str>,
    },
    ProgramMissing(Program),
    ProgramDoesNotStart(Program),
    ProgramTooOld {
        program: Harness,
        version: Option<&'a str>,
    },
    CompanyForbids {
        program: Harness,
        rule: &'a str,
    },
    MachineSettingsInWay {
        program: Harness,
        file: &'a Path,
    },
}

impl From<Problem<'_>> for Cause {
    fn from(problem: Problem<'_>) -> Self {
        use Problem::*;

        let path = |path: &Path| Value::name(path.to_string_lossy());
        let program = |code, group, program: Program| {
            Cause::new(code, group).with_value("program", program.value())
        };
        match problem {
            FolderClosed(folder) => {
                Cause::new("folder_closed", "disk").with_value("folder", path(folder))
            }
            #[cfg(unix)]
            OthersCanRead(folder) => {
                Cause::new("others_can_read", "permission").with_value("folder", path(folder))
            }
            InstallationDamaged => Cause::new("installation_damaged", "defect"),
            SettingUnusable { setting } => {
                let cause = Cause::new("setting_unusable", "settings")
                    .with_value("effect", Value::choice("not_started"));
                optional_name(cause, "setting", setting)
            }
            ProgramMissing(which) => program("program_missing", "not_found", which),
            ProgramDoesNotStart(which) => program("program_does_not_start", "other", which),
            ProgramTooOld {
                program: which,
                version,
            } => {
                let cause = program("program_too_old", "update", which.into());
                optional_name(cause, "version", version)
            }
            CompanyForbids {
                program: which,
                rule,
            } => program("company_forbids", "permission", which.into())
                .with_value("rule", Value::name(rule)),
            MachineSettingsInWay {
                program: which,
                file,
            } => program("machine_settings_in_way", "settings", which.into())
                .with_value("file", path(file)),
        }
    }
}

fn optional_name(cause: Cause, key: &str, value: Option<&str>) -> Cause {
    match value {
        Some(value) => cause.with_value(key, Value::name(value)),
        None => cause,
    }
}

pub(super) fn attach(mut finding: Finding, causes: impl IntoIterator<Item = Cause>) -> Finding {
    let mut accepted = Vec::new();
    for cause in causes {
        if accepted.len() == 8 {
            break;
        }
        if accepted.contains(&cause) {
            continue;
        }
        accepted.push(cause);
        // A path or version may be too long or look like a secret. Keep the finding and
        // its other causes rather than failing the check or sending that value.
        if let Ok(with_cause) = finding.clone().with_causes(accepted.clone()) {
            finding = with_cause;
        } else {
            accepted.pop();
        }
    }
    finding
}
