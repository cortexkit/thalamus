mod cards;

use super::causes::{Problem, Program};
use super::{
    code, count, evidence, finding_saying, open_regular, path_value, within, Paths, Targets,
};
use crate::config::{Deployment, LaunchConfig};
use crate::harness_discovery::DiscoverableHarness;
use crate::harness_programs;
use crate::harness_sign_ins::{self, SignIns};
use crate::harness_versions::Harness;
use crate::opencode2::installed::own;
use crate::settings::{self, Settings};
use cortexkit_doctor::{EvidenceValue, Finding, Mode, PathCategory};
use std::io::{self, Read};
use std::path::Path;

pub(super) fn settings(paths: &Paths, out: &mut Vec<Finding>) -> Option<Settings> {
    let settings = match read(&paths.settings, &paths.config_home).ok()? {
        Some(bytes) => {
            settings::parse_declared(std::str::from_utf8(&bytes).ok()?)
                .ok()?
                .1
        }
        None => Settings::default(),
    };
    match settings::check(&settings) {
        Ok(()) => Some(settings),
        Err(problem) => {
            let field = field_code(&problem.pointer);
            // The reasons are the module's own fixed texts, so no value from the file shows.
            let summary = format!(
                "Third-Party Harnesses can't run its agents: the setting {field} isn't allowed ({}). Correct it in Alfonso Desktop's Settings.",
                problem.reason
            );
            finding_saying(
                out,
                "settings.invalid",
                Some(&summary),
                evidence([
                    ("count", count(1)),
                    ("path", path_value(&paths.settings, PathCategory::Config)),
                    ("field", code(&field)),
                ]),
                [Problem::SettingUnusable {
                    setting: (field != "document").then_some(field.as_str()),
                }
                .into()],
            );
            None
        }
    }
}

fn field_code(pointer: &str) -> String {
    let schema = settings::schema();
    let mut node = &schema;
    let mut names = Vec::new();
    // Unknown keys and env names come from the file, not the schema. Keep the
    // nearest published field so a refused key cannot leak into public evidence.
    for name in pointer.split('/').skip(1) {
        let Some(child) = node["properties"].get(name) else {
            break;
        };
        names.push(name);
        node = child;
    }
    if names.is_empty() {
        "document".into()
    } else {
        names.join(".")
    }
}

pub(super) fn check(
    paths: &Paths,
    settings: Option<&Settings>,
    mode: Mode,
    out: &mut Vec<Finding>,
) {
    let path = paths.root().join("config.json");
    let mut nothing_set_up = false;
    let deployment = match read(&path, &paths.data_home) {
        Ok(None) => {
            // Every agent program is found without the file.
            nothing_set_up = true;
            Deployment::default()
        }
        Ok(Some(bytes)) => match Deployment::for_doctor(&bytes) {
            Ok(deployment) => deployment,
            Err(_) => {
                deployment_finding(
                    out,
                    &path,
                    "deployment.invalid",
                    Some(Problem::InstallationDamaged),
                );
                return;
            }
        },
        Err(_) => {
            deployment_finding(out, &path, "deployment.invalid", None);
            return;
        }
    };

    let mut versions = Targets::default();
    for (harness, version) in deployment.unsupported_versions() {
        versions.push([
            ("harness", code(harness)),
            ("version", version_value(version)),
        ]);
        let program = match harness {
            "claude-code" => Harness::ClaudeCode,
            "antigravity" => Harness::Antigravity,
            _ => continue,
        };
        if program.unsupported(version).is_some() {
            versions.cause(Problem::ProgramTooOld {
                program,
                version: Some(version),
            });
        }
    }
    versions.report(out, "host.version_unsupported");
    cards::check(paths, &deployment, mode, out);
    let config =
        settings.map(|settings| LaunchConfig::resolve(paths.root(), deployment, settings.clone()));
    // The switched-on agents that need no install file, and whether a copy is here.
    let found: Vec<_> = config
        .iter()
        .flat_map(|config| {
            [
                (config.finds_claude_code, DiscoverableHarness::ClaudeCode),
                (config.finds_antigravity, DiscoverableHarness::Antigravity),
                (config.finds_opencode2, DiscoverableHarness::OpenCode),
                (config.finds_pi(), DiscoverableHarness::Pi),
            ]
        })
        .filter(|(finds, _)| *finds)
        .map(|(_, harness)| {
            let copy = harness_programs::any_copy(paths.root(), harness);
            (harness, copy && may_run(paths.root(), harness))
        })
        .collect();
    report_missing(paths, nothing_set_up, &found, out);
    if let Some(config) = config {
        check_executables(paths, config, out);
    }
}

/// Whether a copy of `harness` that is here may run, as far as files tell: the module notes
/// an OpenCode whose version can't.
pub(super) fn may_run(root: &Path, harness: DiscoverableHarness) -> bool {
    harness != DiscoverableHarness::OpenCode || own::unusable(root).is_none()
}

const CLAUDE_CODE_NOT_INSTALLED: &str = "Claude Code isn't installed on this computer, so agents on it can't start. Run `ck harness install claude-code` if you want to use it.";
const ANTIGRAVITY_NOT_INSTALLED: &str = "Antigravity isn't installed on this computer, so agents on it can't start. Run `ck harness install antigravity` if you want to use it.";
pub(super) const NEITHER_INSTALLED: &str = "Claude Code and Antigravity aren't installed, so agents on them can't start. To use one, run `ck harness install claude-code` or `ck harness install antigravity`.";

/// Report the programs of `found`, each with whether a copy is here, that are missing. A
/// program that a sign-in needs gets its own finding, also where nothing was set up yet: on
/// a new computer it is what keeps the chats on that plan from starting.
pub(super) fn report_missing(
    paths: &Paths,
    nothing_set_up: bool,
    found: &[(DiscoverableHarness, bool)],
    out: &mut Vec<Finding>,
) {
    let sign_ins = sign_ins(paths);
    let (needed, unneeded): (Vec<_>, Vec<_>) = found
        .iter()
        .filter(|(_, here)| !here)
        .map(|(harness, _)| *harness)
        .partition(|harness| {
            sign_ins.is_some_and(|sign_ins| sign_ins.need(*harness))
                || *harness == DiscoverableHarness::OpenCode && has_opencode_chats(paths)
                || *harness == DiscoverableHarness::Pi && has_pi_chats(paths.root())
        });
    for harness in &needed {
        let id = match harness {
            DiscoverableHarness::ClaudeCode => "harness.claude_code_needed",
            DiscoverableHarness::Antigravity => "harness.antigravity_needed",
            DiscoverableHarness::OpenCode | DiscoverableHarness::OpenCodeSignIns => {
                "harness.opencode_needed"
            }
            DiscoverableHarness::Pi => "harness.pi_needed",
        };
        let program = Harness::from(*harness);
        let unusable = (*harness == DiscoverableHarness::OpenCode)
            .then(|| own::unusable_with_version(paths.root()))
            .flatten();
        let too_old = unusable.as_ref().map(|(_, why)| {
            format!(
                "{why} Update it, or run `ck harness install opencode`, which leaves yours alone."
            )
        });
        let cause = match &unusable {
            Some((version, _)) => Some(Problem::ProgramTooOld {
                program,
                version: Some(version),
            }),
            // Pi discovery rejects both missing packages and packages it cannot use.
            // The finding says “no usable Pi”; it does not establish which is true.
            None if program == Harness::Pi => None,
            None => Some(Problem::ProgramMissing(program.into())),
        };
        finding_saying(
            out,
            id,
            too_old.as_deref(),
            evidence([("count", count(1)), ("harness", code(program.as_str()))]),
            cause.map(Into::into),
        );
    }
    if nothing_set_up && needed.is_empty() && !found.iter().any(|(_, here)| *here) {
        deployment_finding(
            out,
            &paths.root().join("config.json"),
            "deployment.none",
            None,
        );
    } else {
        let mut missing = Targets::default();
        // Nobody chooses OpenCode for new work, and people bring Pi themselves, so these are
        // named only when something needs them.
        let unneeded: Vec<_> = unneeded
            .into_iter()
            .filter(|harness| {
                !matches!(
                    harness,
                    DiscoverableHarness::OpenCode | DiscoverableHarness::Pi
                )
            })
            .collect();
        for harness in &unneeded {
            let program = Harness::from(*harness);
            missing.push([("harness", code(program.as_str()))]);
            missing.cause(Problem::ProgramMissing(program.into()));
        }
        let summary = match unneeded[..] {
            [DiscoverableHarness::ClaudeCode] => CLAUDE_CODE_NOT_INSTALLED,
            [DiscoverableHarness::Antigravity] => ANTIGRAVITY_NOT_INSTALLED,
            _ => NEITHER_INSTALLED,
        };
        missing.report_saying(out, "host.not_installed", Some(summary));
    }
}

/// Which programs the sign-ins need, as the module last saw it. `None` when that isn't known.
fn sign_ins(paths: &Paths) -> Option<SignIns> {
    let path = paths.root().join(harness_sign_ins::FILE);
    let bytes = read(&path, &paths.data_home).ok()??;
    harness_sign_ins::read(&bytes, crate::now().0)
}

/// Each of Pi's chats has a folder of its own, made when it first starts or is brought here.
fn has_pi_chats(root: &Path) -> bool {
    std::fs::read_dir(root.join("pi-sessions")).is_ok_and(|mut entries| entries.next().is_some())
}

fn has_opencode_chats(paths: &Paths) -> bool {
    use crate::{opencode2::stored_media::database, runner::host::ServerRole};
    [ServerRole::Heads, ServerRole::Workers]
        .into_iter()
        .any(|role| {
            super::store::opencode_chats(
                &database(&paths.root().join(role.handle_id()).to_string_lossy()),
                &paths.data_home,
            )
        })
}

fn deployment_finding(out: &mut Vec<Finding>, path: &Path, id: &str, problem: Option<Problem<'_>>) {
    finding_saying(
        out,
        id,
        None,
        evidence([
            ("count", count(1)),
            ("path", path_value(path, PathCategory::Data)),
        ]),
        problem.map(Into::into),
    );
}

fn check_executables(paths: &Paths, config: LaunchConfig, out: &mut Vec<Finding>) {
    let mut missing = Targets::default();
    let mut check =
        |harness: Harness, path: &Path, version: Option<&str>, script: bool, program: Program| {
            let metadata = std::fs::metadata(path);
            if metadata
                .as_ref()
                .is_ok_and(|meta| executable(path, meta, script))
            {
                return;
            }
            match metadata {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    missing.cause(Problem::ProgramMissing(program))
                }
                Ok(_) => missing.cause(Problem::ProgramDoesNotStart(program)),
                Err(_) => (),
            }
            let pair = [
                (
                    "harness",
                    code(if harness == Harness::OpenCode {
                        "opencode2"
                    } else {
                        harness.as_str()
                    }),
                ),
                ("path", path_value(path, paths.category(path))),
            ];
            if let Some(version) = version {
                let [harness, path] = pair;
                missing.push([harness, path, ("version", version_value(version))]);
            } else {
                missing.push(pair);
            }
        };
    if let Some(host) = &config.opencode2 {
        check(
            Harness::OpenCode,
            &host.executable,
            None,
            false,
            Harness::OpenCode.into(),
        );
    }
    if let Some(head) = config
        .pi
        .as_ref()
        .and_then(|host| host.hosted_heads.as_ref())
        .filter(|head| head.found.is_none())
    {
        check(
            Harness::Pi,
            &head.pi,
            None,
            cfg!(windows),
            Harness::Pi.into(),
        );
        let node = head
            .node
            .join(if cfg!(windows) { "node.exe" } else { "node" });
        check(Harness::Pi, &node, None, false, Program::Node);
    }
    if let Some(host) = &config.claude_code {
        check(
            Harness::ClaudeCode,
            &host.executable,
            Some(&host.version),
            false,
            Harness::ClaudeCode.into(),
        );
    }
    if let Some(host) = &config.antigravity {
        check(
            Harness::Antigravity,
            &host.executable,
            Some(&host.version),
            false,
            Harness::Antigravity.into(),
        );
    }
    missing.report(out, "host.executable_missing");
}

fn executable(_path: &Path, meta: &std::fs::Metadata, script: bool) -> bool {
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        script || meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        script
            || _path
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
    }
}

fn version_value(version: &str) -> EvidenceValue {
    EvidenceValue::Version(version.into())
}

fn read(path: &Path, home: &Path) -> io::Result<Option<Vec<u8>>> {
    let path = match within(path, home) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    open_regular(&path)?.read_to_end(&mut bytes)?;
    Ok(Some(bytes))
}
