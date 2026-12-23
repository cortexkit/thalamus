mod cards;

use super::{code, count, evidence, finding, open_regular, path_value, within, Paths, Targets};
use crate::config::{Deployment, LaunchConfig};
use crate::harness_discovery::DiscoverableHarness;
use crate::harness_programs;
use crate::harness_versions::Harness;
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
            finding(
                out,
                "settings.invalid",
                evidence([
                    ("count", count(1)),
                    ("path", path_value(&paths.settings, PathCategory::Config)),
                    ("field", code(field_code(&problem.pointer))),
                ]),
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
            if ran_agents(paths.root()) {
                deployment_finding(out, &path, "deployment.missing");
            } else {
                nothing_set_up = true;
            }
            Deployment::default()
        }
        result => match result
            .ok()
            .flatten()
            .and_then(|bytes| Deployment::for_doctor(&bytes).ok())
        {
            Some(deployment) => deployment,
            None => {
                deployment_finding(out, &path, "deployment.invalid");
                return;
            }
        },
    };

    let mut versions = Targets::default();
    for (harness, version) in deployment.unsupported_versions() {
        versions.push([
            ("harness", code(harness)),
            ("version", version_value(version)),
        ]);
    }
    versions.report(out, "host.version_unsupported");
    cards::check(paths, &deployment, mode, out);
    let config = settings.map(|settings| LaunchConfig::resolve(deployment, settings.clone()));
    // The switched-on agents that need no install file, and whether a copy is here.
    let found: Vec<_> = config
        .iter()
        .flat_map(|config| {
            [
                (config.finds_claude_code, DiscoverableHarness::ClaudeCode),
                (config.finds_antigravity, DiscoverableHarness::Antigravity),
            ]
        })
        .filter(|(finds, _)| *finds)
        .map(|(_, harness)| (harness, harness_programs::any_copy(paths.root(), harness)))
        .collect();
    if nothing_set_up && !found.iter().any(|(_, here)| *here) {
        deployment_finding(out, &path, "deployment.none");
    } else {
        let mut missing = Targets::default();
        for (harness, _) in found.iter().filter(|(_, here)| !here) {
            missing.push([("harness", code(Harness::from(*harness).as_str()))]);
        }
        missing.report(out, "host.not_installed");
    }
    if let Some(config) = config {
        check_executables(paths, config, out);
    }
}

/// Whether an agent program that only the install file can name ever ran under data folder
/// `root`. Each one keeps its chats in a folder of its own, made when it first starts.
/// Without any of them, a missing install file means that none was set up, not that the
/// file was lost. Claude Code and Antigravity are found without the file, so their folders
/// say nothing.
fn ran_agents(root: &Path) -> bool {
    ["opencode2-server", "opencode2-worker-server", "pi-sessions"]
        .iter()
        .any(|folder| {
            std::fs::read_dir(root.join(folder)).is_ok_and(|mut entries| entries.next().is_some())
        })
}

fn deployment_finding(out: &mut Vec<Finding>, path: &Path, id: &str) {
    finding(
        out,
        id,
        evidence([
            ("count", count(1)),
            ("path", path_value(path, PathCategory::Data)),
        ]),
    );
}

fn check_executables(paths: &Paths, config: LaunchConfig, out: &mut Vec<Finding>) {
    let mut missing = Targets::default();
    let mut check = |harness: &str, path: &Path, version: Option<&str>, script: bool| {
        if executable(path, script) {
            return;
        }
        let pair = [
            ("harness", code(harness)),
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
        check("opencode2", &host.executable, None, false);
    }
    if let Some(head) = config
        .pi
        .as_ref()
        .and_then(|host| host.hosted_heads.as_ref())
    {
        check("pi", &head.pi, None, cfg!(windows));
        let node = head
            .node
            .join(if cfg!(windows) { "node.exe" } else { "node" });
        check("pi", &node, None, false);
    }
    if let Some(host) = &config.claude_code {
        check("claude-code", &host.executable, Some(&host.version), false);
    }
    if let Some(host) = &config.antigravity {
        check("antigravity", &host.executable, Some(&host.version), false);
    }
    missing.report(out, "host.executable_missing");
}

fn executable(path: &Path, script: bool) -> bool {
    std::fs::metadata(path).is_ok_and(|meta| {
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
                || path
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
        }
    })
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
