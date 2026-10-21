use crate::Error;
use std::{ffi::OsString, path::PathBuf};
use subc_protocol::manifest::{
    build_provenance_from_source, BuildGitShaSource, GitTreeState, ManifestProvenance,
};
use thalamus_harness::ledger::{HARNESS_LEDGER_NAMESPACE, MIGRATION_VERSION};

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Help,
    Version,
    MigrationChains,
    Run(PathBuf),
}

pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Command, Error> {
    let mut args = args.into_iter();
    let mut command = None;
    while let Some(arg) = args.next() {
        let next = match arg.to_str() {
            Some("--help" | "-h") => Command::Help,
            Some("--version" | "-V") => Command::Version,
            Some("--migration-chains") => Command::MigrationChains,
            Some("--subc") => {
                let path = args
                    .next()
                    .filter(|p| !p.is_empty() && !p.to_string_lossy().starts_with('-'))
                    .ok_or("--subc requires a connection-file path")?;
                Command::Run(path.into())
            }
            _ => return Err(format!("unknown argument: {}", arg.to_string_lossy()).into()),
        };
        if command.replace(next).is_some() {
            return Err("choose exactly one command".into());
        }
    }
    command.ok_or_else(|| "--subc <connection-file> is required".into())
}

pub fn version_line(version: &str, revision: &str, state: &str) -> String {
    match state {
        "clean" if revision.len() == 40 => {
            format!("ck-thalamus-harness {version} (commit {revision})")
        }
        "dirty" => format!("ck-thalamus-harness {version} (dirty)"),
        _ => format!("ck-thalamus-harness {version} (commit unknown)"),
    }
}

pub fn version() -> String {
    version_line(
        env!("CARGO_PKG_VERSION"),
        env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"),
        env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE"),
    )
}

pub fn migration_chains() -> String {
    serde_json::json!({"runner_retention": 1, "harness_runner_cleanup": 1, thalamus_high_water::NAMESPACE: last(thalamus_high_water::MIGRATIONS), "harness_head_backup": 1, "harness_head_backup_scan": 1, "harness_head_backup_receive": 1, "harness_head_backup_spool": 1, "harness_head_backup_admission": 1, "harness_head_backup_policy": 1, HARNESS_LEDGER_NAMESPACE: MIGRATION_VERSION, thalamus_harness::ledger::delete::NAMESPACE: thalamus_harness::ledger::delete::VERSION, thalamus_harness::ledger::open::NAMESPACE: thalamus_harness::ledger::open::VERSION, thalamus_harness::ledger::llm_runner::NAMESPACE: thalamus_harness::ledger::llm_runner::VERSION, crate::ledger_ui::NAMESPACE: crate::ledger_ui::MIGRATION_VERSION, crate::bridge::shim::NAMESPACE: crate::bridge::shim::MIGRATION_VERSION, crate::compaction::service::NAMESPACE: crate::compaction::service::MIGRATION_VERSION, thalamus_runner_core::compaction::store::NAMESPACE: last(thalamus_runner_core::compaction::store::MIGRATIONS), thalamus_runner_core::NAMESPACE: last(thalamus_runner_core::MIGRATIONS)}).to_string()
}

fn last(chain: &[cortexkit_store::Migration]) -> u32 {
    chain.last().map_or(0, |m| m.version)
}

pub fn provenance(nonce: Option<subc_os::LaunchNonceSource>) -> ManifestProvenance {
    let revision = env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA");
    let state = env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE");
    let source = match state {
        "clean" => BuildGitShaSource::Git {
            revision,
            tree_state: GitTreeState::Clean,
        },
        "dirty" => BuildGitShaSource::Git {
            revision,
            tree_state: GitTreeState::Dirty,
        },
        "no_git_dir" => BuildGitShaSource::NoGitDir,
        _ => BuildGitShaSource::NeverDerived,
    };
    let mut provenance = build_provenance_from_source(source, None, None)
        .expect("build script emits a valid revision");
    if state == "unknown" {
        provenance.build_git_sha_absence_reason = Some(
            subc_protocol::manifest::BuildGitShaAbsenceReason::ForwardCompatibleUnknown(
                "tree_state_unknown".into(),
            ),
        );
    }
    provenance.with_launch_nonce_source(
        nonce.map(|n| subc_protocol::manifest::LaunchNonceSource::from_wire_name(n.as_str())),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cli_is_closed_even_with_an_informational_flag() {
        for args in [
            vec!["--version", "--bad"],
            vec!["--bad", "--version"],
            vec!["--subc", "x", "--bad"],
            vec!["--subc"],
            vec![],
            vec!["--subc", "--version"],
            vec!["--subc", "x", "--subc", "y"],
        ] {
            assert!(parse(args.into_iter().map(OsString::from)).is_err());
        }
        for (flag, expected) in [
            ("--version", Command::Version),
            ("-V", Command::Version),
            ("--migration-chains", Command::MigrationChains),
            ("--help", Command::Help),
        ] {
            assert_eq!(parse([OsString::from(flag)]).unwrap(), expected);
        }
        assert_eq!(
            parse(["--subc", "x"].map(OsString::from)).unwrap(),
            Command::Run("x".into())
        );
    }
    #[test]
    fn provenance_and_migration_probes_are_honest() {
        let sha = "0123456789012345678901234567890123456789";
        assert_eq!(
            version_line("1", sha, "clean"),
            format!("ck-thalamus-harness 1 (commit {sha})")
        );
        assert_eq!(
            version_line("1", sha, "dirty"),
            "ck-thalamus-harness 1 (dirty)"
        );
        for state in ["unknown", "no_git_dir", "future"] {
            assert_eq!(
                version_line("1", sha, state),
                "ck-thalamus-harness 1 (commit unknown)"
            );
        }
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&migration_chains()).unwrap(),
            serde_json::json!({"runner_retention":1,"harness_runner_cleanup":1,"high_water":1,"harness_head_backup":1,"harness_head_backup_scan":1,"harness_head_backup_receive":1,"harness_head_backup_spool":1,"harness_head_backup_admission":1,"harness_head_backup_policy":1,"harness_delete":1,"harness_ledger":5,"harness_open":1,"harness_runner":2,"harness_shim":1,"harness_ui":1,"harness_compaction":1,"runner_compaction":3,"runner_tags":1})
        );
        assert_eq!(
            provenance(None).wire_crate_version.as_deref(),
            Some(subc_protocol::SUBC_PROTOCOL_CRATE_VERSION)
        );
    }
}
