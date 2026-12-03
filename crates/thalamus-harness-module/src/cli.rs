use crate::Error;
use std::{ffi::OsString, path::PathBuf};
use subc_protocol::manifest::{
    build_provenance_from_source, BuildGitShaSource, GitTreeState, ManifestProvenance,
};

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Help,
    Version,
    MigrationChains,
    Run(PathBuf),
    /// `restore-install` and the arguments after it, which its own parser reads.
    RestoreInstall(Vec<OsString>),
    /// `session-rows` and the arguments after it, which its own parser reads.
    SessionRows(Vec<OsString>),
    /// `install-moved-view` and the arguments after it, which its own parser reads.
    InstallMovedView(Vec<OsString>),
    /// `install-moved-rows` and the arguments after it, which its own parser reads.
    InstallMovedRows(Vec<OsString>),
    /// `pi-head` and the arguments after it, which its own parser reads.
    PiHead(Vec<OsString>),
    /// `move-sessions` and the arguments after it, which its own parser reads.
    MoveSessions(Vec<OsString>),
    /// `launch-digests` and the arguments after it: the launch and plugin digests this
    /// build gives each held host of a module data folder, printed without launching.
    LaunchDigests(Vec<OsString>),
    /// Read-only placement decision from holder records and candidate configuration.
    StageCompatibility(Vec<OsString>),
    /// `restore-agents` and the arguments after it, which its own parser reads.
    RestoreAgents(Vec<OsString>),
    HarnessMove(Vec<OsString>),
    /// `reclaim-lines` and the arguments after it, which its own parser reads.
    ReclaimLines(Vec<OsString>),
}

pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Command, Error> {
    let mut args = args.into_iter().peekable();
    if args.peek().is_some_and(|arg| arg == "stage-compatibility") {
        args.next();
        return Ok(Command::StageCompatibility(args.collect()));
    }
    if args
        .peek()
        .is_some_and(|arg| arg == thalamus_high_water::restore_install::SUBCOMMAND)
    {
        args.next();
        return Ok(Command::RestoreInstall(args.collect()));
    }
    if args
        .peek()
        .is_some_and(|arg| arg == crate::session_rows::SUBCOMMAND)
    {
        args.next();
        return Ok(Command::SessionRows(args.collect()));
    }
    if args
        .peek()
        .is_some_and(|arg| arg == crate::moved_view::SUBCOMMAND)
    {
        args.next();
        return Ok(Command::InstallMovedView(args.collect()));
    }
    if args
        .peek()
        .is_some_and(|arg| arg == crate::moved_rows::SUBCOMMAND)
    {
        args.next();
        return Ok(Command::InstallMovedRows(args.collect()));
    }
    if args
        .peek()
        .is_some_and(|arg| arg == crate::holder::digest::SUBCOMMAND)
    {
        args.next();
        return Ok(Command::LaunchDigests(args.collect()));
    }
    if args
        .peek()
        .is_some_and(|arg| arg == crate::pi_hosted::SUBCOMMAND)
    {
        args.next();
        return Ok(Command::PiHead(args.collect()));
    }
    if args
        .peek()
        .is_some_and(|arg| arg == crate::move_sessions::SUBCOMMAND)
    {
        args.next();
        return Ok(Command::MoveSessions(args.collect()));
    }
    if args
        .peek()
        .is_some_and(|arg| arg == crate::agent_streams::command::SUBCOMMAND)
    {
        args.next();
        return Ok(Command::RestoreAgents(args.collect()));
    }
    if args
        .peek()
        .is_some_and(|arg| arg == crate::harness_move_command::SUBCOMMAND)
    {
        args.next();
        return Ok(Command::HarnessMove(args.collect()));
    }
    if args
        .peek()
        .is_some_and(|arg| arg == crate::reclaim_lines::SUBCOMMAND)
    {
        args.next();
        return Ok(Command::ReclaimLines(args.collect()));
    }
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
        if let Some(earlier) = command.replace(next) {
            // The daemon appends `--subc <file>` itself, so a module entry that also
            // lists it reaches here twice; name it so the entry can be fixed.
            return Err(match earlier {
                Command::Run(_) => "--subc given more than once".into(),
                _ => "choose exactly one command".into(),
            });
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

/// `{"<namespace>": <highest version>, ...}` for every chain in [`chain_versions`],
/// the form `probes/rollback_floor_check.py` reads.
pub fn migration_chains() -> String {
    let chains: serde_json::Map<String, serde_json::Value> = chain_versions()
        .into_iter()
        .map(|(namespace, version)| (namespace.to_string(), version.into()))
        .collect();
    serde_json::Value::Object(chains).to_string()
}

/// Each migration chain a start applies to `store.db`, with its highest version.
pub fn chain_versions() -> Vec<(&'static str, u32)> {
    crate::store_schema::CHAINS
        .iter()
        .map(|&(namespace, chain)| (namespace, chain.last().map_or(0, |m| m.version)))
        .collect()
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
        // The daemon appends `--subc` itself; a module entry that lists it too is named.
        assert_eq!(
            parse(["--subc", "x", "--subc", "x"].map(OsString::from))
                .unwrap_err()
                .to_string(),
            "--subc given more than once"
        );
        // The subcommand hands everything after it to its own closed parser.
        assert_eq!(
            parse(["restore-install", "copy.db", "--bad"].map(OsString::from)).unwrap(),
            Command::RestoreInstall(vec!["copy.db".into(), "--bad".into()])
        );
        assert!(parse(["--version", "restore-install"].map(OsString::from)).is_err());
        assert_eq!(
            parse(["pi-head", "list", "--data", "/d"].map(OsString::from)).unwrap(),
            Command::PiHead(vec!["list".into(), "--data".into(), "/d".into()])
        );
        assert_eq!(
            parse(["launch-digests", "--data", "/d"].map(OsString::from)).unwrap(),
            Command::LaunchDigests(vec!["--data".into(), "/d".into()])
        );
        assert!(parse(["--version", "pi-head"].map(OsString::from)).is_err());
        assert_eq!(
            parse(["move-sessions", "--dry-run"].map(OsString::from)).unwrap(),
            Command::MoveSessions(vec!["--dry-run".into()])
        );
        assert_eq!(
            parse(["restore-agents", "--dry-run"].map(OsString::from)).unwrap(),
            Command::RestoreAgents(vec!["--dry-run".into()])
        );
        assert_eq!(
            parse(["reclaim-lines", "--data", "/d", "--bad"].map(OsString::from)).unwrap(),
            Command::ReclaimLines(vec!["--data".into(), "/d".into(), "--bad".into()])
        );
        assert!(parse(["--version", "reclaim-lines"].map(OsString::from)).is_err());
        // There is one module mode: `--pi-heads`, which once started the module as
        // thalamus-pi, is refused as an unknown flag.
        assert!(parse(["--pi-heads", "--subc", "x"].map(OsString::from)).is_err());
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
            serde_json::Value::Object(
                [
                    ("thalamus", 1_u32),
                    ("thalamus_high_water", 1_u32),
                    ("thalamus_ledger", 1_u32),
                    ("thalamus_routing_admissions", 1_u32),
                    ("thalamus_agent_data", 1_u32),
                    ("thalamus_stream_discard", 1_u32),
                    ("thalamus_media_boundary", 1_u32),
                ]
                .into_iter()
                .map(|(name, version)| (name.to_owned(), serde_json::Value::from(version)))
                .collect()
            )
        );
        assert_eq!(
            provenance(None).wire_crate_version.as_deref(),
            Some(subc_protocol::SUBC_PROTOCOL_CRATE_VERSION)
        );
    }
}
