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

/// Every migration chain a start applies to `store.db` with every feature configured,
/// with its highest version. Chains whose migrations are written inline where their
/// store opens are listed here by name and version.
///
/// `tests::a_full_start_records_exactly_the_reported_chains` opens a fresh store the
/// way a start does and fails when the store records a chain missing here, or a
/// different version, so an inline chain cannot be added or raised without this list.
pub fn chain_versions() -> Vec<(&'static str, u32)> {
    use thalamus_harness::ledger::llm_runner;
    vec![
        (crate::fact_events::NAMESPACE, crate::fact_events::VERSION),
        (
            crate::runner::send_events::NAMESPACE,
            crate::runner::send_events::VERSION,
        ),
        (HARNESS_LEDGER_NAMESPACE, MIGRATION_VERSION),
        (
            crate::bridge::shim::NAMESPACE,
            crate::bridge::shim::MIGRATION_VERSION,
        ),
        (llm_runner::NAMESPACE, llm_runner::VERSION),
        (llm_runner::WINDOW_NAMESPACE, llm_runner::WINDOW_VERSION),
        (
            crate::runner::store::output_refs::NAMESPACE,
            crate::runner::store::output_refs::VERSION,
        ),
        (
            crate::runner::store::output_refs::INDEX_NAMESPACE,
            crate::runner::store::output_refs::INDEX_VERSION,
        ),
        (
            crate::runner::store::call_identity::NAMESPACE,
            crate::runner::store::call_identity::VERSION,
        ),
        (
            crate::runner::store::call_times::NAMESPACE,
            crate::runner::store::call_times::VERSION,
        ),
        (
            crate::runner::store::display_rules::NAMESPACE,
            crate::runner::store::display_rules::VERSION,
        ),
        (
            crate::runner::store::media_backfill::NAMESPACE,
            last(crate::runner::store::media_backfill::MIGRATIONS),
        ),
        (
            crate::runner::store::session_parts::NAMESPACE,
            crate::runner::store::session_parts::VERSION,
        ),
        (
            crate::runner::store::tool_call_records::NAMESPACE,
            crate::runner::store::tool_call_records::VERSION,
        ),
        (
            crate::runner::store::tool_call_records::ROUTE_NAMESPACE,
            crate::runner::store::tool_call_records::ROUTE_VERSION,
        ),
        (
            crate::runner::store::handed_back_calls::NAMESPACE,
            crate::runner::store::handed_back_calls::VERSION,
        ),
        (
            crate::runner::store::deleted_calls::NAMESPACE,
            crate::runner::store::deleted_calls::VERSION,
        ),
        (
            crate::runner::store::provider_notice_keys::NAMESPACE,
            crate::runner::store::provider_notice_keys::VERSION,
        ),
        (
            crate::runner::store::stop_all_replies::NAMESPACE,
            crate::runner::store::stop_all_replies::VERSION,
        ),
        (
            crate::runner::store::request_answers::NAMESPACE,
            crate::runner::store::request_answers::VERSION,
        ),
        (
            crate::runner::store::run_request_facts::NAMESPACE,
            crate::runner::store::run_request_facts::VERSION,
        ),
        (
            crate::runner::store::step_refusals::NAMESPACE,
            crate::runner::store::step_refusals::VERSION,
        ),
        (
            crate::runner::store::report_acks::NAMESPACE,
            crate::runner::store::report_acks::VERSION,
        ),
        (
            crate::runner::store::deferred_interrupts::NAMESPACE,
            crate::runner::store::deferred_interrupts::VERSION,
        ),
        (
            crate::runner::store::restore_calls::NAMESPACE,
            crate::runner::store::restore_calls::VERSION,
        ),
        (
            crate::runner::store::forks::NAMESPACE,
            crate::runner::store::forks::VERSION,
        ),
        (
            crate::runner::store::scenario_copies::NAMESPACE,
            crate::runner::store::scenario_copies::VERSION,
        ),
        (
            crate::runner::store::payer_queue::NAMESPACE,
            crate::runner::store::payer_queue::VERSION,
        ),
        (
            crate::runner::store::signed_floor::NAMESPACE,
            crate::runner::store::signed_floor::VERSION,
        ),
        (
            crate::routing::outbox::NAMESPACE,
            crate::routing::outbox::VERSION,
        ),
        (
            crate::runner::store::EVENT_LINEAGE_NAMESPACE,
            crate::runner::store::EVENT_LINEAGE_VERSION,
        ),
        (
            crate::runner::store::tool_changes::NAMESPACE,
            crate::runner::store::tool_changes::VERSION,
        ),
        (
            crate::runner::store::tool_catalogs::NAMESPACE,
            crate::runner::store::tool_catalogs::VERSION,
        ),
        (
            crate::runner::store::ENTRY_INDEXES_NAMESPACE,
            crate::runner::store::ENTRY_INDEXES_VERSION,
        ),
        (
            crate::runner::store::HISTORY_REWRITE_NAMESPACE,
            crate::runner::store::HISTORY_REWRITE_VERSION,
        ),
        (
            thalamus_harness::ledger::DELIVERY_MESSAGE_NAMESPACE,
            last(thalamus_harness::ledger::DELIVERY_MESSAGE_MIGRATIONS),
        ),
        (
            thalamus_harness::ledger::DELIVERY_HANDED_NAMESPACE,
            last(thalamus_harness::ledger::DELIVERY_HANDED_MIGRATIONS),
        ),
        (
            thalamus_harness::ledger::DELIVERY_LANDED_TEXT_NAMESPACE,
            last(thalamus_harness::ledger::DELIVERY_LANDED_TEXT_MIGRATIONS),
        ),
        (
            thalamus_harness::ledger::LATE_RESULTS_NAMESPACE,
            last(thalamus_harness::ledger::LATE_RESULTS_MIGRATIONS),
        ),
        (
            crate::runner::store::uploads::NAMESPACE,
            crate::runner::store::uploads::VERSION,
        ),
        (
            crate::runner::store::session_usage::NAMESPACE,
            crate::runner::store::session_usage::VERSION,
        ),
        (
            crate::runner::store::model_digest::NAMESPACE,
            crate::runner::store::model_digest::VERSION,
        ),
        (
            crate::runner::store::message_numbers::NAMESPACE,
            crate::runner::store::message_numbers::VERSION,
        ),
        (
            crate::runner::store::number_fill::NAMESPACE,
            crate::runner::store::number_fill::VERSION,
        ),
        (
            crate::runner::store::number_unknown::NAMESPACE,
            crate::runner::store::number_unknown::VERSION,
        ),
        (
            crate::runner::store::media::INDEX_NAMESPACE,
            crate::runner::store::media::INDEX_VERSION,
        ),
        (
            crate::runner::store::user_commands::NAMESPACE,
            last(crate::runner::store::user_commands::MIGRATIONS),
        ),
        (
            thalamus_high_water::NAMESPACE,
            last(thalamus_high_water::MIGRATIONS),
        ),
        (
            crate::neutral::store::NAMESPACE,
            last(crate::neutral::store::MIGRATIONS),
        ),
        (
            crate::neutral::store::FLOOR_NAMESPACE,
            last(crate::neutral::store::FLOOR_MIGRATIONS),
        ),
        (
            crate::neutral::store::NUMBERS_NAMESPACE,
            last(crate::neutral::store::NUMBERS_MIGRATIONS),
        ),
        (
            crate::neutral::store::OMISSIONS_NAMESPACE,
            last(crate::neutral::store::OMISSIONS_MIGRATIONS),
        ),
        (
            crate::neutral::store::REPLY_VIEW_NAMESPACE,
            last(crate::neutral::store::REPLY_VIEW_MIGRATIONS),
        ),
        (
            crate::neutral::store::PROGRESS_NAMESPACE,
            last(crate::neutral::store::PROGRESS_MIGRATIONS),
        ),
        (
            crate::neutral::store::STATEMENT_SEQ_NAMESPACE,
            last(crate::neutral::store::STATEMENT_SEQ_MIGRATIONS),
        ),
        (
            crate::session_events::store::NAMESPACE,
            last(crate::session_events::store::MIGRATIONS),
        ),
        (
            crate::agent_streams::cursor::NAMESPACE,
            last(crate::agent_streams::cursor::MIGRATIONS),
        ),
        // Written inline where their stores open.
        ("runner_retention", 1),
        ("harness_runner_cleanup", 1),
    ]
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
                    ("harness_delivery_handed", 1_u32),
                    ("harness_delivery_landed_text", 1_u32),
                    ("harness_delivery_message", 1_u32),
                    ("harness_events", 1_u32),
                    ("harness_fact_events", 1_u32),
                    ("harness_late_results", 1_u32),
                    ("harness_ledger", 5_u32),
                    ("harness_runner", 8_u32),
                    ("harness_runner_cleanup", 1_u32),
                    ("harness_shim", 1_u32),
                    ("high_water", 1_u32),
                    ("runner_agent_streams", 1_u32),
                    ("runner_call_identity", 1_u32),
                    ("runner_call_times", 1_u32),
                    ("runner_compaction_progress", 1_u32),
                    ("runner_compaction_session", 1_u32),
                    ("runner_deferred_interrupts", 1_u32),
                    ("runner_deleted_calls", 1_u32),
                    ("runner_display_rules", 1_u32),
                    ("runner_entry_indexes", 1_u32),
                    ("runner_event_lineage", 1_u32),
                    ("runner_forks", 1_u32),
                    ("runner_history_floor", 1_u32),
                    ("runner_history_rewrite", 1_u32),
                    ("runner_media", 1_u32),
                    ("runner_media_backfill", 1_u32),
                    ("runner_message_numbers", 1_u32),
                    ("runner_model_digest", 1_u32),
                    ("runner_number_fill", 1_u32),
                    ("runner_number_unknown", 1_u32),
                    ("runner_output_ref_index", 1_u32),
                    ("runner_output_refs", 1_u32),
                    ("runner_part_numbers", 1_u32),
                    ("runner_part_omissions", 1_u32),
                    ("runner_payer_queue", 1_u32),
                    ("runner_provider_notice_keys", 1_u32),
                    ("runner_reply_view", 1_u32),
                    ("runner_request_answers", 1_u32),
                    ("runner_run_request_facts", 1_u32),
                    ("runner_step_refusals", 1_u32),
                    ("runner_tool_changes", 1_u32),
                    ("runner_tool_catalogs", 1_u32),
                    ("runner_report_acks", 1_u32),
                    ("runner_restore_calls", 1_u32),
                    ("runner_retention", 1_u32),
                    ("runner_routing_outbox", 1_u32),
                    ("runner_scenario_copies", 1_u32),
                    ("runner_send_events", 1_u32),
                    ("runner_session_parts", 1_u32),
                    ("runner_session_usage", 1_u32),
                    ("runner_signed_floor", 1_u32),
                    ("runner_statement_seq", 1_u32),
                    ("runner_stop_all", 1_u32),
                    ("runner_tool_call_routes", 1_u32),
                    ("runner_tool_calls", 1_u32),
                    ("runner_uploads", 1_u32),
                    ("runner_user_commands", 1_u32),
                    ("runner_window", 3_u32),
                    ("runner_yielded_calls", 1_u32),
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
