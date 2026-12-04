#![forbid(unsafe_code)]

use thalamus_harness_module::{
    cli::{parse, Command},
    wire, Error,
};

const HELP: &str = "ck-thalamus-harness --subc <connection-file> | --version | --migration-chains\n\
    ck-thalamus-harness restore-install <restored-db> [--into <dir>] [--from-backup | --rollback-snapshot]\n\
    ck-thalamus-harness session-rows --harness pi --file <journal> --session <id> [--head]\n\
    ck-thalamus-harness session-rows --rows <rows.jsonl>\n\
    Holder-backed session-rows forms are refused: offline commands cannot read the module's holder credentials.\n\
    ck-thalamus-harness install-moved-view --data <module data folder> --session <id> --from <file>\n\
    ck-thalamus-harness install-moved-rows --data <module data folder> --session <id> --from <rows.jsonl>\n\
    ck-thalamus-harness pi-head add --data <module data folder> --name <head> --session-file <file>\n\
    ck-thalamus-harness pi-head remove --data <module data folder> --name <head>\n\
    ck-thalamus-harness pi-head list --data <module data folder>\n\
    ck-thalamus-harness move-sessions --from <store> --to <store> --runner-from <module> --session <id>... [--harness <name>] [--dry-run]\n\
    ck-thalamus-harness launch-digests --data <module data folder>\n\
    ck-thalamus-harness stage-compatibility --holders <holder folder> --data <candidate configuration folder>\n\
    ck-thalamus-harness restore-agents --connection <connection-file> [--session <session-ref>]... [--dry-run]\n\
    ck-thalamus-harness harness-move translate --subc <connection-file> --session-ref <ref> --to claude-code|opencode2 --model <[provider/]id> [--session-name <name>] [--through-mid <mid>] [--dry-run]\n\
    ck-thalamus-harness harness-move abort --subc <connection-file> --session-ref <ref>\n\
    ck-thalamus-harness reclaim-lines --data <module data folder> [--dry-run]";

fn main() -> Result<(), Error> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let started = std::time::Instant::now();
    if let Some(code) = thalamus_harness_module::supervisor_entry() {
        std::process::exit(code);
    }
    if let Some(code) = thalamus_harness_module::holder::holder_entry() {
        std::process::exit(code);
    }
    // Parse the entire argument list before even creating the runtime: an unknown
    // flag must not consume the inherited nonce or touch the daemon's files.
    match parse(std::env::args_os().skip(1))? {
        Command::Version => println!("{}", thalamus_harness_module::cli::version()),
        Command::MigrationChains => {
            println!("{}", thalamus_harness_module::cli::migration_chains())
        }
        Command::Help => println!("{HELP}"),
        Command::RestoreInstall(args) => {
            std::process::exit(thalamus_harness_module::restore_install::run(args))
        }
        Command::SessionRows(args) => {
            std::process::exit(thalamus_harness_module::session_rows::run(args))
        }
        Command::InstallMovedView(args) => {
            std::process::exit(thalamus_harness_module::moved_view::run(args))
        }
        Command::InstallMovedRows(args) => {
            std::process::exit(thalamus_harness_module::moved_rows::run(args))
        }
        Command::PiHead(args) => std::process::exit(thalamus_harness_module::pi_hosted::run(args)),
        Command::MoveSessions(args) => {
            std::process::exit(thalamus_harness_module::move_sessions::run(args))
        }
        Command::LaunchDigests(args) => {
            std::process::exit(thalamus_harness_module::holder::digest::run(
                args,
                &thalamus_harness_module::user_path(),
            ))
        }
        Command::StageCompatibility(args) => std::process::exit(
            thalamus_harness_module::staging::run(args, &thalamus_harness_module::user_path()),
        ),
        Command::RestoreAgents(args) => {
            std::process::exit(thalamus_harness_module::agent_streams::command::run(args))
        }
        Command::HarnessMove(args) => {
            std::process::exit(thalamus_harness_module::harness_move_command::run(args))
        }
        Command::ReclaimLines(args) => {
            std::process::exit(thalamus_harness_module::reclaim_lines::run(args))
        }
        Command::Run(path) => {
            // Keep the writer alive until the frame loop and all shutdown work finish.
            let _log = thalamus_harness_module::logging::install();
            tracing::info!(target: "lifecycle", reason = "module_start", "harness module starting");
            let result = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?
                .block_on(wire::run_started(
                    path,
                    thalamus_harness_module::user_path(),
                    started.into(),
                ));
            if result.is_err() {
                tracing::error!(target: "lifecycle", reason = "module_run_failed", "harness module stopped");
            } else {
                tracing::info!(target: "lifecycle", reason = "module_stop", "harness module stopped");
            }
            result?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn move_sessions_help_lists_the_harness_option() {
        let form = super::HELP
            .lines()
            .find(|line| line.starts_with("ck-thalamus-harness move-sessions "))
            .expect("move-sessions help");
        assert!(form.contains("[--harness <name>]"), "{form}");
    }

    #[test]
    fn session_rows_help_lists_only_working_offline_forms() {
        let forms: Vec<_> = super::HELP
            .lines()
            .filter_map(|line| line.strip_prefix("ck-thalamus-harness session-rows "))
            .collect();
        assert_eq!(
            forms,
            [
                "--harness pi --file <journal> --session <id> [--head]",
                "--rows <rows.jsonl>",
            ]
        );
        assert!(
            super::HELP.contains("offline commands cannot read the module's holder credentials")
        );
    }
}
