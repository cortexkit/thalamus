#![forbid(unsafe_code)]

use thalamus_harness_module::{
    cli::{parse, Command},
    wire, Error,
};

fn main() -> Result<(), Error> {
    if let Some(code) = thalamus_harness_module::supervisor_entry() {
        std::process::exit(code);
    }
    // Parse the entire argument list before even creating the runtime: an unknown
    // flag must not consume the inherited nonce or touch the daemon's files.
    match parse(std::env::args_os().skip(1))? {
        Command::Version => println!("{}", thalamus_harness_module::cli::version()),
        Command::MigrationChains => {
            println!("{}", thalamus_harness_module::cli::migration_chains())
        }
        Command::Help => println!(
            "ck-thalamus-harness [--pi-heads] --subc <connection-file> | --version | --migration-chains\n\
             ck-thalamus-harness restore-install <restored-db> [--into <dir>]\n\
             ck-thalamus-harness session-rows --attach <attach-file> --session <id> [--head]\n\
             ck-thalamus-harness session-rows --harness pi --file <journal> --session <id> [--head]\n\
             ck-thalamus-harness install-moved-view --data <module data folder> --session <id> --from <file>\n\
             ck-thalamus-harness pi-head add --data <thalamus-pi folder> --name <head> --session-file <file>\n\
             ck-thalamus-harness pi-head remove --data <thalamus-pi folder> --name <head>\n\
             ck-thalamus-harness pi-head list --data <thalamus-pi folder>"
        ),
        Command::RestoreInstall(args) => {
            std::process::exit(thalamus_harness_module::restore_install::run(args))
        }
        Command::SessionRows(args) => {
            std::process::exit(thalamus_harness_module::session_rows::run(args))
        }
        Command::InstallMovedView(args) => {
            std::process::exit(thalamus_harness_module::moved_view::run(args))
        }
        Command::PiHead(args) => std::process::exit(thalamus_harness_module::pi_hosted::run(args)),
        command @ (Command::Run(_) | Command::RunPiHeads(_)) => {
            let (mode, path) = match command {
                Command::Run(path) => (thalamus_harness_module::config::ModuleMode::OpenCode, path),
                Command::RunPiHeads(path) => (thalamus_harness_module::config::ModuleMode::PiHeads, path),
                _ => unreachable!(),
            };
            // Keep the writer alive until the frame loop and all shutdown work finish.
            let _log = mode.install_logging();
            tracing::info!(target: "lifecycle", reason = "module_start", "harness module starting");
            let result = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?
                .block_on(wire::run_mode(path, mode));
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
