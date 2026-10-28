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
            "ck-thalamus-harness --subc <connection-file> | --version | --migration-chains\n\
             ck-thalamus-harness restore-install <restored-db> [--into <dir>]\n\
             ck-thalamus-harness export-moved-session certificate --db <opencode.db> --session <id> --cut <mid> --out <dir>\n\
             ck-thalamus-harness export-moved-session pages --db <applied opencode.db> --session <id> --cut <mid> --tag-checkpoint <n> --plan <plan.json> --model <provider/model> [--variant <v>] --window <tokens> [--output <tokens>] --project-root <dir> --store <harness store.db> --out <dir>"
        ),
        Command::ExportMovedSession(args) => {
            std::process::exit(thalamus_harness_module::moved_session::run(args))
        }
        Command::RestoreInstall(args) => {
            std::process::exit(thalamus_harness_module::restore_install::run(args))
        }
        Command::Run(path) => {
            // Keep the writer alive until the frame loop and all shutdown work finish.
            let _log = thalamus_harness_module::logging::install();
            tracing::info!(target: "lifecycle", reason = "module_start", "harness module starting");
            let result = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?
                .block_on(wire::run(path));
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
