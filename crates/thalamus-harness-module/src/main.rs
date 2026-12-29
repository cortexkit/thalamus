#![forbid(unsafe_code)]

use thalamus_harness_module::{
    cli::{
        output::{outln, write_all},
        parse, top_usage, Command,
    },
    wire, Error,
};

fn main() -> std::process::ExitCode {
    use std::process::Termination;

    #[cfg(target_os = "linux")]
    thalamus_harness_module::process_name::restore();
    let args = thalamus_harness_module::cli::arguments(std::env::args_os());
    if args.first().is_some_and(|arg| arg == "doctor") {
        return thalamus_harness_module::doctor::run(&args[1..]);
    }
    run(args.into_iter()).report()
}

fn run(args: impl Iterator<Item = std::ffi::OsString>) -> Result<(), Error> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let started = std::time::Instant::now();
    if let Some(code) = thalamus_harness_module::supervisor_entry() {
        std::process::exit(code);
    }
    if let Some(code) = thalamus_harness_module::holder_launch::holder_entry() {
        std::process::exit(code);
    }
    // Parse the entire argument list before even creating the runtime: an unknown
    // flag must not consume the inherited nonce or touch the daemon's files.
    match parse(args)? {
        Command::Version => outln!("{}", thalamus_harness_module::cli::version()),
        Command::MigrationChains => {
            write_all(format!("{}\n", thalamus_harness_module::cli::migration_chains()).as_bytes())?
        }
        Command::Manifest => write_all(
            format!("{}\n", thalamus_harness_module::cli::printed_manifest()?).as_bytes(),
        )?,
        Command::Causes => write_all(include_bytes!("../causes/thalamus-harness.json"))?,
        Command::Help => outln!("{}", top_usage()),
        Command::RestoreInstall(args) => {
            std::process::exit(thalamus_harness_module::restore_install::run(args))
        }
        Command::Restore(args) => {
            std::process::exit(thalamus_harness_module::restore_install::run_restore(args))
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
            std::process::exit(thalamus_harness_module::holder_launch::digest::run(
                args,
                &thalamus_harness_module::user_path(),
            ))
        }
        Command::ModelFacts(args) => {
            std::process::exit(thalamus_harness_module::model_facts::run(args))
        }
        Command::StageCompatibility(args) => std::process::exit(
            thalamus_harness_module::staging::run(args, &thalamus_harness_module::user_path()),
        ),
        Command::RestoreAgents(args) => {
            std::process::exit(thalamus_harness_module::agent_streams::command::run(args))
        }
        Command::RetentionApply(args) => {
            std::process::exit(thalamus_harness_module::retention_apply_command::run(args))
        }
        Command::HarnessMove(args) => {
            std::process::exit(thalamus_harness_module::harness_move_command::run(args))
        }
        Command::Harness(args) => {
            std::process::exit(thalamus_harness_module::harness_command::run(args))
        }
        Command::ReclaimLines(args) => {
            std::process::exit(thalamus_harness_module::reclaim_lines::run(args))
        }
        Command::RepairHiddenPiReplies(args) => {
            std::process::exit(thalamus_harness_module::repair_hidden_pi_replies::run(args))
        }
        Command::AntigravityPreToolUse(args) => {
            thalamus_harness_module::antigravity::hook::run(args)?
        }
        Command::Run(path) => {
            // Keep the writer alive until the frame loop and all shutdown work finish.
            let _log = thalamus_harness_module::logging::install();
            tracing::info!(target: "lifecycle", reason = "module_start", "harness module starting");
            let result = run_to_end(wire::run_started(
                path,
                thalamus_harness_module::user_path(),
                started.into(),
            ))?;
            if let Err(error) = &result {
                tracing::error!(target: "lifecycle", reason = "module_run_failed", %error, "harness module stopped");
            } else {
                tracing::info!(target: "lifecycle", reason = "module_stop", "harness module stopped");
            }
            result?;
        }
    }
    Ok(())
}

/// How long the stop waits for work on its own threads that nobody awaits any more. Everything
/// that has to be finished is awaited by the module's own stop, before this.
const LEFT_BEHIND: std::time::Duration = std::time::Duration::from_secs(2);

/// Run `work` to its end, and then end the runtime. Dropping a runtime waits for each thread
/// that still works, for as long as it takes. A look-up of a name on a computer without a
/// network can take half a minute, and the daemon would kill the process meanwhile.
fn run_to_end<T>(work: impl std::future::Future<Output = T>) -> std::io::Result<T> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let done = runtime.block_on(work);
    runtime.shutdown_timeout(LEFT_BEHIND);
    Ok(done)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_thread_that_goes_on_does_not_hold_up_the_end() {
        let (go_on, wait) = std::sync::mpsc::channel::<()>();
        let (end, ended) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let done = super::run_to_end(async move {
                let (started, starts) = tokio::sync::oneshot::channel();
                tokio::task::spawn_blocking(move || {
                    started.send(()).unwrap();
                    let _ = wait.recv();
                });
                starts.await.unwrap();
                7
            });
            end.send(done.unwrap()).unwrap();
        });
        let limit = super::LEFT_BEHIND + std::time::Duration::from_secs(20);
        assert_eq!(ended.recv_timeout(limit), Ok(7));
        drop(go_on);
    }

    #[test]
    fn move_sessions_help_lists_the_harness_option() {
        let help = super::top_usage();
        let form = help
            .lines()
            .find(|line| line.starts_with("ck-thalamus-harness move-sessions "))
            .expect("move-sessions help");
        assert!(form.contains("[--harness <name>]"), "{form}");
    }

    #[test]
    fn session_rows_help_lists_only_working_offline_forms() {
        let help = super::top_usage();
        let forms: Vec<_> = help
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
        assert!(help.contains("offline commands cannot read the module's holder credentials"));
    }
}
