//! Operator entry point for checking or repairing historical hidden Pi replies.

use crate::reclaim_lines::{open_leased, open_read_only, recorded_namespace};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::{ffi::OsString, io::Write, path::PathBuf};
use thalamus_harness_runner::runner::store::repair_hidden_pi_replies::{Repair, Report};

pub const SUBCOMMAND: &str = "repair-hidden-pi-replies";

struct Args {
    data: PathBuf,
    session: String,
    apply: bool,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let mut args = args.into_iter();
    let mut data = None;
    let mut session = None;
    let mut apply = false;
    while let Some(arg) = args.next() {
        let mut next = || {
            args.next()
                .filter(|v| !v.is_empty() && !v.to_string_lossy().starts_with("--"))
        };
        match arg.to_str() {
            Some("--data") if data.is_none() => {
                data = Some(next().ok_or("--data requires a value")?.into())
            }
            Some("--session") if session.is_none() => {
                session = Some(
                    next()
                        .and_then(|v| v.into_string().ok())
                        .ok_or("--session requires a session reference")?,
                );
            }
            Some("--apply") if !apply => apply = true,
            _ => {
                return Err(format!(
                    "unknown or repeated argument: {}",
                    arg.to_string_lossy()
                ))
            }
        }
    }
    Ok(Args {
        data: data.ok_or("--data is required")?,
        session: session.ok_or("--session is required")?,
        apply,
    })
}

pub fn run(args: Vec<OsString>) -> i32 {
    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            println!("{usage}");
            return 0;
        }
    }
    let args = match parse(args) {
        Ok(args) => args,
        Err(error) => {
            eprintln!(
                "{SUBCOMMAND}: {error}\n{}",
                crate::cli::try_help(SUBCOMMAND)
            );
            return 2;
        }
    };
    let mut out = std::io::stdout().lock();
    match repair(&args, &mut out) {
        Ok(()) => 0,
        Err(error) => {
            let _ = out.flush();
            eprintln!("{SUBCOMMAND}: {error}");
            1
        }
    }
}

fn repair(args: &Args, out: &mut dyn Write) -> Result<(), crate::Error> {
    let path = args.data.join("store.db");
    if !path.is_file() {
        return Err(format!("{} isn't a store file", path.display()).into());
    }
    let path = path.canonicalize()?;
    let namespace = recorded_namespace(&path)?;
    let adapters = crate::runner_assembly::adapters();
    if !args.apply {
        let descriptor = StorageDescriptor {
            module_id: crate::MODULE_ID.into(),
            storage_namespace: namespace,
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.display().to_string(),
            },
        };
        // Taking the same lease as the writer does not open SQLite for writing.
        let _lease =
            cortexkit_store::acquire_store_lease(&descriptor).map_err(|error| match error {
                cortexkit_store::StoreError::Lease(error) => {
                    format!("module_running: the module holds its store; stop it first ({error})")
                }
                other => crate::removals::describe(&other),
            })?;
        let conn = open_read_only(&path)?;
        let inspection = Repair::inspect(&conn, &args.session, adapters)?;
        print(out, "dry run", inspection.report())?;
        let report = inspection.report();
        if report.blocked.is_empty() && !report.ordinals.is_empty() {
            writeln!(
                out,
                "applying would raise the history version to {}",
                report.history_before.saturating_add(1)
            )?;
        }
        writeln!(out, "dry run: no index rows were changed")?;
        return Ok(());
    }
    let db = open_leased(&path, namespace)?;
    crate::preflight::recheck_store(&db)?;
    // The scan opens its own read transaction. The store's pooled read API
    // already starts a transaction, so use the leased connection directly.
    let inspection = db.with_conn(|conn| Repair::inspect(conn, &args.session, adapters))?;
    if !inspection.report().blocked.is_empty() {
        print(out, "refused", inspection.report())?;
        return Err("repair blocked; no index rows were changed".into());
    }
    let report = inspection.apply(db, &path, &args.session, adapters)?;
    print(out, "applied", &report)?;
    if !report.ordinals.is_empty() {
        writeln!(out, "served replies and window verified; quick_check: ok")?;
    }
    Ok(())
}

fn print(out: &mut dyn Write, mode: &str, report: &Report) -> std::io::Result<()> {
    writeln!(out, "{mode}: {} candidates at ordinals {:?}; {} already hidden; {} blocked; {} part rows; history version {} -> {}",
        report.ordinals.len(), report.ordinals, report.already_hidden, report.blocked.len(), report.part_rows,
        report.history_before, report.history_after)?;
    for (ordinal, reason) in &report.blocked {
        writeln!(out, "blocked ordinal {ordinal}: {reason}")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
