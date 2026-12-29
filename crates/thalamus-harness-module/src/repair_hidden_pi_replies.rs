//! Operator entry point for checking or repairing historical hidden Pi replies.

use crate::reclaim_lines::{open_leased, open_read_only, recorded_namespace};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{ffi::OsString, io::Write, path::PathBuf, time::Duration};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_harness_runner::runner::{
    store::repair_hidden_pi_replies::{validate_ordinals, Repair, Report},
    Refusal,
};

pub const SUBCOMMAND: &str = "repair-hidden-pi-replies";
pub(crate) const OPERATION: &str = "operator.repair_hidden_pi_replies";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub session_ref: String,
    pub ordinals: Vec<u64>,
    #[serde(default)]
    pub apply: bool,
}

pub(crate) fn is_request(body: &[u8]) -> bool {
    #[derive(Deserialize)]
    struct Method<'a> {
        #[serde(borrow)]
        method: Option<&'a str>,
    }
    serde_json::from_slice::<Method<'_>>(body)
        .ok()
        .and_then(|body| body.method)
        == Some(OPERATION)
}

pub(crate) fn decode(body: &[u8]) -> Result<Request, Refusal> {
    #[derive(Deserialize)]
    struct Call {
        params: Request,
    }
    let request = serde_json::from_slice::<Call>(body)
        .map_err(|error| Refusal::new("invalid_params", &error.to_string(), None))?
        .params;
    if request.session_ref.trim().is_empty() {
        return Err(Refusal::invalid("session_ref"));
    }
    validate_ordinals(&request.ordinals)?;
    Ok(request)
}

struct Args {
    data: PathBuf,
    session: String,
    apply: bool,
}

enum Command {
    Offline(Args),
    Online {
        connection: PathBuf,
        request: Request,
    },
}

fn parse(args: Vec<OsString>) -> Result<Command, String> {
    let mut args = args.into_iter();
    let (mut data, mut connection) = (None, None);
    let mut session = None;
    let mut ordinals = Vec::new();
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
            Some("--connection") if connection.is_none() => {
                connection = Some(next().ok_or("--connection requires a value")?.into())
            }
            Some("--ordinal") => ordinals.push(
                next()
                    .and_then(|v| v.into_string().ok()?.parse().ok())
                    .ok_or("--ordinal requires a positive integer")?,
            ),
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
    let session = session.ok_or("--session is required")?;
    match (data, connection) {
        (Some(_), Some(_)) => Err("use only one of --data and --connection".into()),
        (Some(data), None) if ordinals.is_empty() => Ok(Command::Offline(Args {
            data,
            session,
            apply,
        })),
        (Some(_), None) => Err("--ordinal requires --connection".into()),
        (None, Some(connection)) => {
            validate_ordinals(&ordinals)
                .map_err(|_| "supply 1–256 distinct, positive --ordinal values")?;
            Ok(Command::Online {
                connection,
                request: Request {
                    session_ref: session,
                    ordinals,
                    apply,
                },
            })
        }
        (None, None) => Err("either --data or --connection is required".into()),
    }
}

pub fn run(args: Vec<OsString>) -> i32 {
    use cortexkit_cli_output::{errln, outln};

    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            outln!("{usage}");
            return 0;
        }
    }
    let command = match parse(args) {
        Ok(args) => args,
        Err(error) => {
            errln!(
                "{SUBCOMMAND}: {error}\n{}",
                crate::cli::try_help(SUBCOMMAND)
            );
            return 2;
        }
    };
    let mut out = std::io::stdout().lock();
    let args = match command {
        Command::Offline(args) => args,
        Command::Online {
            connection,
            request,
        } => {
            return match call_online(connection, request, &mut out) {
                Ok(status) => status,
                Err(error) => {
                    errln!("{SUBCOMMAND}: {error}");
                    2
                }
            };
        }
    };
    match repair(&args, &mut out) {
        Ok(()) => 0,
        Err(error) => {
            let _ = out.flush();
            errln!("{SUBCOMMAND}: {error}");
            1
        }
    }
}

fn call_online(
    connection: PathBuf,
    request: Request,
    out: &mut dyn Write,
) -> Result<i32, crate::Error> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let reply = runtime.block_on(async {
        let consumer = SubcConsumer::connect(&connection, ConsumerOptions::default()).await?;
        let body = serde_json::to_vec(&json!({"method": OPERATION, "params": request}))?;
        Ok::<_, crate::Error>(
            consumer
                .call(
                    RouteTarget::ManagementSurface {
                        module_id: crate::MODULE_ID.into(),
                    },
                    BindIdentity::new(SUBCOMMAND, ""),
                    body,
                    CallOptions {
                        timeout: Duration::from_secs(300),
                        ..CallOptions::default()
                    },
                )
                .await,
        )
    })?;
    let (body, status) = match reply {
        Ok(body) => (body, 0),
        Err(CallError::Module(body)) => (serde_json::to_vec(&body)?, 1),
        Err(error) => return Err(error.into()),
    };
    let written = (|| {
        out.write_all(&body)?;
        if !body.ends_with(b"\n") {
            out.write_all(b"\n")?;
        }
        out.flush()
    })();
    if let Err(error) = written {
        if status == 0 {
            return Err(
                format!("the request completed, but couldn't write its reply: {error}").into(),
            );
        }
        cortexkit_cli_output::errln!("{SUBCOMMAND}: the module refused the request and its reply couldn't be written: {error}");
    }
    Ok(status)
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
        report.ordinals.len(), report.ordinals, report.already_hidden.len(), report.blocked.len(), report.part_rows,
        report.history_before, report.history_after)?;
    for (ordinal, reason) in &report.blocked {
        writeln!(out, "blocked ordinal {ordinal}: {reason}")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
