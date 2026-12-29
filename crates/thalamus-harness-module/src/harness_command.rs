//! `ck harness`: show, install and remove the agent programs chats run on, from a terminal.
//! It asks the running module, which does the work (`crate::harness_ops`), so an install
//! goes on when this command ends.

mod confirmation;
mod flow;
mod pi;
mod texts;
mod versions;

use std::{
    ffi::OsString,
    io::{self, IsTerminal},
    path::PathBuf,
    time::Duration,
};

use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};
use subc_transport::connection_file;

use crate::harness_ops::STATUS;
use flow::Screen;

pub const SUBCOMMAND: &str = "harness";

/// `ck` runs `ck harness` only when the program answers this argument with one line, which
/// `ck --help` shows, within two seconds.
const HANDSHAKE: &str = "--ck-domain";
const HEADLINE: &str = "agent programs that chats run on: status, install, remove";

/// Reading the state may start each program once to ask its version.
const STATUS_TIMEOUT: Duration = Duration::from_secs(60);
/// Longer than a person is given to confirm that it's them.
const CONFIRMED_TIMEOUT: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, PartialEq, Eq)]
enum Action {
    Status,
    Install(&'static str),
    Remove(&'static str),
}

#[derive(Debug, PartialEq, Eq)]
struct Args {
    action: Action,
    json: bool,
    connection: Option<PathBuf>,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let mut args = args.into_iter();
    let action = args.next();
    let action = action.as_ref().map(|action| action.to_string_lossy());
    let mut harness = None;
    let (mut json, mut connection) = (false, None);
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--json") if !json => json = true,
            Some("--subc") if connection.is_none() => {
                let path = args
                    .next()
                    .filter(|path| !path.is_empty() && !path.to_string_lossy().starts_with('-'))
                    .ok_or("--subc needs the path of a connection file.")?;
                connection = Some(PathBuf::from(path));
            }
            Some(name) if !name.starts_with('-') && harness.is_none() => {
                harness = Some(match name {
                    "claude-code" => "claude-code",
                    "antigravity" => "antigravity",
                    "opencode" => "opencode",
                    pi::PI => pi::PI,
                    other => {
                        return Err(format!(
                        "CortexKit knows claude-code, antigravity, opencode and pi, not {other}."
                    ))
                    }
                });
            }
            _ => {
                return Err(format!(
                    "\"{}\" doesn't belong here, or is there twice.",
                    arg.to_string_lossy()
                ))
            }
        }
    }
    let action = match (action.as_deref(), harness) {
        (Some("status"), None) => Action::Status,
        (Some("status"), Some(_)) => {
            return Err("`status` shows every program, so it takes no name.".into())
        }
        (Some("install"), Some(harness)) => Action::Install(harness),
        (Some("remove"), Some(harness)) => Action::Remove(harness),
        (Some("install" | "remove"), None) => {
            return Err("Say which program: claude-code, antigravity, opencode or pi.".into())
        }
        (Some(other), _) => {
            return Err(format!(
                "\"{other}\" isn't known. Use status, install or remove."
            ))
        }
        (None, _) => return Err("Say what to do: status, install or remove.".into()),
    };
    Ok(Args {
        action,
        json,
        connection,
    })
}

/// Why a request got no result.
enum Failed {
    /// The module answered with a refusal.
    Refused(ErrorBody),
    /// The request never came to the module.
    NotReached,
    /// It isn't known what became of the request, or its answer can't be read.
    Lost,
}

/// The running module, as this command sees it.
#[async_trait::async_trait]
trait Service: Send + Sync {
    /// Send one request and answer the whole reply. It is never sent a second time once the
    /// module may have it: an install asks the person to confirm.
    async fn call(&self, method: &str, params: Value) -> Result<Value, Failed>;
}

struct Module(SubcConsumer);

#[async_trait::async_trait]
impl Service for Module {
    async fn call(&self, method: &str, params: Value) -> Result<Value, Failed> {
        let body = json!({"method": method, "params": params});
        let timeout = if method == STATUS {
            STATUS_TIMEOUT
        } else {
            CONFIRMED_TIMEOUT
        };
        let reply = self
            .0
            .call(
                RouteTarget::ManagementSurface {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new(SUBCOMMAND, ""),
                serde_json::to_vec(&body).expect("a request encodes"),
                CallOptions {
                    timeout,
                    ..CallOptions::default()
                },
            )
            .await;
        match reply {
            Ok(reply) => serde_json::from_slice(&reply).map_err(|_| Failed::Lost),
            Err(CallError::Module(body)) => Err(Failed::Refused(body)),
            Err(error @ CallError::NotSent(_)) if error.never_forwarded() == Some(false) => {
                Err(Failed::Lost)
            }
            Err(CallError::OutcomeUnknown(_)) => Err(Failed::Lost),
            Err(_) => Err(Failed::NotReached),
        }
    }
}

/// Under the second name, the usage says what a person typed: `ck harness …`.
fn spoken(usage: &str) -> String {
    let second = std::env::args_os()
        .next()
        .is_some_and(|program| crate::cli::is_harness_program(&program));
    if second {
        usage.replace("ck-thalamus-harness harness", "ck harness")
    } else {
        usage.to_owned()
    }
}

fn help(args: &[OsString]) -> Option<String> {
    if !crate::cli::contains_help(args) {
        return None;
    }
    args.first()
        .and_then(|first| crate::cli::subcommand_usage(SUBCOMMAND, first.to_str()?))
        .or_else(|| crate::cli::command_usage(SUBCOMMAND))
}

fn handshake(args: &[OsString]) -> Option<&'static str> {
    matches!(args, [only] if only == HANDSHAKE).then_some(HEADLINE)
}

/// Run the command and answer its exit code: 0 when it did what was asked, 1 when it
/// didn't, 2 for wrong arguments.
pub fn run(args: Vec<OsString>) -> i32 {
    use cortexkit_cli_output::{errln, outln, write_all, Report};

    if let Some(headline) = handshake(&args) {
        return match write_all(format!("{headline}\n").as_bytes()) {
            Ok(()) => 0,
            Err(error) => {
                errln!("{SUBCOMMAND}: couldn't write the command identity: {error}");
                1
            }
        };
    }
    if let Some(usage) = help(&args) {
        outln!("{}", spoken(&usage));
        return 0;
    }
    let args = match parse(args) {
        Ok(args) => args,
        Err(error) => {
            errln!("{error}\n{}", spoken(&crate::cli::try_help(SUBCOMMAND)));
            return 2;
        }
    };
    let (mut stdout, mut err) = (io::stdout(), io::stderr());
    let terminal = stdout.is_terminal();
    let mut report;
    let out: &mut dyn io::Write = if args.json {
        &mut stdout
    } else {
        report = Report::new(stdout);
        &mut report
    };
    let mut screen = Screen {
        terminal,
        out,
        err: &mut err,
        json: args.json,
        output_error: None,
        unattended: !io::stdin().is_terminal(),
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            screen.problem(&format!("This command couldn't start: {error}"));
            return 1;
        }
    };
    let status = runtime.block_on(async {
        let named = args.connection.as_deref();
        let Ok(found) = connection_file::discover_reachable(named) else {
            return flow::no_service(named, &mut screen);
        };
        let consumer =
            SubcConsumer::connect(&found.discovered.path, ConsumerOptions::default()).await;
        let Ok(consumer) = consumer else {
            return flow::no_service(named, &mut screen);
        };
        let module = Module(consumer);
        match args.action {
            Action::Status => flow::status(&module, &mut screen).await,
            Action::Install(harness) => {
                flow::install(&module, harness, &mut screen, interrupt).await
            }
            Action::Remove(harness) => flow::remove(&module, harness, &mut screen).await,
        }
    });
    screen.output_status(status)
}

/// Ends when the person presses Ctrl-C.
async fn interrupt() {
    if tokio::signal::ctrl_c().await.is_err() {
        // Without a handler Ctrl-C ends the program at once, only without a last line.
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests;
