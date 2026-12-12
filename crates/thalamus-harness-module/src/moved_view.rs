//! The first view of a session moved onto this runner from another host.
//!
//! A compaction provider moves a session's history in offline (Magic Context's
//! `move-in`) and answers with the session's first view and a tag floor:
//! `{"view": <View>, "tag_checkpoint": N}`. The session's first model
//! request must already render with that view, or it would send the whole moved history
//! to the model. So `ck-thalamus-harness install-moved-view --data <module data folder>
//! --session <id> --from <file>` puts the answer in the module's `moved-views` folder,
//! and the runner installs it before the session's next step: checked as
//! `session.apply_view` checks a view, then applied (`Runner::install_moved_view`). It
//! works whether the module is running or stopped, and writes nothing but that file.

use std::ffi::OsString;
use std::path::PathBuf;

pub const SUBCOMMAND: &str = "install-moved-view";

#[cfg(test)]
pub(crate) use thalamus_harness_runner::moved_view::put_with;
pub(crate) use thalamus_harness_runner::moved_view::{check, put};
pub use thalamus_harness_runner::moved_view::{folder, remove, waiting, Waiting};

#[derive(Debug, PartialEq, Eq)]
struct Args {
    data: PathBuf,
    session: String,
    from: PathBuf,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let try_here = || crate::cli::try_help(SUBCOMMAND);
    let (mut data, mut session, mut from) = (None, None, None);
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let mut value = |name: &str| {
            args.next()
                .filter(|v| !v.is_empty())
                .ok_or(format!("{name} requires a value\n{}", try_here()))
        };
        match arg.to_str() {
            Some("--data") if data.is_none() => data = Some(PathBuf::from(value("--data")?)),
            Some("--session") if session.is_none() => {
                session = Some(
                    value("--session")?
                        .into_string()
                        .map_err(|_| format!("--session must be text\n{}", try_here()))?,
                )
            }
            Some("--from") if from.is_none() => from = Some(PathBuf::from(value("--from")?)),
            _ => {
                return Err(format!(
                    "unknown argument: {}\n{}",
                    arg.to_string_lossy(),
                    try_here()
                ))
            }
        }
    }
    Ok(Args {
        data: data.ok_or(format!(
            "--data <module data folder> is required\n{}",
            try_here()
        ))?,
        session: session.ok_or(format!("--session <id> is required\n{}", try_here()))?,
        from: from.ok_or(format!("--from <file> is required\n{}", try_here()))?,
    })
}

/// Run the subcommand; answers the process exit code.
pub fn run(args: Vec<OsString>) -> i32 {
    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            println!("{usage}");
            return 0;
        }
    }
    let result = parse(args).and_then(|args| {
        let bytes = std::fs::read(&args.from)
            .map_err(|error| format!("reading {}: {error}", args.from.display()))?;
        let waiting = check(&bytes)?;
        let path = put(&folder(&args.data), &args.session, &bytes)?;
        Ok((path, waiting))
    });
    match result {
        Ok((path, waiting)) => {
            println!(
                "{} waits in {}; it is installed before the session's next step",
                serde_json::json!({"version": waiting.view.version, "tag_checkpoint": waiting.tag_checkpoint}),
                path.display()
            );
            0
        }
        Err(error) => {
            eprintln!("install-moved-view: {error}");
            2
        }
    }
}

#[cfg(test)]
mod tests;
