//! A step of a restore that the service runs (`--run <id>`).
//!
//! The person confirmed the whole run once, in the service. So this program asks the service
//! instead of the person, and the service's record says whether it may act now, on which
//! folders, and where the module's data lies. There is no way around a no: a run that isn't
//! confirmed, another module's step and a service that gives no answer all refuse.

use super::command::Asked;
use super::{placing, Module, Refusal};
use cortexkit_restore::answer::HereNow;
use cortexkit_restore::folder::restore_json_sha256;
use cortexkit_restore::plan::Plan;
use cortexkit_restore::run::{Phase, RestoreRunReply, Step};
use std::path::{Path, PathBuf};

/// What the service's step says about the files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Allowed {
    /// The module's data folder, when the service names its storage.
    pub data: Option<PathBuf>,
    /// The folder for the files that are replaced.
    pub undo: Option<PathBuf>,
    /// The person confirmed that a store here that can't be read is put aside.
    pub unreadable_confirmed: bool,
}

/// Ask about `run` and compare the open step with what this call was asked to do.
pub(super) fn allowed(module: &Module<'_>, run: &str, asked: &Asked) -> Result<Allowed, Refusal> {
    let ask = module
        .ask_run
        .ok_or_else(|| Refusal::RunUnknown("this program can't ask the service".into()))?;
    let reply = ask(run).map_err(Refusal::RunUnknown)?;
    let reply = RestoreRunReply::from_value(reply).map_err(unknown)?;
    let (plan, step) = reply
        .verify_step_for(run, module.module_id)
        .map_err(unknown)?;
    let phase = match asked {
        Asked::Here => Phase::Here,
        Asked::TakeOver { check: true, .. } => Phase::Check,
        Asked::TakeOver { check: false, .. } => Phase::Place,
        Asked::Undo(_) => Phase::Undo,
    };
    if step.phase != phase {
        return Err(Refusal::RunUnknown(format!(
            "the run's step is {}, not {}",
            step.phase.as_str(),
            phase.as_str()
        )));
    }
    match asked {
        Asked::Here => {}
        Asked::TakeOver { folder, .. } => {
            same_folder("backup", folder, step.folder.as_deref())?;
            let found = restore_json_sha256(folder).map_err(unknown)?;
            if step.document_sha256.as_deref() != Some(found.as_str()) {
                return Err(Refusal::RunUnknown(format!(
                    "{} doesn't hold the document that the run was given",
                    folder.display()
                )));
            }
            if step.undo.is_none() {
                return Err(Refusal::RunUnknown("the step names no undo folder".into()));
            }
            same_source(folder, plan)?;
        }
        Asked::Undo(folder) => same_folder("undo", folder, step.undo.as_deref())?,
    }
    Ok(Allowed {
        data: data_folder(step)?,
        undo: step.undo.clone(),
        unreadable_confirmed: plan
            .may_delete(module.module_id, &[HereNow::unreadable_store()])
            .is_ok(),
    })
}

/// The part of `restore.json` that says which computer the backup is from.
#[derive(serde::Deserialize)]
struct Source {
    #[serde(default)]
    this_computer: bool,
    #[serde(default)]
    computer: Option<SourceComputer>,
}

#[derive(serde::Deserialize)]
struct SourceComputer {
    #[serde(default)]
    machine_id: Option<String>,
}

/// The backup in `folder` is from the computer that the person confirmed. This computer's own
/// backup names it, while the plan has a lost computer only if the account lists this one
/// twice, so the ids are compared only for a backup from another computer. A backup that
/// doesn't know its computer goes with a plan that names none.
fn same_source(folder: &Path, plan: &Plan) -> Result<(), Refusal> {
    let unreadable =
        |why: String| Refusal::BackupDescriptionUnreadable(format!("{}: {why}", folder.display()));
    let bytes = std::fs::read(folder.join("restore.json"))
        .map_err(|error| unreadable(format!("restore.json: {error}")))?;
    let source: Source = serde_json::from_slice(&bytes)
        .map_err(|error| unreadable(format!("restore.json: {error}")))?;
    if source.this_computer != plan.this_computer {
        return Err(unreadable(
            "the backup and the confirmed plan don't agree whether it is this computer's".into(),
        ));
    }
    let from = source.computer.and_then(|computer| computer.machine_id);
    let lost = plan.lost.as_ref().map(|lost| &lost.machine_id);
    if !plan.this_computer && from.as_ref() != lost {
        return Err(unreadable(
            "the backup is from another computer than the confirmed plan says".into(),
        ));
    }
    Ok(())
}

fn unknown(error: impl std::fmt::Display) -> Refusal {
    Refusal::RunUnknown(error.to_string())
}

fn same_folder(what: &str, asked: &Path, step: Option<&Path>) -> Result<(), Refusal> {
    if step.is_some_and(|step| placing::same_path(step, asked)) {
        return Ok(());
    }
    Err(Refusal::RunUnknown(format!(
        "the run's {what} folder is {}, not {}",
        step.map_or("not named".into(), |step| step.display().to_string()),
        asked.display()
    )))
}

/// The folder of the store that the service gives the module at its registration. Without a
/// registration the module goes by its usual folder.
fn data_folder(step: &Step) -> Result<Option<PathBuf>, Refusal> {
    let Some(storage) = &step.storage else {
        return Ok(None);
    };
    let store = storage.pointer("/backend/path").and_then(|p| p.as_str());
    match store.map(Path::new).filter(|store| store.is_absolute()) {
        Some(store) => Ok(store.parent().map(Path::to_owned)),
        None => Err(Refusal::RunUnknown(
            "the step's storage names no store file".into(),
        )),
    }
}
