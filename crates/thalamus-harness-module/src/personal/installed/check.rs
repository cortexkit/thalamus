use super::discovery::{invalid_request, Env};
use crate::{
    personal::profiles::{App, Profile},
    runner::Refusal,
};
use cortexkit_store::SqliteStore;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Mutex,
};
use tokio::sync::watch;

mod process;
#[cfg(test)]
mod tests;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    profile_id: String,
    #[serde(default)]
    env: Env,
}

#[derive(Default)]
pub(in super::super) struct Checks(Mutex<BTreeMap<String, Pending>>);

struct Pending {
    profile: Profile,
    folder: PathBuf,
    progress: watch::Sender<Progress>,
}

#[derive(Clone, Debug, Default)]
enum Progress {
    #[default]
    Starting,
    Attached,
    /// No tools came, because these providers know no apps of a person's own yet.
    TooOld(Vec<String>),
    Finished(Option<String>),
}

pub(in super::super) struct Check {
    profile: Profile,
    version: String,
    progress: watch::Sender<Progress>,
}

fn failure(app: App, reason: &str, old: Option<&str>) -> Value {
    let app = app.name();
    let message = match reason {
        "app_missing" => format!("CortexKit could not find {app}."),
        "not_loaded" => format!("{app} did not load the CortexKit plugin."),
        "beside_old_plugin" => format!(
            "Remove {} from your {app} settings and try again.",
            old.unwrap_or("the old plugin")
        ),
        "no_tools" => format!("The CortexKit plugin in {app} could not fetch any tools."),
        "too_old" => format!(
            "Your version of {} is too old for your own {app}. Update CortexKit and try again.",
            old.unwrap_or("CortexKit")
        ),
        "app_failed" => format!("{app} could not start for the check."),
        _ => format!("{app} did not finish starting in time."),
    };
    json!({"ok": false, "reason": reason, "message": message})
}

impl Checks {
    pub(in super::super) async fn run(
        &self,
        db: &SqliteStore,
        data: &Path,
        params: Value,
    ) -> Result<Value, Refusal> {
        let input: Input = serde_json::from_value(params).map_err(|_| invalid_request())?;
        input.env.validate()?;
        let (profile, config) = Profile::by_id(db, &input.profile_id)
            .map_err(|_| invalid_request())?
            .ok_or_else(|| {
                Refusal::new(
                    "personal_profile_missing",
                    "Choose an OpenCode or Pi profile first.",
                    None,
                )
            })?;
        let app = profile.app;
        Ok(tokio::time::timeout(
            std::time::Duration::from_secs(60),
            process::run(
                self,
                profile,
                data,
                config,
                input.env,
                tokio::time::Instant::now() + std::time::Duration::from_secs(55),
            ),
        )
        .await
        .unwrap_or_else(|_| failure(app, "timeout", None)))
    }

    pub(in super::super) fn attach(
        &self,
        word: &str,
        app: App,
        folder: &Path,
        version: String,
    ) -> Result<Check, Refusal> {
        let missing = || {
            Refusal::new(
                "personal_check_ended",
                &format!("The {} check has ended.", app.name()),
                None,
            )
        };
        let pending = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let started = pending
            .get(word)
            .filter(|check| check.profile.app == app && check.folder == folder)
            .ok_or_else(missing)?;
        if !started.progress.send_if_modified(|progress| {
            if matches!(progress, Progress::Starting) {
                *progress = Progress::Attached;
                true
            } else {
                false
            }
        }) {
            return Err(missing());
        }
        Ok(Check {
            profile: started.profile.clone(),
            version,
            progress: started.progress.clone(),
        })
    }
}

impl Check {
    pub(in super::super) fn profile(&self) -> Profile {
        self.profile.clone()
    }

    /// A check whose app has introduced itself, and whether the check has ended without tools.
    #[cfg(test)]
    pub(in super::super) fn attached(profile: Profile) -> (Self, impl Fn() -> bool) {
        let (progress, changes) = watch::channel(Progress::Attached);
        let check = Self {
            profile,
            version: "1.0.0".into(),
            progress,
        };
        (check, move || {
            matches!(*changes.borrow(), Progress::Finished(None))
        })
    }

    pub(in super::super) fn tools(&self, answer: &Result<Value, Refusal>) {
        let has_tools = answer.as_ref().is_ok_and(|value| {
            value["tools"].as_array().is_some_and(|tools| {
                !tools.is_empty()
                    && tools
                        .iter()
                        .all(|tool| tool["name"].as_str().is_some_and(|name| !name.is_empty()))
            }) && value.get("missing").is_none_or(|missing| {
                missing
                    .as_array()
                    .is_some_and(|entries| entries.iter().all(Value::is_string))
            })
        });
        let older: Vec<String> = answer
            .as_ref()
            .ok()
            .and_then(|value| serde_json::from_value(value["too_old"].clone()).ok())
            .unwrap_or_default();
        self.progress
            .send_replace(if has_tools || older.is_empty() {
                Progress::Finished(has_tools.then(|| self.version.clone()))
            } else {
                Progress::TooOld(older)
            });
    }
}

struct Registered<'a> {
    checks: &'a Checks,
    word: String,
}

impl Registered<'_> {
    fn new(
        checks: &Checks,
        profile: Profile,
        folder: PathBuf,
    ) -> (Registered<'_>, watch::Receiver<Progress>) {
        let word = uuid::Uuid::new_v4().simple().to_string();
        let (progress, changes) = watch::channel(Progress::Starting);
        checks
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(
                word.clone(),
                Pending {
                    profile,
                    folder,
                    progress,
                },
            );
        (Registered { checks, word }, changes)
    }
}

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        self.checks
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.word);
    }
}
