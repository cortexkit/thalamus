//! Desired plugin versions and the loader reports rebuilt from calls after each restart.

use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct Reports {
    desired: Option<Mutex<Desired>>,
    state: Mutex<State>,
}

struct Desired {
    folder: PathBuf,
    measured: Result<Value, String>,
    retry_at: Instant,
}

const RETRY_DELAY: Duration = Duration::from_secs(3);

impl Desired {
    fn new(folder: &Path) -> Self {
        Self {
            folder: folder.to_owned(),
            measured: Self::measure(folder),
            retry_at: Instant::now() + RETRY_DELAY,
        }
    }

    fn measure(folder: &Path) -> Result<Value, String> {
        let entry = std::fs::canonicalize(folder.join("index.ts"))
            .map_err(|error| format!("plugin entry {}: {error}", folder.display()))?;
        let digest = crate::holder_launch::digest::content_digest(folder)
            .map_err(|error| format!("plugin version {}: {error}", folder.display()))?;
        Ok(json!({"version": digest, "entry": entry}))
    }

    fn measured(&mut self) -> &Result<Value, String> {
        // A deployment may finish placing the folder after we start. Once measured, the
        // version stays fixed so editing its files cannot change the advertised digest.
        if self.measured.is_err() && Instant::now() >= self.retry_at {
            self.measured = Self::measure(&self.folder);
            self.retry_at = Instant::now() + RETRY_DELAY;
        }
        &self.measured
    }
}

struct State {
    started: Instant,
    since: Instant,
    reports: BTreeMap<String, Report>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            since: Instant::now(),
            reports: BTreeMap::new(),
        }
    }
}

struct Report {
    loader: String,
    version: String,
    failed: BTreeSet<String>,
    unusable: bool,
    heard: Instant,
    heard_ms: u64,
}

impl Reports {
    pub(crate) fn configured(loader: Option<&Path>, version: &Path) -> Arc<Self> {
        Arc::new(Self {
            desired: loader.map(|_| Mutex::new(Desired::new(version))),
            state: Mutex::default(),
        })
    }

    pub(crate) fn enabled(&self) -> bool {
        self.desired.is_some()
    }

    /// Add after `Runner::answer_once` reads its saved reply: a retry after a module
    /// update must name the version wanted now, not the earlier instance's version.
    pub(crate) fn answer(
        &self,
        mut answer: (hyper::StatusCode, Value),
    ) -> (hyper::StatusCode, Value) {
        if let Some(desired) = &self.desired {
            match desired.lock().unwrap().measured() {
                Ok(plugin) => {
                    answer.1["plugin"] = plugin.clone();
                }
                Err(_) => {
                    return (
                        hyper::StatusCode::SERVICE_UNAVAILABLE,
                        json!({"error":"plugin_unavailable"}),
                    )
                }
            }
        }
        answer
    }

    pub(crate) fn hear(&self, location: &str, headers: &[(String, String)]) {
        if !self.enabled() || location.is_empty() {
            return;
        }
        let header = |name: &str| {
            headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str())
                .filter(|s| !s.is_empty())
        };
        let (Some(loader), Some(version)) =
            (header("x-thalamus-loader"), header("x-thalamus-plugin"))
        else {
            return;
        };
        let mut state = self.state.lock().unwrap();
        let report = state
            .reports
            .entry(location.to_owned())
            .or_insert_with(|| Report {
                loader: loader.into(),
                version: String::new(),
                failed: BTreeSet::new(),
                unusable: true,
                heard: Instant::now(),
                heard_ms: 0,
            });
        if report.version != version {
            tracing::info!(target: "plugin", %location, %loader, %version, previous = %report.version, "loader reported its plugin version");
        }
        report.loader = loader.into();
        report.version = version.into();
        report.unusable = version == "none"
            || header("x-thalamus-plugin-failed")
                .is_some_and(|failed| failed.split(',').any(|failed| failed.trim() == version));
        report.failed.extend(
            header("x-thalamus-plugin-failed")
                .into_iter()
                .flat_map(|s| s.split(','))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
        );
        report.heard = Instant::now();
        report.heard_ms = crate::now().0;
    }

    /// Setup reports `none` before its first import. That report is useful on health,
    /// but cannot prove that the location is ready to receive a prompt.
    #[cfg(test)]
    pub(crate) fn reported(&self, location: &str) -> bool {
        self.readiness(location) == Some(true)
    }

    /// An explicit unusable report outranks a plugin listing: that listing describes
    /// the loader, not whether it has a working version. Stale successes need a probe.
    pub(crate) fn readiness(&self, location: &str) -> Option<bool> {
        let state = self.state.lock().unwrap();
        let report = state.reports.get(location)?;
        if report.unusable {
            Some(false)
        } else if report.heard >= state.since {
            Some(true)
        } else {
            None
        }
    }

    pub(crate) fn reset(&self) {
        self.state.lock().unwrap().since = Instant::now();
    }

    pub(crate) fn health(&self) -> (Vec<String>, Value) {
        let mut errors = Vec::new();
        let wanted =
            self.desired
                .as_ref()
                .and_then(|desired| match desired.lock().unwrap().measured() {
                    Ok(plugin) => Some(plugin["version"].clone()),
                    Err(error) => {
                        errors.push(error.clone());
                        None
                    }
                });
        let state = self.state.lock().unwrap();
        let reports: Vec<Value> = state.reports.iter().map(|(location, report)| {
            for failed in &report.failed { errors.push(format!("{location}: plugin version {failed} failed")); }
            let old = state.started.elapsed() >= Duration::from_secs(3600)
                && wanted.as_ref().is_some_and(|v| v != &report.version);
            json!({"location": location, "loader": report.loader, "version": report.version,
                "failed": report.failed, "last_heard": report.heard_ms,
                "level": if old { "info" } else { "ok" },
                "reason": old.then(|| format!("{location}: still using older plugin version {}", report.version))})
        }).collect();
        (errors, json!(reports))
    }
}

/// A listing can contain an active plugin and a failed duplicate without an id.
/// Absence is not readiness either: configured plugins disappear during a rebuild.
pub(crate) fn active(listing: &Value, folder: &Path) -> bool {
    listed(listing, folder).unwrap_or(false)
}

/// Whether the plugin in `folder` is active, if the listing has it at all.
pub(crate) fn listed(listing: &Value, folder: &Path) -> Option<bool> {
    let entries = listing["data"].as_array()?;
    let matches = |entry: &&Value| {
        entry["source"]["path"].as_str().is_some_and(|path| {
            let path = Path::new(path);
            path == folder
                || std::fs::canonicalize(path)
                    .is_ok_and(|path| path == folder || path == folder.join("index.ts"))
        })
    };
    let mut ours = entries.iter().filter(matches).peekable();
    ours.peek()?;
    Some(ours.all(|entry| entry["state"]["status"] == "active"))
}

pub(crate) use crate::runner::loader_registrations::registration;

#[cfg(test)]
mod tests;
