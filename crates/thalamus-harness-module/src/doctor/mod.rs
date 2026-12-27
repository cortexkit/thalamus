//! Offline diagnostics: no registration, logging, host launches or store migrations.

mod causes;
mod deployment;
mod machine;
#[cfg(unix)]
mod permissions;
mod store;

use cortexkit_causes::Cause;
use cortexkit_doctor::module::{self, CheckError, FixOutcome, FixRefusal, PreflightError};
use cortexkit_doctor::{
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, PathCategory, Severity,
};
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::mpsc;
use std::time::{Duration, Instant};

pub(crate) const PROVIDES: &str = "doctor/v1";
const MANIFEST: &str = include_str!("../../doctor-manifest.json");
const FINDINGS: &[(&str, Severity, &str)] = &[
    ("store.missing", Severity::Info, "Third-Party Harnesses hasn't started on this computer yet, so there's no store to check."),
    ("store.schema_ahead", Severity::Error, "Third-Party Harnesses' store was upgraded by a newer version, so this version won't start on it. Run `ck upgrade` to install the newest release."),
    ("store.unreadable", Severity::Error, "Third-Party Harnesses can't read one of its data files: it's damaged, or your account may not open it. Its agents may not start. Send a doctor report so it can be repaired."),
    ("settings.invalid", Severity::Error, "Third-Party Harnesses' settings break a rule it checks at start-up, so its agents can't run. Open Settings in Alfonso Desktop, choose Third-Party Harnesses, and correct the value shown."),
    ("deployment.none", Severity::Info, "No agent program is set up for Third-Party Harnesses on this computer yet. Model Runner's agents work without one."),
    ("host.not_installed", Severity::Info, deployment::NEITHER_INSTALLED),
    ("harness.claude_code_needed", Severity::Warning, "You're signed in with a Claude plan, but Claude Code isn't installed, so chats on that plan can't start. Run `ck harness install claude-code`, or install it in Alfonso's settings."),
    ("harness.antigravity_needed", Severity::Warning, "You're signed in with an Antigravity plan, but Antigravity isn't installed, so chats on that plan can't start. Run `ck harness install antigravity`, or install it in Alfonso's settings."),
    ("harness.opencode_needed", Severity::Warning, "You have OpenCode chats, but OpenCode isn't installed, so they can't start. Run `ck harness install opencode`, or install it in Alfonso's settings."),
    ("harness.pi_needed", Severity::Warning, "You have Pi chats, but CortexKit can use no Pi on this computer, so they can't start. It needs Pi 1.6.0 or newer: run `npm install -g @earendil-works/pi-coding-agent`."),
    ("deployment.invalid", Severity::Error, "Third-Party Harnesses can't read its install file, so none of its agents can start. Send a doctor report so it can be repaired."),
    ("host.executable_missing", Severity::Error, "An agent program that Third-Party Harnesses runs is missing, so agents on it can't start. Send a doctor report so it can be repaired."),
    ("host.version_unsupported", Severity::Error, "This version of Third-Party Harnesses doesn't support an agent program version in its install file. Send a doctor report so it can be repaired."),
    ("plugin.folder_missing", Severity::Error, "A plugin folder that Third-Party Harnesses loads into its agents is missing, so those agents can't start. Send a doctor report so it can be repaired."),
    ("plugin.folder_altered", Severity::Error, "A plugin folder that Third-Party Harnesses loads into its agents changed after install. Send a doctor report so it can be repaired."),
    ("data.permissions", Severity::Warning, "Other accounts on this computer can read Third-Party Harnesses' data. Run `chmod -R go-rwx` on the folder shown so only you can read it."),
    ("opencode.machine_config", Severity::Error, "A machine-wide OpenCode settings file is present, so Third-Party Harnesses refuses OpenCode chats. Move the file shown out of its folder."),
    ("antigravity.managed_policy", Severity::Error, "Your company's Antigravity settings on this computer don't allow what Third-Party Harnesses needs, so Antigravity chats can't start. Ask whoever manages this computer to change them."),
    ("claude_code.managed_policy", Severity::Error, "This computer's managed Claude Code policy blocks what Third-Party Harnesses needs, so Claude Code chats can't start. Ask whoever manages this computer to change it."),
];

pub fn run(args: &[impl AsRef<OsStr>]) -> ExitCode {
    let entry = Instant::now();
    module::run(
        args,
        |mode| check_by(entry, mode),
        |_| Err(PreflightError::Failed),
        |_| FixOutcome::refused(FixRefusal::PlanChanged),
        MANIFEST,
    )
}

fn check_by(entry: Instant, mode: Mode) -> Result<Vec<Finding>, CheckError> {
    // Leave time for the helper to validate and write its bounded document. A read on
    // an unresponsive filesystem must not keep the one-shot doctor program alive.
    let budget = Duration::from_secs(match mode {
        Mode::Quick => 9,
        Mode::Full => 30 * 60 - 1,
    });
    let (send, receive) = mpsc::sync_channel(1);
    let checker = std::thread::Builder::new()
        .spawn(move || {
            let _ = send.send(Paths::from_env().and_then(|paths| paths.check(mode)));
        })
        .map_err(|_| CheckError)?;
    match receive.recv_timeout(budget.saturating_sub(entry.elapsed())) {
        Ok(result) => result,
        Err(mpsc::RecvTimeoutError::Timeout) => Err(CheckError),
        Err(mpsc::RecvTimeoutError::Disconnected) => match checker.join() {
            Ok(()) => Err(CheckError),
            Err(panic) => std::panic::resume_unwind(panic),
        },
    }
}

struct Paths {
    data_home: PathBuf,
    config_home: PathBuf,
    store: PathBuf,
    settings: PathBuf,
}

impl Paths {
    fn from_env() -> Result<Self, CheckError> {
        use cortexkit_store_types::{resolve_config_home, resolve_data_home, sqlite_store_path};

        // The resolver has legacy fallbacks. Doctor must never consult them.
        for key in ["XDG_DATA_HOME", "XDG_CONFIG_HOME"] {
            if !std::env::var_os(key).is_some_and(|path| Path::new(&path).is_absolute()) {
                return Err(CheckError);
            }
        }
        let data_home = PathBuf::from(resolve_data_home());
        // The store path comes joined with `/`, which is an ordinary character in a Windows
        // path that starts with `\\?\`. Add its parts to the data folder one by one.
        let store: PathBuf = sqlite_store_path("", crate::MODULE_ID)
            .split('/')
            .filter(|part| !part.is_empty())
            .collect();
        Ok(Self {
            store: data_home.join(store),
            data_home,
            config_home: resolve_config_home().into(),
            settings: crate::settings::user_path(),
        })
    }

    fn root(&self) -> &Path {
        self.store.parent().expect("module store has a data folder")
    }

    fn check(&self, mode: Mode) -> Result<Vec<Finding>, CheckError> {
        let mut findings = Vec::new();
        store::check(self, &mut findings);
        let settings = deployment::settings(self, &mut findings);
        deployment::check(self, settings.as_ref(), mode, &mut findings);
        // This fails only when the module's data folder can't be looked into. The store in
        // it is then unreadable too, and `store::check` has reported that.
        #[cfg(unix)]
        let _ = permissions::check(self, &mut findings);
        if let Some(settings) = &settings {
            machine::check(settings, &mut findings);
        }
        Ok(findings)
    }

    fn category(&self, path: &Path) -> PathCategory {
        if path.starts_with(&self.data_home) {
            PathCategory::Data
        } else if path.starts_with(&self.config_home) {
            PathCategory::Config
        } else {
            PathCategory::Other
        }
    }
}

fn within(path: &Path, home: &Path) -> io::Result<PathBuf> {
    let path = path.canonicalize()?;
    if path.starts_with(home.canonicalize()?) {
        Ok(path)
    } else {
        Err(io::Error::from(io::ErrorKind::PermissionDenied))
    }
}

fn open_regular(path: &Path) -> io::Result<File> {
    if !fs::metadata(path)?.is_file() {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
    }
    let file = options.open(path)?;
    if file.metadata()?.is_file() {
        Ok(file)
    } else {
        Err(io::Error::from(io::ErrorKind::InvalidInput))
    }
}

fn finding(out: &mut Vec<Finding>, id: &str, evidence: Vec<Evidence>) {
    finding_saying(out, id, None, evidence, []);
}

/// A finding with `summary` in place of the table's own, for one whose text names what is
/// missing.
fn finding_saying(
    out: &mut Vec<Finding>,
    id: &str,
    summary: Option<&str>,
    evidence: Vec<Evidence>,
    causes: impl IntoIterator<Item = Cause>,
) {
    let &(_, severity, declared) = FINDINGS
        .iter()
        .find(|row| row.0 == id)
        .expect("doctor finding is declared");
    out.push(causes::attach(
        Finding::new(
            FindingId::new(id).unwrap(),
            severity,
            summary.unwrap_or(declared),
            evidence,
            Fix::none(false),
        )
        .unwrap(),
        causes,
    ));
}

fn path_value(path: &Path, category: PathCategory) -> EvidenceValue {
    EvidenceValue::Path {
        category,
        path: path.to_string_lossy().into_owned(),
    }
}

fn code(value: impl Into<String>) -> EvidenceValue {
    EvidenceValue::Code(value.into())
}

fn count(value: u64) -> EvidenceValue {
    EvidenceValue::Count(value.min((1 << 53) - 1))
}

// A filesystem path or configured version may not fit the corresponding wire kind.
// Keep the finding and its count instead of making the entire check document invalid.
fn evidence<const N: usize>(entries: [(&str, EvidenceValue); N]) -> Vec<Evidence> {
    entries
        .into_iter()
        .filter_map(|(name, value)| Evidence::new(name, value).ok())
        .collect()
}

#[derive(Default)]
struct Targets {
    total: u64,
    evidence: Vec<Evidence>,
    causes: Vec<Cause>,
}

impl Targets {
    fn push<const N: usize>(&mut self, entries: [(&str, EvidenceValue); N]) {
        self.total += 1;
        if self.evidence.len() + N <= 15 {
            self.evidence
                .extend(entries.into_iter().filter_map(|(name, value)| {
                    Evidence::new(format!("{name}_{}", self.total), value).ok()
                }));
        }
    }

    fn report(self, out: &mut Vec<Finding>, id: &str) {
        self.report_saying(out, id, None);
    }

    fn report_saying(self, out: &mut Vec<Finding>, id: &str, summary: Option<&str>) {
        if self.total > 0 {
            let mut list = evidence([("count", count(self.total))]);
            list.extend(self.evidence);
            finding_saying(out, id, summary, list, self.causes);
        }
    }

    fn cause(&mut self, cause: impl Into<Cause>) {
        self.causes.push(cause.into());
    }
}

#[cfg(test)]
mod tests;
