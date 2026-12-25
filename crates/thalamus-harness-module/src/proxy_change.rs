//! Notices that a running harness was started with other proxy variables than a start now would
//! get, for example on a laptop that left the office with its proxy.
//!
//! OpenCode and Pi keep the variables of their start ([`crate::proxy_env`]), so a changed proxy
//! reaches them only through a new process. What each was started with is kept as a salted
//! digest beside its holder's other private values ([`crate::module_secrets`]), never as the
//! address, which may hold a password.
//!
//! The harness's watcher asks [`Changes::look`] on every pass, and replaces the program at a
//! moment when no turn runs on it. A run that found no connection meanwhile
//! ([`Changes::connection_failed`]) shows that the program can't do its work any more; then it
//! is drained like an outdated one.

use crate::{
    module_secrets::Secrets,
    proxy_env::{self, Asked},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use thalamus_harness::process_identity::ProcessIdentity;
use thalamus_holder::record::HolderRecord;
use tokio::time::Instant;

#[cfg(test)]
pub(crate) mod tests;

/// Why a program is replaced, for the log and health. It never says which proxy.
pub(crate) const REASON: &str = "the computer's proxy settings changed";

/// How long a program that nobody asks about any more is remembered.
const FORGOTTEN_AFTER: Duration = Duration::from_secs(600);

pub(crate) type Variables = BTreeMap<String, String>;
type Read = Arc<dyn Fn(&Asked) -> Variables + Send + Sync>;
/// Runs on a thread that may block, so it may read files.
pub(crate) type Question = Box<dyn FnOnce() -> Asked + Send>;

/// The digest of the variables that a program was started with.
#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct Kept {
    salt: [u8; 32],
    digest: [u8; 32],
}

impl Kept {
    pub(crate) fn of(variables: &Variables) -> Self {
        use rand::RngCore;
        let mut salt = [0; 32];
        rand::rngs::OsRng.fill_bytes(&mut salt);
        let digest = digest(&salt, variables);
        Self { salt, digest }
    }
}

fn digest(salt: &[u8; 32], variables: &Variables) -> [u8; 32] {
    let mut digest = Sha256::new_with_prefix(salt);
    let mut add = |text: &str| {
        digest.update((text.len() as u64).to_le_bytes());
        digest.update(text);
    };
    for (name, value) in variables {
        add(name);
        if name == proxy_env::EXCEPT {
            // The order in which the servers stand there means nothing.
            for server in proxy_env::exceptions(value) {
                add(server);
            }
        } else {
            add(value);
        }
    }
    digest.finalize().into()
}

/// What a difference that counts asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Change {
    /// Replace the program once no turn runs on it. Until then nothing is held back: chats that
    /// still work through the old settings go on.
    WhenIdle,
    /// A run found no connection since: drain the program with the usual limits.
    Now,
}

#[derive(Clone, Copy)]
pub(crate) struct Times {
    /// How often the computer's settings are read at most.
    pub(crate) every: Duration,
    /// How long a difference has to stay the same before it counts. While Wi-Fi reconnects,
    /// macOS names no proxy for a moment.
    pub(crate) steady: Duration,
}

impl Default for Times {
    fn default() -> Self {
        Self {
            every: Duration::from_secs(15),
            steady: Duration::from_secs(60),
        }
    }
}

/// The programs of one harness, and how the proxy variables for one are found.
pub(crate) struct Changes {
    read: Mutex<Read>,
    times: Mutex<Times>,
    /// The last answers, so that programs with the same question share one reading.
    answers: Mutex<Vec<Answer>>,
    /// By holder id.
    programs: Mutex<BTreeMap<String, Program>>,
}

struct Answer {
    asked: Asked,
    at: Instant,
    variables: Variables,
}

struct Program {
    holder: ProcessIdentity,
    /// The session file of a Pi.
    session_file: Option<PathBuf>,
    started_with: StartedWith,
    next_reading: Instant,
    reading: bool,
    difference: Option<Difference>,
    looked_at: Instant,
}

enum StartedWith {
    NotRead,
    /// It was started by a version that kept no digest, or none could be kept.
    Unknown,
    Known(Kept),
}

struct Difference {
    /// The digest, with the program's salt, of what a start now would get.
    now: [u8; 32],
    since: Instant,
    /// The last reading that found the same.
    confirmed: Instant,
    logged: bool,
    connection_failed: bool,
}

impl Difference {
    fn counts(&self, times: Times) -> bool {
        self.confirmed.duration_since(self.since) >= times.steady
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Default for Changes {
    fn default() -> Self {
        Self {
            read: Mutex::new(Arc::new(proxy_env::read)),
            times: Mutex::default(),
            answers: Mutex::default(),
            programs: Mutex::default(),
        }
    }
}

impl Changes {
    /// The variables for a program that is started now.
    pub(crate) async fn variables(&self, asked: Asked) -> Variables {
        let read = lock(&self.read).clone();
        tokio::task::spawn_blocking(move || read(&asked))
            .await
            .unwrap_or_default()
    }

    /// Whether the running program that `found` records has to be replaced because a start now
    /// would get other proxy variables. Answers at once with what the last reading found; when
    /// the next one is due, it runs in the background.
    pub(crate) fn look(
        self: &Arc<Self>,
        found: &HolderRecord,
        secrets: &Secrets,
        question: impl FnOnce() -> Question,
    ) -> Option<Change> {
        let times = *lock(&self.times);
        let now = Instant::now();
        let holder = &found.holder.identity;
        let mut programs = lock(&self.programs);
        if programs
            .get(&found.host_id)
            .is_none_or(|program| program.holder != *holder)
        {
            programs.retain(|_, program| {
                now.duration_since(program.looked_at) < FORGOTTEN_AFTER.max(times.every)
            });
            let program = Program {
                holder: holder.clone(),
                session_file: found.pi.as_ref().map(|pi| pi.session_file.clone()),
                started_with: StartedWith::NotRead,
                next_reading: now,
                reading: false,
                difference: None,
                looked_at: now,
            };
            programs.insert(found.host_id.clone(), program);
        }
        let program = programs.get_mut(&found.host_id)?;
        program.looked_at = now;
        if matches!(program.started_with, StartedWith::Unknown) {
            return None;
        }
        if !program.reading && now >= program.next_reading {
            program.reading = true;
            let unread = matches!(program.started_with, StartedWith::NotRead);
            let secrets = unread.then(|| secrets.clone());
            tokio::spawn(self.clone().ask(found.clone(), secrets, question()));
        }
        // After the computer slept, for example, the last reading may be from another network.
        // Then what the next one finds counts.
        let difference = program.difference.as_mut().filter(|difference| {
            difference.counts(times) && now.duration_since(difference.confirmed) < times.steady
        })?;
        if !std::mem::replace(&mut difference.logged, true) {
            tracing::info!(target: "proxy", host = %found.host_id,
                "{REASON}; this program is replaced once no turn runs on it");
        }
        Some(if difference.connection_failed {
            Change::Now
        } else {
            Change::WhenIdle
        })
    }

    /// A run found no connection to a provider, on the program that `runs_on` names by its
    /// holder id and, for a Pi, its session file.
    pub(crate) fn connection_failed(&self, runs_on: impl Fn(&str, Option<&Path>) -> bool) {
        let times = *lock(&self.times);
        for (host, program) in lock(&self.programs).iter_mut() {
            if let Some(difference) = &mut program.difference {
                if difference.counts(times) && runs_on(host, program.session_file.as_deref()) {
                    difference.connection_failed = true;
                }
            }
        }
    }

    /// Ask for the variables that a start now would get, and first, with `secrets`, for what
    /// the program was started with.
    async fn ask(
        self: Arc<Self>,
        found: HolderRecord,
        secrets: Option<Secrets>,
        question: Question,
    ) {
        let started_with = match secrets {
            None => None,
            // A vault that doesn't answer is asked again with the next reading.
            Some(secrets) => match secrets.started_with(&found).await {
                Ok(kept) => Some(kept.map_or(StartedWith::Unknown, StartedWith::Known)),
                Err(_) => return self.note(&found, None, None),
            },
        };
        let variables = if matches!(started_with, Some(StartedWith::Unknown)) {
            None
        } else {
            let changes = self.clone();
            let asking = tokio::task::spawn_blocking(move || changes.answer(question()));
            asking.await.ok()
        };
        self.note(&found, started_with, variables);
    }

    fn answer(&self, asked: Asked) -> Variables {
        let every = lock(&self.times).every;
        // Held while the settings are read: a program that asks the same meanwhile waits and
        // gets this answer.
        let mut answers = lock(&self.answers);
        let now = Instant::now();
        answers.retain(|answer| now.duration_since(answer.at) < every);
        if let Some(answer) = answers.iter().find(|answer| answer.asked == asked) {
            return answer.variables.clone();
        }
        let read = lock(&self.read).clone();
        let variables = read(&asked);
        answers.push(Answer {
            asked,
            at: now,
            variables: variables.clone(),
        });
        variables
    }

    fn note(
        &self,
        found: &HolderRecord,
        started_with: Option<StartedWith>,
        variables: Option<Variables>,
    ) {
        let every = lock(&self.times).every;
        let now = Instant::now();
        let mut programs = lock(&self.programs);
        let Some(program) = programs
            .get_mut(&found.host_id)
            .filter(|program| program.holder == found.holder.identity)
        else {
            return;
        };
        program.reading = false;
        program.next_reading = now + every;
        if let Some(started_with) = started_with {
            program.started_with = started_with;
        }
        let (StartedWith::Known(kept), Some(variables)) = (&program.started_with, variables) else {
            return;
        };
        let wanted = digest(&kept.salt, &variables);
        if wanted == kept.digest {
            program.difference = None;
        } else if let Some(difference) = program
            .difference
            .as_mut()
            .filter(|difference| difference.now == wanted)
        {
            difference.confirmed = now;
        } else {
            program.difference = Some(Difference {
                now: wanted,
                since: now,
                confirmed: now,
                logged: false,
                connection_failed: false,
            });
        }
    }

    /// Read the settings through `read` from now on.
    #[cfg(test)]
    pub(crate) fn read_through(
        &self,
        read: impl Fn(&Asked) -> Variables + Send + Sync + 'static,
        times: Times,
    ) {
        *lock(&self.read) = Arc::new(read);
        *lock(&self.times) = times;
    }

    /// Whether a difference counts for the program of holder `host`, and whether a run found no
    /// connection since.
    #[cfg(test)]
    pub(crate) fn counted(&self, host: &str) -> Option<bool> {
        let times = *lock(&self.times);
        let programs = lock(&self.programs);
        let difference = programs.get(host)?.difference.as_ref()?;
        difference
            .counts(times)
            .then_some(difference.connection_failed)
    }
}
