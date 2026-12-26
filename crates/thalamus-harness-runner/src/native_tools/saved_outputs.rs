//! The files with the whole text of cut tool results (llm-runner §11.3.1, "The saved output").
//!
//! The contract's library names the files, writes and removes them, and builds the note that
//! names one. This module decides when that happens and keeps it away from the calls: every
//! file operation runs on a thread of its own, a call waits for its file for one second at
//! most, and a failure costs only the file. What is logged about one is the kind of the error
//! and the call's key, never the text or the path, which has the account's name in it.
use cortexkit_role_llm_runner::saved_output::{SavedOutput, SavedOutputs};
use cortexkit_role_tool_provider::OUTPUT_READ_TOOL_TAG;
use std::collections::HashSet;
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};
use subc_protocol::BindIdentity;
use tokio::sync::oneshot;

use crate::runner::{SessionRecord, HOST_TOOLS};

/// How long a call waits for the file with its result, and an erase for the end of a
/// session's folder.
const WAIT: Duration = Duration::from_secs(1);

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// The file operations, so that a test can put a slow or broken disk in their place.
pub(crate) trait Files: Send + Sync {
    fn save(&self, call: &Call, text: &str) -> io::Result<SavedOutput>;
    /// Remove every file of `session` on `harness`.
    fn forget(&self, harness: &str, session: &str) -> io::Result<()>;
    /// Remove the files that are too old or too many.
    fn clean(&self) -> io::Result<()>;
}

/// The call that a file belongs to. `harness` and `session` are those that the call's tool
/// route carries, because the tool that opens the file looks in the folder of its own route.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Call {
    pub harness: String,
    pub session: String,
    pub key: String,
}

/// This module's folder of saved outputs.
struct Folder {
    data_folder: PathBuf,
    module: &'static str,
}

impl Folder {
    fn of(&self, harness: &str) -> io::Result<SavedOutputs> {
        SavedOutputs::new(&self.data_folder, self.module, harness)
    }
}

impl Files for Folder {
    fn save(&self, call: &Call, text: &str) -> io::Result<SavedOutput> {
        self.of(&call.harness)?.save(&call.session, &call.key, text)
    }

    fn forget(&self, harness: &str, session: &str) -> io::Result<()> {
        self.of(harness)?.forget(session)
    }

    fn clean(&self) -> io::Result<()> {
        // The folder belongs to the module, so any harness's writer cleans all of it.
        self.of("")?.clean(SystemTime::now())
    }
}

/// The saved outputs of one runner.
pub(crate) struct Keeper {
    files: Arc<dyn Files>,
    /// The calls whose file is being written. A writer that nobody waits for any more removes
    /// its file when it is done, so no second one may write to the same name meanwhile.
    writing: Mutex<HashSet<Call>>,
    cleaning: Mutex<Cleaning>,
}

#[derive(Default)]
struct Cleaning {
    running: bool,
    /// A file was written while the cleaning ran, which may not have seen it.
    again: bool,
}

/// Run `work` apart from the runtime. A thread of the runtime's own pool would do for the
/// call, but a stopping module waits for those, and one stuck on a dead disk never ends.
fn apart(work: impl FnOnce() + Send + 'static) -> io::Result<()> {
    std::thread::Builder::new()
        .name("saved-output".into())
        .spawn(work)
        .map(drop)
}

fn not_saved(call: &Call, kind: io::ErrorKind) {
    tracing::warn!(target: "native_tools", call_key = %call.key, ?kind,
        "the whole text of a cut result was not saved");
}

impl Keeper {
    /// The outputs below `data_folder`, the CortexKit data folder. An error says that no file
    /// can be kept there.
    pub(crate) fn below(data_folder: PathBuf) -> io::Result<Arc<Self>> {
        let folder = Folder {
            data_folder,
            module: crate::MODULE_ID,
        };
        folder.of("")?;
        Ok(Self::with(Arc::new(folder)))
    }

    pub(crate) fn with(files: Arc<dyn Files>) -> Arc<Self> {
        Arc::new(Self {
            files,
            writing: Mutex::default(),
            cleaning: Mutex::default(),
        })
    }

    /// Clean the folder in the background, one cleaning at a time.
    pub(crate) fn clean_soon(self: &Arc<Self>) {
        {
            let mut cleaning = self.cleaning.lock().unwrap_or_else(PoisonError::into_inner);
            if cleaning.running {
                cleaning.again = true;
                return;
            }
            cleaning.running = true;
        }
        let keeper = self.clone();
        if let Err(error) = apart(move || keeper.clean()) {
            self.cleaning
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .running = false;
            tracing::warn!(target: "native_tools", kind = ?error.kind(),
                "old saved outputs were not removed");
        }
    }

    /// Clean now and once a day, for as long as somebody has this keeper. Each new file asks for
    /// a cleaning too, but there may be none for weeks, and people are told how long a file stays.
    pub(crate) fn clean_daily(self: &Arc<Self>) {
        let keeper = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(keeper) = keeper.upgrade() {
                keeper.clean_soon();
                drop(keeper);
                tokio::time::sleep(DAY).await;
            }
        });
    }

    fn clean(&self) {
        loop {
            if let Err(error) = self.files.clean() {
                tracing::warn!(target: "native_tools", kind = ?error.kind(),
                    "old saved outputs were not removed");
            }
            let mut cleaning = self.cleaning.lock().unwrap_or_else(PoisonError::into_inner);
            if !std::mem::take(&mut cleaning.again) {
                cleaning.running = false;
                return;
            }
        }
    }

    /// Remove the files of an erased session. It is tried once: what stays is removed by its
    /// age.
    pub(crate) async fn forget(&self, harness: &str, session: &str) {
        let (files, harness, id) = (self.files.clone(), harness.to_owned(), session.to_owned());
        let (done, ended) = oneshot::channel();
        let started = apart(move || {
            let _ = done.send(files.forget(&harness, &id));
        });
        let ended = match started {
            Ok(()) => tokio::time::timeout(WAIT, ended)
                .await
                .map_or(Err(io::ErrorKind::TimedOut.into()), |ended| {
                    ended.unwrap_or(Err(io::ErrorKind::Interrupted.into()))
                }),
            Err(error) => Err(error),
        };
        if let Err(error) = ended {
            tracing::warn!(target: "native_tools", kind = ?error.kind(),
                "an erased session's saved outputs were not removed");
        }
    }

    /// Take the place of the one writer of `call`'s file.
    fn begin(self: &Arc<Self>, call: &Call) -> Option<Writing> {
        self.writing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(call.clone())
            .then(|| Writing {
                keeper: self.clone(),
                call: call.clone(),
            })
    }
}

struct Writing {
    keeper: Arc<Keeper>,
    call: Call,
}

impl Drop for Writing {
    fn drop(&mut self) {
        self.keeper
            .writing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.call);
    }
}

/// A file that no stored result names yet. Unless [`Self::keep`] is called it is removed.
struct Unnamed(Option<SavedOutput>);

impl Unnamed {
    fn keep(mut self) {
        self.0 = None;
    }
}

impl Drop for Unnamed {
    fn drop(&mut self) {
        // A file that can't be removed now is removed by its age.
        if let Some(file) = &self.0 {
            let _ = file.remove();
        }
    }
}

/// Gets the whole text of a cut result, and answers with the file that holds it.
pub(crate) type Save<'a> = &'a mut dyn FnMut(&str) -> Option<SavedOutput>;

/// The file that the whole text of one call's result goes to, should the result be cut.
#[derive(Clone)]
pub struct Saving {
    keeper: Arc<Keeper>,
    call: Call,
}

impl Saving {
    /// The file of call `key`, sent on a route bound to `bind`. The caller has checked
    /// [`may_save`].
    pub(crate) fn new(keeper: Arc<Keeper>, bind: &BindIdentity, key: &str) -> Self {
        Self {
            keeper,
            call: Call {
                harness: bind.harness.clone(),
                session: bind.session.clone(),
                key: key.to_owned(),
            },
        }
    }

    /// The same call's file when its route is bound to `bind`.
    pub(crate) fn on_route(self, bind: &BindIdentity) -> Self {
        Self::new(self.keeper, bind, &self.call.key)
    }

    /// Run `finish`, which cuts a result once more and names the file that `Save` gives it.
    /// `None` when the result has to go on without a file: there is none in time, or `finish`
    /// has no room for its name.
    pub(crate) async fn finish<T: Send + 'static>(
        self,
        finish: impl FnOnce(Save<'_>) -> Option<T> + Send + 'static,
    ) -> Option<T> {
        let Some(writing) = self.keeper.begin(&self.call) else {
            // An earlier try to save this result still hangs.
            not_saved(&self.call, io::ErrorKind::ResourceBusy);
            return None;
        };
        let call = self.call.clone();
        let (done, mut finished) = oneshot::channel();
        let started = apart(move || {
            let mut file = Unnamed(None);
            let mut failed = None;
            let named = finish(&mut |text| match self.keeper.files.save(&self.call, text) {
                Ok(saved) => {
                    file.0 = Some(saved.clone());
                    Some(saved)
                }
                Err(error) => {
                    failed = Some(error.kind());
                    None
                }
            });
            let written = file.0.is_some();
            // Without a taker the file is removed here, before another writer may begin.
            drop(done.send(match failed {
                Some(kind) => Err(kind),
                None => Ok(named.map(|named| (named, file))),
            }));
            drop(writing);
            if written {
                self.keeper.clean_soon();
            }
        });
        let finished = match started {
            Err(error) => Err(error.kind()),
            Ok(()) => match tokio::time::timeout(WAIT, &mut finished).await {
                Ok(finished) => finished.unwrap_or(Err(io::ErrorKind::Interrupted)),
                Err(_) => {
                    finished.close();
                    // It may have come just now.
                    finished.try_recv().unwrap_or(Err(io::ErrorKind::TimedOut))
                }
            },
        };
        let (named, file) = match finished {
            Ok(named) => named?,
            Err(kind) => {
                not_saved(&call, kind);
                return None;
            }
        };
        file.keep();
        Some(named)
    }
}

/// Whether the results of `session` may be saved: the session keeps its rows after a run, and
/// its frozen catalog has a tool on this computer that opens saved outputs. Reads only the
/// record.
pub(crate) fn may_save(session: &SessionRecord) -> bool {
    !session.keeps_nothing() && reads_outputs(session)
}

fn reads_outputs(session: &SessionRecord) -> bool {
    let Some(tools) = session
        .frozen
        .get(HOST_TOOLS)
        .and_then(serde_json::Value::as_array)
    else {
        return false;
    };
    tools.iter().any(|tool| {
        let tagged = tool["capabilities"]
            .as_array()
            .is_some_and(|tags| tags.iter().any(|tag| tag == OUTPUT_READ_TOOL_TAG));
        tagged
            && session
                .registrations
                .iter()
                .find(|entry| entry.names.iter().any(|name| tool["name"] == *name))
                .is_some_and(|entry| !super::tool_routes::on_another_computer(&entry.module_id))
    })
}

#[cfg(test)]
mod tests;
