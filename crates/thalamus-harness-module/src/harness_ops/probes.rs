use std::{
    collections::HashMap,
    fs, io,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, SystemTime},
};

use tokio::{sync::watch, time::Instant};

use crate::{
    harness_discovery::Unusable,
    harness_install::{self, FailureCause},
    harness_versions::Harness,
};

const FAILURE_TTL: Duration = Duration::from_secs(60);
/// A copy that was only slow, or was being replaced, is asked again soon: a message waits.
const NO_ANSWER_TTL: Duration = Duration::from_secs(5);

type ProbeResult = Result<String, Unusable>;

#[derive(Default)]
pub(super) struct Probes {
    // Keep distinct entries for different harnesses, even if they use the same file.
    slots: [Mutex<HashMap<Location, Slot>>; 4],
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Location {
    entry: PathBuf,
    node: Option<PathBuf>,
}

#[derive(Clone, PartialEq, Eq)]
struct Stamp {
    entry: FileStamp,
    node: Option<FileStamp>,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct FileStamp {
    volume: u64,
    file: u64,
    size: u64,
    modified: SystemTime,
    #[cfg(unix)]
    changed: (i64, i64),
}

impl Location {
    fn stamp(&self) -> Result<Stamp, Unusable> {
        fn read(path: &Path) -> Result<FileStamp, Unusable> {
            FileStamp::read(path).map_err(|why| doesnt_start(format!("{}: {why}", path.display())))
        }
        Ok(Stamp {
            entry: read(&self.entry)?,
            node: self.node.as_deref().map(read).transpose()?,
        })
    }
}

impl FileStamp {
    pub(crate) fn read(path: &Path) -> io::Result<Self> {
        #[cfg(unix)]
        let metadata = fs::metadata(path)?;
        #[cfg(unix)]
        let (volume, file, changed) = {
            use std::os::unix::fs::MetadataExt;
            (
                metadata.dev(),
                metadata.ino(),
                (metadata.ctime(), metadata.ctime_nsec()),
            )
        };
        #[cfg(windows)]
        let (metadata, volume, file) = {
            use std::os::windows::fs::OpenOptionsExt;
            let handle = fs::File::options().access_mode(0).open(path)?;
            let (volume, file) = thalamus_harness::files::volume_identity(&handle)?;
            (handle.metadata()?, volume, file)
        };
        if !metadata.is_file() {
            return Err(io::Error::other("not a regular file"));
        }
        Ok(Self {
            volume,
            file,
            size: metadata.len(),
            modified: metadata.modified()?,
            #[cfg(unix)]
            changed,
        })
    }
}

/// Which earlier probe of the same, unchanged file answers this one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reuse {
    Finished,
    /// Only one still running. A launch asks again: a wrapper script can start another
    /// version without changing itself.
    Running,
}

struct Slot {
    stamp: Stamp,
    result: watch::Receiver<Option<(ProbeResult, Instant)>>,
}

impl Probes {
    pub(super) async fn get(
        &self,
        harness: Harness,
        path: &Path,
        node: Option<&Path>,
        reuse: Reuse,
    ) -> ProbeResult {
        let location = Location {
            entry: path.into(),
            node: node.map(Path::to_owned),
        };
        let stamp = location.stamp()?;
        let index = match harness {
            Harness::ClaudeCode => 0,
            Harness::Antigravity => 1,
            Harness::OpenCode => 2,
            Harness::Pi => 3,
        };
        let mut result = {
            let mut slots = self.slots[index]
                .lock()
                .expect("status probe lock poisoned");
            if let Some(slot) = slots
                .get(&location)
                .filter(|slot| slot.stamp == stamp && slot.reusable(reuse))
            {
                slot.result.clone()
            } else {
                let (send, result) = watch::channel(None);
                let expected = stamp.clone();
                let found = location.clone();
                // The probe owns its scratch folder and process even if every poll is cancelled.
                tokio::spawn(async move {
                    let result = run(harness, &found.entry, found.node.as_deref()).await;
                    let result = if found.stamp().is_ok_and(|after| after == expected) {
                        result
                    } else {
                        let changed = found.entry.display();
                        Err(Unusable::new(
                            FailureCause::TookTooLong,
                            format!("{changed} changed during the version probe"),
                        ))
                    };
                    send.send_replace(Some((result, Instant::now())));
                });
                slots.insert(
                    location,
                    Slot {
                        stamp,
                        result: result.clone(),
                    },
                );
                result
            }
        };
        let completed = result.wait_for(Option::is_some).await.map_err(|_| {
            Unusable::new(
                FailureCause::Internal,
                "version probe stopped without a result",
            )
        })?;
        completed
            .as_ref()
            .expect("probe published a result")
            .0
            .clone()
    }
}

impl Slot {
    fn reusable(&self, reuse: Reuse) -> bool {
        match self.result.borrow().as_ref() {
            None => self.result.has_changed().is_ok(),
            Some(_) if reuse == Reuse::Running => false,
            Some((Ok(_), _)) => true,
            Some((Err(why), completed)) => {
                completed.elapsed()
                    < match why.cause {
                        FailureCause::TookTooLong => NO_ANSWER_TTL,
                        _ => FAILURE_TTL,
                    }
            }
        }
    }
}

/// The versions of the Nodes that a Pi may run on, each asked once while its file is the same.
#[derive(Default)]
pub(super) struct Nodes(Mutex<HashMap<PathBuf, (FileStamp, String)>>);

impl Nodes {
    pub(super) async fn version(&self, node: &Path) -> ProbeResult {
        let stamp = FileStamp::read(node)
            .map_err(|why| doesnt_start(format!("{}: {why}", node.display())))?;
        let known = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(node)
            .filter(|(then, _)| *then == stamp)
            .map(|(_, version)| version.clone());
        if let Some(version) = known {
            return Ok(version);
        }
        let version = harness_install::node_version(node, scratch()?.path()).await?;
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(node.to_owned(), (stamp, version.clone()));
        Ok(version)
    }
}

fn scratch() -> Result<tempfile::TempDir, Unusable> {
    tempfile::tempdir().map_err(|why| {
        Unusable::new(
            FailureCause::of_io(&why, FailureCause::Internal),
            format!("version probe needs a private folder: {why}"),
        )
    })
}

async fn run(harness: Harness, path: &Path, node: Option<&Path>) -> ProbeResult {
    let scratch = scratch()?;
    harness_install::reported(harness, path, scratch.path(), node)
        .await
        .map_err(Unusable::from)
}

fn doesnt_start(reason: String) -> Unusable {
    Unusable::new(FailureCause::DoesntStart, reason)
}
