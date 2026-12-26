//! The program an Antigravity process is started from, and what is read from it.
use super::super::descriptor::{self, Decoder, Releases};
use super::super::layouts::Layouts;
use super::*;
use crate::harness_discovery::DiscoverableHarness;
use crate::harness_install::VersionPin;
use crate::harness_ops::FileStamp;
use crate::harness_programs::{Following, NotStarted, Programs};
use crate::runner::program_refusal::{NoProgram, ProgramCheck};
use crate::runner::serves::{Absent, NoList};

const AGENT: DiscoverableHarness = DiscoverableHarness::Antigravity;

/// Where this host's program comes from.
pub(super) enum Source {
    /// `config.json` names it, and it has to be a release this build knows. It is read
    /// once, since only a restart changes the configuration.
    Configured(Config, OnceCell<(String, Arc<Decoder>)>),
    /// The copy on this computer when a process starts, with the last one read.
    Installed(Arc<Programs>, LastRead),
}

#[derive(Default)]
pub(super) struct LastRead {
    program: Mutex<Option<Loaded>>,
    /// Held while a copy is read, so that chats which start together after an update read it
    /// once between them.
    reading: AsyncMutex<()>,
}

/// A copy that was read. The file is several hundred megabytes, so it is read again only
/// when it changed.
#[derive(Clone)]
pub(super) struct Loaded {
    path: PathBuf,
    stamp: FileStamp,
    version: String,
    sha256: String,
    decoder: Arc<Decoder>,
}

/// The program for one process.
pub(in crate::antigravity) struct Program {
    pub path: PathBuf,
    pub version: String,
    pub sha256: String,
    pub decoder: Arc<Decoder>,
    pub pin: Option<VersionPin>,
}

/// Why a process wasn't started.
pub(in crate::antigravity) enum NoStart {
    /// The person has to install or update the program first.
    Missing(NoProgram),
    Failed(String),
    Unavailable(String),
}

impl NoStart {
    /// The answer to a launch.
    pub fn reply(self) -> Value {
        match self {
            Self::Missing(missing) => missing.launch_reply(HARNESS),
            Self::Failed(why) | Self::Unavailable(why) => refused(why),
        }
    }
}

impl From<NoStart> for String {
    fn from(why: NoStart) -> Self {
        match why {
            NoStart::Missing(missing) => missing.refusal(HARNESS).message,
            NoStart::Failed(why) | NoStart::Unavailable(why) => why,
        }
    }
}

impl From<String> for NoStart {
    fn from(why: String) -> Self {
        Self::Failed(why)
    }
}

impl Source {
    pub fn configured(config: Config) -> Self {
        Self::Configured(config, OnceCell::new())
    }
}

impl AntigravityHost {
    /// A host that runs whichever Antigravity this computer has when a process starts.
    pub(crate) fn installed(ledger: SharedLedger, programs: Arc<Programs>) -> Arc<Self> {
        let root = programs.root().to_owned();
        Self::with_source(
            ledger,
            Source::Installed(programs, LastRead::default()),
            &root,
        )
    }

    pub(in crate::antigravity) fn layouts(&self) -> Layouts {
        Layouts::new(&self.root)
    }

    /// Whether the agent's model requests go through the module's gateway.
    pub(super) fn uses_gateway(&self) -> bool {
        match &self.source {
            Source::Configured(config, _) => config.gateway,
            Source::Installed(..) => true,
        }
    }

    /// The program for a process started now.
    pub(in crate::antigravity) async fn program(&self) -> Result<Program, NoStart> {
        self.program_of(Releases::Any).await
    }

    /// The version of the program a process would be started from now, without reading it.
    pub(in crate::antigravity) async fn installed_version(&self) -> Result<Option<String>, String> {
        match &self.source {
            Source::Configured(config, _) => Ok(Some(config.version.clone())),
            Source::Installed(programs, _) => match programs.available(AGENT).await {
                Ok(version) => Ok(Some(version)),
                Err(why @ NoProgram::NoAnswer(_)) => Err(why.refusal(HARNESS).message),
                Err(_) => Ok(None),
            },
        }
    }

    /// The program that was read last: its SHA-256 and what it describes.
    pub(in crate::antigravity) fn read_program(&self) -> Option<(String, Arc<Decoder>)> {
        match &self.source {
            Source::Configured(_, loaded) => loaded.get().cloned(),
            Source::Installed(_, last) => last
                .program
                .lock()
                .unwrap()
                .as_ref()
                .map(|loaded| (loaded.sha256.clone(), loaded.decoder.clone())),
        }
    }

    /// The program that writes a moved chat's steps. They are written in the form of the
    /// releases this build knows, so another release isn't given any.
    pub(super) async fn known_program(&self) -> Result<Program, NoStart> {
        self.program_of(Releases::Known).await
    }

    async fn program_of(&self, releases: Releases) -> Result<Program, NoStart> {
        let layouts = self.layouts();
        match &self.source {
            Source::Configured(config, loaded) => {
                let (sha256, decoder) = loaded
                    .get_or_try_init(|| {
                        let config = config.clone();
                        read(config.executable, config.version, Releases::Known, layouts)
                    })
                    .await?
                    .clone();
                Ok(Program {
                    path: config.executable.clone(),
                    version: config.version.clone(),
                    sha256,
                    decoder,
                    pin: None,
                })
            }
            Source::Installed(programs, last) => {
                let found = programs.launch(AGENT).await.map_err(|why| match why {
                    NotStarted::Missing(missing) => NoStart::Missing(missing),
                    NotStarted::Unanswered(why) => NoStart::Unavailable(why.reason),
                })?;
                let stamp = |path: &Path| {
                    FileStamp::read(path)
                        .map_err(|why| NoStart::Unavailable(format!("{}: {why}", path.display())))
                };
                let _reading = last.reading.lock().await;
                let before = stamp(&found.path)?;
                let kept = last.program.lock().unwrap().clone().filter(|kept| {
                    releases == Releases::Any
                        && kept.path == found.path
                        && kept.stamp == before
                        && kept.version == found.version
                });
                let loaded = match kept {
                    Some(kept) => kept,
                    None => {
                        let (sha256, decoder) =
                            read(found.path.clone(), found.version.clone(), releases, layouts)
                                .await?;
                        // An update can write over the file while it is read.
                        if stamp(&found.path)? != before {
                            return Err(NoStart::Unavailable(
                                "Antigravity was replaced while it was read; try again".into(),
                            ));
                        }
                        let loaded = Loaded {
                            path: found.path,
                            stamp: before,
                            version: found.version,
                            sha256,
                            decoder,
                        };
                        *last.program.lock().unwrap() = Some(loaded.clone());
                        loaded
                    }
                };
                Ok(Program {
                    path: loaded.path,
                    version: loaded.version,
                    sha256: loaded.sha256,
                    decoder: loaded.decoder,
                    pin: found.pin,
                })
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn decoder(&self) -> Result<(String, Arc<Decoder>), String> {
        let program = self.program().await?;
        Ok((program.sha256, program.decoder))
    }

    /// The models served now, for one that is asked for by name. Work without a program is
    /// refused before this is asked. A process whose program was removed meanwhile runs on,
    /// so the newest release this build knows answers for it.
    pub(super) async fn served_now(&self) -> crate::antigravity::route::Served {
        match &self.source {
            Source::Configured(config, _) => crate::antigravity::served(&config.version),
            Source::Installed(programs, _) => {
                let version = programs.available(AGENT).await;
                crate::antigravity::served(
                    version.as_deref().unwrap_or(super::super::PINNED_VERSION),
                )
            }
        }
    }

    /// See [`Host::program_refusal`]: nothing is refused that the chat's own process takes.
    pub(super) fn program_check<'a>(&'a self, key: Option<&str>) -> Option<ProgramCheck<'a>> {
        let Source::Installed(programs, _) = &self.source else {
            return None;
        };
        let session = key.and_then(|key| self.sessions.lock().unwrap().get(key).cloned());
        if session.is_some_and(|session| session.runs()) {
            return None;
        }
        Some(Box::pin(
            async move { programs.available(AGENT).await.err() },
        ))
    }

    /// Publish the models routing may pick for this host: none while no program can run.
    /// The answer is kept current for as long as the returned guard lives.
    pub(crate) fn publish_models(&self, runner: &Arc<Runner>) -> Option<[Following; 2]> {
        let list = |version: &str| {
            crate::antigravity::served(version)
                .into_iter()
                .map(|(provider, models)| crate::runner::serves::explicit_models(provider, models))
                .collect()
        };
        match &self.source {
            Source::Configured(config, _) => {
                runner.serves.replace(HARNESS, Some(list(&config.version)));
                None
            }
            Source::Installed(programs, _) => {
                let serves = runner.serves.clone();
                let company = self.company_settings_path();
                let publish = programs.on_change(AGENT, move |found| match found {
                    // Every start would be refused, so routing shouldn't choose Antigravity.
                    Ok(_) if crate::antigravity::company::check(&company).is_err() => {
                        serves.withdraw(HARNESS, NoList::Absent(Absent::NotAllowed))
                    }
                    Ok(version) => serves.replace(HARNESS, Some(list(version))),
                    Err(why) => serves.withdraw(HARNESS, why.into()),
                });
                Some([publish, programs.follow(AGENT)])
            }
        }
    }
}

async fn read(
    path: PathBuf,
    version: String,
    releases: Releases,
    layouts: Layouts,
) -> Result<(String, Arc<Decoder>), NoStart> {
    tokio::task::spawn_blocking(move || descriptor::load(&path, &version, releases, &layouts))
        .await
        .map_err(|error| NoStart::Unavailable(error.to_string()))?
        .map_err(|error| match error.kind() {
            std::io::ErrorKind::InvalidData | std::io::ErrorKind::NotFound => {
                NoStart::Failed(error.to_string())
            }
            _ => NoStart::Unavailable(error.to_string()),
        })
}

impl Session {
    /// Whether its agent runs, or is just being started or stopped.
    pub(super) fn runs(&self) -> bool {
        match self.live.try_lock() {
            Ok(live) => live.as_ref().is_some_and(|live| {
                live.process
                    .try_lock()
                    .map_or(true, |process| process.is_some())
            }),
            Err(_) => true,
        }
    }
}
