//! One control connection, and the bounded resume of an announced replacement.
use super::*;
#[cfg(not(windows))]
use crate::runner::daemon_upgrade::Upgrade;
use crate::{config::LaunchConfig, drain::Drain};
use std::{future::Future, path::Path};
use subc_client_rs::ModuleStream;
#[cfg(not(windows))]
use tokio::time::Instant;
use tokio::{sync::watch, task::JoinHandle};

pub(super) const LIVE_UPGRADE: bool = cfg!(any(target_os = "linux", target_os = "macos"));
#[cfg(not(windows))]
const RETRY_INTERVAL: Duration = Duration::from_millis(100);

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests;

#[cfg(not(windows))]
pub(super) struct Notice {
    signal: Arc<Upgrade>,
    deadline: std::sync::OnceLock<Instant>,
}

#[cfg(not(windows))]
impl Notice {
    fn new(signal: Arc<Upgrade>) -> Self {
        Self {
            signal,
            deadline: Default::default(),
        }
    }

    pub(super) fn record(&self, reconnect_by_ms: u64) {
        let remaining = Duration::from_millis(reconnect_by_ms.saturating_sub(crate::now().0));
        let now = Instant::now();
        if self
            .deadline
            .set(now.checked_add(remaining).unwrap_or(now))
            .is_ok()
        {
            self.signal.raise();
        }
    }

    fn deadline(&self) -> Option<Instant> {
        self.deadline.get().copied()
    }
}

pub(super) struct Connection {
    pub tx: mpsc::Sender<Frame>,
    pub replies: Arc<config_gate::Replies>,
    pub task: JoinHandle<Result<(), Error>>,
    #[cfg(not(windows))]
    notice: Arc<Notice>,
}

impl Connection {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start(
        stream: Box<dyn ModuleStream>,
        _ack: &ModuleHelloAckBody,
        health: Arc<Health>,
        management: Arc<harness_ops::StatusReader>,
        serving: watch::Receiver<Serving>,
        personal: crate::personal::Access,
        drain: Arc<Drain>,
        claims: Option<Arc<registration::Claims>>,
        #[cfg(not(windows))] signal: Arc<Upgrade>,
        tx: mpsc::Sender<Frame>,
        mut rx: mpsc::Receiver<Frame>,
    ) -> Result<Self, Error> {
        let (reader, mut writer) = tokio::io::split(stream);
        #[cfg(all(feature = "runner-crash-hooks", debug_assertions, unix))]
        let mut reader =
            control_close_hook::Reader::new(reader, module_data_root(&storage_descriptor(_ack)?)?);
        #[cfg(not(all(feature = "runner-crash-hooks", debug_assertions, unix)))]
        let mut reader = reader;
        let replies = Arc::new(config_gate::Replies::default());
        let scope_connection = _ack
            .subc_capabilities
            .iter()
            .any(|name| name == crate::personal::SCOPE_CAPABILITY)
            .then(|| {
                // Claims are rebound during an upgrade. Scope writes must instead stay
                // on the exact connection whose HELLO advertised personal scopes.
                Arc::new(crate::personal::scopes::Connection::new(
                    Arc::new(registration::Claims::new_at(tx.clone(), 1 << 60)),
                    _ack,
                ))
            });
        #[cfg(not(windows))]
        let notice = Arc::new(Notice::new(signal));
        let work = {
            let (tx, replies) = (tx.clone(), replies.clone());
            #[cfg(not(windows))]
            let notice = notice.clone();
            async move {
                let result = tokio::select! {
                    biased;
                     result = serve_control(
                         &mut reader, &tx, health.clone(), serving, personal, scope_connection, &drain, claims.clone(), Some(&replies),
                         Some(management),
                         #[cfg(not(windows))]
                         LIVE_UPGRADE.then_some(&*notice),
                     ) => result,
                    result = async {
                        while let Some(frame) = rx.recv().await {
                            write_out(&mut writer, &frame).await?;
                        }
                        Ok(())
                    } => result,
                };
                // Requests and subscriptions belong to the old reader, and a pending claim
                // must fail before the next connection is permitted to install its sender.
                if let Some(claims) = claims {
                    claims.close();
                }
                health.connected(false);
                result
            }
        };
        #[cfg(test)]
        let work = crate::causes::inherit_for_test(work);
        let task = tokio::spawn(work);
        Ok(Self {
            tx,
            replies,
            task,
            #[cfg(not(windows))]
            notice,
        })
    }

    #[cfg(not(windows))]
    pub(super) fn reconnect_by(&self) -> Option<Instant> {
        self.notice.deadline()
    }
}

async fn write_out(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    frame: &Frame,
) -> Result<(), Error> {
    tokio::time::timeout(WRITE_TIMEOUT, write_frame(writer, frame))
        .await
        .map_err(|_| "the daemon took no frame for too long")??;
    Ok(())
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn load_settings(
    tx: &mpsc::Sender<Frame>,
    replies: &config_gate::Replies,
    ack: &ModuleHelloAckBody,
    root: &Path,
    deployment: &Path,
    user: &Path,
) -> Result<config_gate::Loaded, Error> {
    if config_gate::enabled(ack) {
        replies.load(tx, root, deployment, user).await
    } else {
        Ok(config_gate::Loaded {
            config: LaunchConfig::read(root, deployment, user)?,
            report: None,
            unapproved: None,
        })
    }
}

#[cfg(not(windows))]
pub(super) async fn resume(
    path: &Path,
    manifest: &ModuleManifest,
    token: Option<&str>,
    deadline: Instant,
) -> Option<(Box<dyn ModuleStream>, ModuleHelloAckBody)> {
    let token = token?;
    let attempts = async {
        loop {
            let next = Instant::now() + RETRY_INTERVAL;
            match resume_attempt(path, manifest.clone(), token).await {
                Ok(accepted) => return Some(accepted),
                Err(error)
                    if error.downcast_ref::<HelloRefused>().is_some_and(|refused| {
                        !subc_protocol::error_codes::is_retryable_resume_hello(&refused.0)
                    }) =>
                {
                    tracing::info!(target: "lifecycle", "the daemon refused control connection resume");
                    return None;
                }
                // No failed handshake body is logged: a daemon could echo the credential.
                Err(_) => tokio::time::sleep_until(next).await,
            }
        }
    };
    tokio::select! {
        biased;
        () = tokio::time::sleep_until(deadline) => None,
        resumed = attempts => resumed,
    }
}

#[cfg(not(windows))]
async fn resume_attempt(
    path: &Path,
    manifest: ModuleManifest,
    token: &str,
) -> Result<(Box<dyn ModuleStream>, ModuleHelloAckBody), Error> {
    let mut stream = connect_local(path).await?;
    let ack = handshake_manifest(&mut stream, None, manifest, Some(token.to_owned())).await?;
    Ok((stream, ack))
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
async fn connect_local(path: &Path) -> Result<Box<dyn ModuleStream>, Error> {
    let read = connection_file::read_for_client_with_local_endpoint(path)?;
    let Some(connection_file::LocalEndpoint::Unix { path }) = read.local_endpoint else {
        return Err("the daemon connection file has no local Unix socket".into());
    };
    let mut stream = tokio::net::UnixStream::connect(path).await?;
    authenticate_client(&mut stream, &read.info, Duration::from_secs(2)).await?;
    Ok(Box::new(stream))
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
async fn connect_local(_path: &Path) -> Result<Box<dyn ModuleStream>, Error> {
    Err("this platform does not support a local resume connection".into())
}

/// The result of the last connection and whether an announced resume failed.
pub(super) struct End {
    pub result: Result<(), Error>,
    pub restart: bool,
}

pub(super) struct Control<'a> {
    #[cfg(not(windows))]
    path: &'a Path,
    #[cfg(not(windows))]
    manifest: ModuleManifest,
    root: &'a Path,
    deployment: &'a Path,
    user: &'a Path,
    health: Arc<Health>,
    // Install jobs belong to the module process, not to the wire that admitted them.
    #[cfg(not(windows))]
    management: Arc<harness_ops::StatusReader>,
    #[cfg(not(windows))]
    drain: Arc<Drain>,
    #[cfg(not(windows))]
    serving: watch::Sender<Serving>,
    #[cfg(not(windows))]
    personal: crate::personal::Access,
    #[cfg(not(windows))]
    claims: Option<Arc<registration::Claims>>,
    #[cfg(not(windows))]
    asker: Option<Arc<scope_describe::Asker>>,
    #[cfg(not(windows))]
    signal: Arc<Upgrade>,
    ack: ModuleHelloAckBody,
    wire: Connection,
    pending_report: Option<subc_protocol::config::ConfigAppliedRequest>,
}

impl<'a> Control<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        #[cfg(not(windows))] path: &'a Path,
        #[cfg(not(windows))] manifest: ModuleManifest,
        root: &'a Path,
        deployment: &'a Path,
        user: &'a Path,
        stream: Box<dyn ModuleStream>,
        ack: ModuleHelloAckBody,
        health: Arc<Health>,
        management: Arc<harness_ops::StatusReader>,
        drain: Arc<Drain>,
        serving: watch::Sender<Serving>,
        personal: crate::personal::Access,
        scopes: &crate::scope_epochs::ScopeEpochs,
        #[cfg(not(windows))] signal: Arc<Upgrade>,
        adopted: bool,
    ) -> Result<Self, Error> {
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        let claims = if adopted {
            // Consumers depend on this process-wide owner; only its wire is replaced.
            let claims = Arc::new(registration::Claims::new(tx.clone()));
            subc_client_rs::registration::install_claim_minter(claims.clone())?;
            Some(claims)
        } else {
            None
        };
        let asker = claims
            .as_ref()
            .map(|claims| Arc::new(scope_describe::Asker::new(claims.clone(), &ack)));
        if let Some(asker) = &asker {
            scopes.ask_through(asker.clone());
        }
        super::daemon_features::record(&ack, &health);
        health.connected(true);
        let wire = Connection::start(
            stream,
            &ack,
            health.clone(),
            management.clone(),
            serving.subscribe(),
            personal.clone(),
            Arc::clone(&drain),
            claims.clone(),
            #[cfg(not(windows))]
            signal.clone(),
            tx,
            rx,
        )?;
        Ok(Self {
            #[cfg(not(windows))]
            path,
            #[cfg(not(windows))]
            manifest,
            root,
            deployment,
            user,
            health,
            #[cfg(not(windows))]
            management,
            #[cfg(not(windows))]
            drain,
            #[cfg(not(windows))]
            serving,
            #[cfg(not(windows))]
            personal,
            #[cfg(not(windows))]
            claims,
            #[cfg(not(windows))]
            asker,
            #[cfg(not(windows))]
            signal,
            ack,
            wire,
            pending_report: None,
        })
    }

    pub(super) async fn initial_settings(
        &mut self,
    ) -> Result<Result<config_gate::Loaded, Error>, End> {
        loop {
            let ended = tokio::select! {
                result = &mut self.wire.task => result,
                loaded = load_settings(&self.wire.tx, &self.wire.replies, &self.ack, self.root, self.deployment, self.user) => {
                    return Ok(loaded.map(|mut loaded| {
                        self.pending_report = loaded.report.take();
                        loaded
                    }));
                }
            };
            self.after_end(ended, None).await?;
        }
    }

    /// Keep polling the one process startup future after replacing the wire it ran beside.
    /// `config` is `None` while the start has no settings yet.
    pub(super) async fn through_start<T>(
        &mut self,
        config: Option<&LaunchConfig>,
        future: impl Future<Output = T>,
    ) -> Result<T, End> {
        tokio::pin!(future);
        loop {
            let ended = tokio::select! {
                result = &mut self.wire.task => result,
                started = &mut future => return Ok(started),
            };
            self.after_end(ended, config.map(|config| (config, None)))
                .await?;
        }
    }

    pub(super) async fn report_startup(
        &mut self,
        config: &LaunchConfig,
        ready: bool,
    ) -> Result<(), End> {
        let Some(mut report) = self.pending_report.take() else {
            return Ok(());
        };
        if !ready {
            config_gate::not_ready(&mut report);
        }
        let ended = tokio::select! {
            result = &mut self.wire.task => result,
            result = self.wire.replies.report(&self.wire.tx, &report) => {
                if let Err(error) = result {
                    self.health.settings(
                        Some(error.to_string()),
                        "The runner couldn't report its settings status to the daemon",
                        Vec::new(),
                        None,
                    );
                }
                return Ok(());
            }
        };
        self.after_end(ended, Some((config, Some(ready)))).await
    }

    pub(super) async fn wait(&mut self, config: Option<(&LaunchConfig, bool)>) -> End {
        loop {
            let replies = self.wire.replies.clone();
            let ended = tokio::select! {
                ended = &mut self.wire.task => ended,
                () = replies.hinted(), if config.is_some() => {
                    let (config, _) = config.expect("checked by the branch");
                    match self.look_at_settings_again(config).await {
                        Ok(()) => continue,
                        Err(ended) => ended,
                    }
                }
            };
            if let Err(end) = self
                .after_end(ended, config.map(|(config, ready)| (config, Some(ready))))
                .await
            {
                return end;
            }
        }
    }

    /// The daemon says that the view of the settings changed. What applies while the module
    /// runs is taken here. A change of anything else makes the daemon start a new process, so
    /// the rest of the view should be what this one runs with, as when the person turns
    /// Settings protection on. The daemon waits for the answer, and takes a view without one
    /// for refused. `Err` when the connection ended meanwhile.
    async fn look_at_settings_again(
        &mut self,
        config: &LaunchConfig,
    ) -> Result<(), Result<Result<(), Error>, tokio::task::JoinError>> {
        let loaded = tokio::select! {
            ended = &mut self.wire.task => return Err(ended),
            loaded = load_settings(&self.wire.tx, &self.wire.replies, &self.ack, self.root, self.deployment, self.user) => loaded,
        };
        let loaded = match loaded {
            Ok(loaded) => loaded,
            Err(error) => {
                tracing::warn!(target: "settings", %error, "the changed settings couldn't be read; the running ones stay");
                return Ok(());
            }
        };
        let taken = take_live(config, &loaded);
        let Some(mut report) = loaded.report else {
            return Ok(());
        };
        if !taken {
            tracing::warn!(target: "settings", generation = report.generation,
                "the daemon offered other settings to a running module; they need a new start");
            config_gate::not_applied(&mut report, "these settings need a new start of the module");
        }
        let reported = tokio::select! {
            ended = &mut self.wire.task => return Err(ended),
            reported = self.wire.replies.report(&self.wire.tx, &report) => reported,
        };
        match reported {
            Ok(()) if report.result.is_ack() => {
                tracing::info!(target: "settings", generation = report.generation, "the approved settings are the ones this process runs with");
                // A start without approved settings said so on health; they are approved now.
                let warnings = loaded.config.warnings.iter();
                let warnings =
                    warnings.map(|warning| format!("{}: {}", warning.pointer, warning.reason));
                self.health.settings(None, "", warnings.collect(), None);
            }
            Ok(()) => {}
            Err(error) => {
                tracing::warn!(target: "settings", %error, "the answer to the approved settings didn't arrive");
            }
        }
        Ok(())
    }

    #[cfg(windows)]
    async fn after_end(
        &mut self,
        ended: Result<Result<(), Error>, tokio::task::JoinError>,
        _settings: Option<(&LaunchConfig, Option<bool>)>,
    ) -> Result<(), End> {
        // The daemon replaces the module process on Windows, not just its wire.
        self.health.connected(false);
        Err(End {
            result: ended.map_err(Error::from).and_then(|result| result),
            restart: false,
        })
    }

    #[cfg(not(windows))]
    async fn after_end(
        &mut self,
        ended: Result<Result<(), Error>, tokio::task::JoinError>,
        settings: Option<(&LaunchConfig, Option<bool>)>,
    ) -> Result<(), End> {
        self.health.connected(false);
        let result = ended.map_err(Error::from).and_then(|result| result);
        let Some(deadline) = self
            .wire
            .reconnect_by()
            .filter(|_| self.drain.notice().is_none())
        else {
            if self.wire.reconnect_by().is_some() {
                self.signal.stop();
            }
            return Err(End {
                result,
                restart: false,
            });
        };
        tracing::info!(target: "lifecycle", "the daemon announced an upgrade; resuming its control connection");
        match tokio::time::timeout_at(deadline, self.reopen(deadline, settings)).await {
            Ok(Ok(())) => (),
            stopped => {
                self.signal.stop();
                return Err(End {
                    result: stopped.ok().and_then(Result::err).unwrap_or(Ok(())),
                    restart: true,
                });
            }
        }
        self.signal.clear();
        Ok(())
    }

    #[cfg(not(windows))]
    async fn reopen(
        &mut self,
        deadline: Instant,
        settings: Option<(&LaunchConfig, Option<bool>)>,
    ) -> Result<(), Result<(), Error>> {
        let Some((stream, ack)) = resume(
            self.path,
            &self.manifest,
            self.ack.resume_token.as_deref(),
            deadline,
        )
        .await
        else {
            return Err(Ok(()));
        };
        if self.ack.storage != ack.storage {
            return Err(Err("daemon storage changed during the upgrade".into()));
        }
        let saved = self.serving.send_replace(Serving::Starting);
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        if let Some(claims) = &self.claims {
            claims.replace(tx.clone());
        }
        if let Some(asker) = &self.asker {
            asker.connected(&ack);
        }
        super::daemon_features::record(&ack, &self.health);
        self.health.connected(true);
        self.wire = Connection::start(
            stream,
            &ack,
            self.health.clone(),
            self.management.clone(),
            self.serving.subscribe(),
            self.personal.clone(),
            self.drain.clone(),
            self.claims.clone(),
            self.signal.clone(),
            tx,
            rx,
        )
        .map_err(Err)?;
        self.ack = ack;
        self.pending_report = None;
        if let Some((retained, ready)) = settings {
            let loaded = tokio::select! {
                result = &mut self.wire.task => return Err(result.map_err(Error::from).and_then(|result| result)),
                loaded = load_settings(&self.wire.tx, &self.wire.replies, &self.ack, self.root, self.deployment, self.user) => loaded.map_err(Err)?,
            };
            let matches = retained.same_settings(&loaded.config);
            take_live(retained, &loaded);
            if !matches {
                tracing::info!(target: "settings", "settings changed during the daemon upgrade; restarting the runner to apply them");
            }
            if let Some(mut report) = loaded.report {
                if !matches {
                    config_gate::not_applied(
                        &mut report,
                        "settings changed during the daemon upgrade",
                    );
                } else if ready == Some(false) {
                    config_gate::not_ready(&mut report);
                }
                if ready.is_some() || !matches {
                    tokio::select! {
                        result = &mut self.wire.task => return Err(result.map_err(Error::from).and_then(|result| result)),
                        result = self.wire.replies.report(&self.wire.tx, &report) => result.map_err(Err)?,
                    }
                } else {
                    self.pending_report = Some(report);
                }
            }
            if !matches {
                return Err(Ok(()));
            }
        }
        self.serving.send_replace(saved);
        Ok(())
    }
}

/// Take what applies while the module runs from settings that were read again. `false` when
/// something else in them differs, which needs a new start; then nothing is taken, because
/// that start takes all of it. Built-in defaults, which stand in for settings that nobody
/// approved, take nothing from the person's running choices either.
fn take_live(running: &LaunchConfig, loaded: &config_gate::Loaded) -> bool {
    if running.settings.needs_a_start_for(&loaded.config.settings) {
        return false;
    }
    if loaded.unapproved.is_none() {
        running
            .personal
            .set(loaded.config.settings.personal_apps.clone());
    }
    true
}

#[cfg(test)]
mod slow_daemon {
    use super::*;
    use tokio::io::{AsyncReadExt, DuplexStream};

    /// Write one large frame to a daemon that takes 8 KiB every `pause`.
    async fn written(pause: Duration) -> Result<(), Error> {
        let frame = Frame::build(FrameType::Response, flags(), 7, 1, 1, vec![b' '; 512 << 10]);
        let (mut writer, mut daemon): (DuplexStream, _) = tokio::io::duplex(8192);
        let reading = tokio::spawn(async move {
            let mut part = [0; 8192];
            while daemon.read(&mut part).await.is_ok_and(|read| read > 0) {
                tokio::time::sleep(pause).await;
            }
        });
        let result = write_out(&mut writer, &frame.unwrap()).await;
        reading.abort();
        result
    }

    #[tokio::test(start_paused = true)]
    async fn a_daemon_on_an_overloaded_computer_keeps_its_connection() {
        written(Duration::from_millis(500)).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_daemon_that_takes_nothing_for_minutes_is_lost() {
        let lost = written(Duration::from_secs(600)).await.unwrap_err();
        assert!(lost.to_string().contains("took no frame"), "{lost}");
    }
}
