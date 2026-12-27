use std::{cmp::Ordering, path::Path, time::Duration};

use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::{Ask, CurrentList, State, StatusReader, StatusRow, StatusRows, PERSON};
use crate::{
    causes::{self, HarnessCause},
    config::HarnessPaths,
    harness_discovery::{DiscoverableHarness, SearchPaths, SelectionMode, Unusable},
    harness_install::{
        program, ArtifactPlatform, DownloadProgress, ErrorCode, FailureCause, InstallError,
        InstallTarget, JobState,
    },
    harness_versions::{compare_versions, DefaultRefusal, Document, ListError},
    opencode2::installed::{follow::STORES, own::SIGN_INS},
    runner::Refusal,
};

/// How long an install waits for the version list when none is there.
pub(super) const LIST_WAIT: Duration = Duration::from_secs(20);

/// How long after a try the sign-in plugins of a person's own OpenCode are downloaded again by
/// themselves: missing ones keep every chat waiting, older ones none.
const FETCH_AGAIN: Duration = Duration::from_secs(60);
const RENEW_AGAIN: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Serialize)]
pub struct Reply<T> {
    pub result: T,
}

/// Validate the raw JSON params before asking the operator to confirm an install.
/// Decoding does not read or change install or job state.
pub fn decode_mutation(params: &[u8]) -> Result<DiscoverableHarness, Refusal> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Params {
        harness: String,
    }
    let params: Params = parse_params(params)?;
    match params.harness.as_str() {
        "claude-code" => Ok(DiscoverableHarness::ClaudeCode),
        "antigravity" => Ok(DiscoverableHarness::Antigravity),
        "opencode" => Ok(DiscoverableHarness::OpenCode),
        "pi" => Ok(DiscoverableHarness::Pi),
        name => Err(refusal(
            "invalid_params",
            &format!("unknown harness {name:?}"),
        )),
    }
}

impl StatusReader {
    /// Handle `harness.status` with raw JSON params. Status does not need confirmation.
    pub async fn status(&self, params: &[u8]) -> Result<Reply<StatusRows>, Refusal> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {}

        parse_params::<Params>(params)?;
        self.read()
            .await
            .map(|result| Reply { result })
            .map_err(|why| refusal("unavailable", &why))
    }

    /// Handle `harness.install` after admission and confirmation.
    pub async fn install(&self, params: &[u8]) -> Result<Reply<StatusRow>, Refusal> {
        use cortexkit_role_llm_runner::errors::{HARNESS_BROKEN, HARNESS_NOT_INSTALLED};

        let mut search = self.search_environment();
        let mut reply = self.install_with(params, &search.paths()).await;
        // CortexKit installs no Pi of its own, so one that the person has just installed has to
        // be found: perhaps only the PATH of their terminal leads to it.
        let no_pi = decode_mutation(params)? == DiscoverableHarness::Pi
            && reply.as_ref().is_err_and(|why| {
                matches!(why.code.as_str(), HARNESS_BROKEN | HARNESS_NOT_INSTALLED)
            });
        if no_pi && self.ask_shell(&mut search, Ask::Again).await {
            reply = self.install_with(params, &search.paths()).await;
        }
        reply.map(|reply| self.marked(reply))
    }

    pub(super) async fn install_with(
        &self,
        params: &[u8],
        paths: &SearchPaths<'_>,
    ) -> Result<Reply<StatusRow>, Refusal> {
        let harness = decode_mutation(params)?;
        for store in stores(harness) {
            self.store
                .clear_failure(*store)
                .map_err(|why| store_refusal(harness, why))?;
        }
        if harness == DiscoverableHarness::Pi {
            return self.set_up_pi(paths).await;
        }

        let running = self.running(harness)?;
        let config = self
            .config_paths()
            .map_err(|why| refusal("unavailable", &why))?;
        let explicit = explicit_path(&config, harness);
        if let Some(progress) = running {
            let mut row = self.baseline(harness, explicit, paths).await;
            row.apply_job(JobState::Running(progress));
            return Ok(Reply { result: row });
        }

        let mut fetched = false;
        loop {
            let (document, now) = self.snapshot();
            let list = CurrentList {
                document: document.as_ref(),
                now,
            };
            let mut private_refusal = None;
            let mut folder = None;
            let mut row = self
                .discover_with(harness, explicit, paths, &list, || {
                    // This callback runs only after explicit and personal candidates.
                    if let Err(why) = self.check_install_paths(harness) {
                        // The refusal is what the caller gets; the row only has to fail.
                        let message = why.message.clone();
                        private_refusal = Some(why);
                        return Err(Unusable::new(FailureCause::Internal, message));
                    }
                    self.store
                        .selected(harness, SelectionMode::Status)
                        .inspect(|copy| folder = copy.as_ref().map(|copy| copy.version.clone()))
                        .map_err(|why| {
                            if matches!(
                                why.kind,
                                ErrorCode::UnsafePath | ErrorCode::InstallStateDamaged
                            ) {
                                private_refusal = Some(store_refusal(harness, why.copied()));
                            }
                            Unusable::from(why)
                        })
                })
                .await;
            let latest = self.revalidate();
            if latest.as_ref().ok().copied().flatten() != document.as_ref().map(Document::seq) {
                continue;
            }
            // A second call may have reserved the slot while this one was probing.
            if let Some(progress) = self.running(harness)? {
                row.apply_job(JobState::Running(progress));
                return Ok(Reply { result: row });
            }

            if explicit.is_some() && row.state != State::Ready {
                return Err(with_causes(
                    refusal(
                        cortexkit_role_llm_runner::errors::HARNESS_BROKEN,
                        row.reason
                            .as_deref()
                            .expect("broken explicit path has a reason"),
                    ),
                    row.causes,
                ));
            }
            if explicit.is_none()
                && harness == DiscoverableHarness::OpenCode
                && row.source == Some(PERSON)
                && matches!(row.state, State::Ready | State::NotInstalled)
            {
                return self.install_own(row, paths).await;
            }
            if explicit.is_some() || row.source == Some(PERSON) && row.state == State::Ready {
                return Ok(Reply { result: row });
            }
            if let Err(why @ ListError::Damaged(_)) = latest {
                return Err(caused_refusal(
                    "list_damaged",
                    &why.to_string(),
                    Some(HarnessCause::VersionListDamaged),
                ));
            }
            if let Some(why) = private_refusal {
                return Err(why);
            }

            // Right after the module's first start, or a start without a network, there is no
            // list yet, or one that has run out. The person is waiting for this install, so ask
            // for a newer one now.
            if !fetched && self.wants_newer_list() {
                fetched = true;
                self.list.fetch_now(LIST_WAIT).await;
                continue;
            }
            let default = match &document {
                Some(list) => {
                    let platform = ArtifactPlatform::native().map_or("", ArtifactPlatform::as_str);
                    list.eligible_default(harness.into(), platform, now)
                }
                None => Err(self.no_offers()),
            };
            if row.state == State::Ready {
                let installed = row
                    .version
                    .as_deref()
                    .expect("ready private copy has a version");
                let keep = match &default {
                    Ok(target) => {
                        keeps_installed(installed, target.version)
                            && !folder
                                .as_deref()
                                .is_some_and(|folder| target.renews_sign_ins(installed, folder))
                    }
                    Err(_) => true,
                };
                if keep {
                    return Ok(Reply { result: row });
                }
            }
            let target =
                InstallTarget::from(&default.map_err(|why| default_refusal(harness, why))?);
            self.clear_damaged(harness, harness, &target).await?;
            self.installs_by_hand(harness);
            let progress = self
                .store
                .start_or_join(harness, target, self.list.clone())
                .map_err(|why| store_refusal(harness, why))?;
            if harness == DiscoverableHarness::OpenCode {
                self.own_opencode.need();
            }
            row.apply_job(JobState::Running(progress));
            return Ok(Reply { result: row });
        }
    }

    /// `harness.install` for Pi: set the person's own up. Nothing installs a Pi.
    async fn set_up_pi(&self, paths: &SearchPaths<'_>) -> Result<Reply<StatusRow>, Refusal> {
        let row = self.pi_now(paths).await?;
        if row.state == State::Ready {
            return Ok(Reply { result: row });
        }
        let usable = row.source == Some("person")
            && matches!(row.state, State::NotInstalled | State::Installing);
        if !usable {
            let causes = row.refusal_causes();
            return Err(match row.reason {
                Some(why) => with_causes(refusal(
                    cortexkit_role_llm_runner::errors::HARNESS_BROKEN,
                    &why,
                ), causes),
                None => caused_refusal(
                    cortexkit_role_llm_runner::errors::HARNESS_NOT_INSTALLED,
                    &format!(
                        "Pi isn't installed on this computer. CortexKit uses the one you install: npm install -g {}",
                        crate::pi_program::find::PACKAGE
                    ),
                    Some(HarnessCause::PiFromNpmNeeded),
                ),
            });
        }
        let pi = self
            .pi_set_up()
            .ok_or_else(|| refusal("unavailable", "Pi can't be set up here"))?;
        let started = !pi.asking();
        pi.install()
            .map_err(|why| store_refusal(DiscoverableHarness::Pi, why))?;
        let mut row = row;
        if started {
            // As the row stood, so the reply doesn't depend on how far the work already is.
            row.apply_job(JobState::Running(DownloadProgress {
                received_bytes: 0,
                total_bytes: row.download_bytes,
            }));
        }
        Ok(Reply { result: row })
    }

    /// Set up the person's own OpenCode, which `row` describes. The program is there, so at
    /// most its sign-in plugins are downloaded.
    async fn install_own(
        &self,
        mut row: StatusRow,
        paths: &SearchPaths<'_>,
    ) -> Result<Reply<StatusRow>, Refusal> {
        let version = row.version.clone().unwrap_or_default();
        let plugins = match self.store.selected(SIGN_INS, SelectionMode::Status) {
            // Damaged ones are downloaded again, like missing ones.
            Err(why) if why.kind == ErrorCode::Conflict => {
                if let Ok(target) = self.listed_sign_ins(&version) {
                    self.clear_damaged(DiscoverableHarness::OpenCode, SIGN_INS, &target)
                        .await?;
                }
                None
            }
            plugins => plugins.map_err(|why| store_refusal(DiscoverableHarness::OpenCode, why))?,
        };
        let progress = match plugins {
            Some(_) => {
                self.renew_sign_ins(&version);
                None
            }
            None => Some(self.fetch_sign_ins(&version).await?),
        };
        if self.own_opencode.need() {
            // The servers may start now.
            self.store.announce();
        }
        match progress {
            Some(progress) => row.apply_job(JobState::Running(progress)),
            None => {
                row = self
                    .baseline(DiscoverableHarness::OpenCode, None, paths)
                    .await
            }
        }
        Ok(Reply { result: row })
    }

    /// Make room for `target` in `store` where a damaged copy of it lies. OpenCode's idle servers
    /// run from its files between turns, and stop for this as for a removal.
    async fn clear_damaged(
        &self,
        harness: DiscoverableHarness,
        store: DiscoverableHarness,
        target: &InstallTarget,
    ) -> Result<(), Refusal> {
        let cleared = self.store.clear_damaged(store, target);
        let in_use = matches!(&cleared, Err(why) if why.kind == ErrorCode::Busy);
        let Some(host) = self.servers(harness).filter(|_| in_use) else {
            return cleared.map_err(|why| store_refusal(harness, why));
        };
        let _let_go = host
            .let_go()
            .await
            .map_err(|_| store_refusal(harness, InstallError::in_use(harness)))?;
        self.store
            .clear_damaged(store, target)
            .map_err(|why| store_refusal(harness, why))
    }

    async fn pi_now(&self, paths: &SearchPaths<'_>) -> Result<StatusRow, Refusal> {
        let config = self
            .config_paths()
            .map_err(|why| refusal("unavailable", &why))?;
        self.rows(&config, paths)
            .await
            .map(|rows| {
                let [_, _, _, pi] = rows.harnesses;
                pi
            })
            .map_err(|why| refusal("unavailable", &why))
    }

    /// Download the listed sign-in plugins for a person's own OpenCode `version`, or join the
    /// download that runs.
    pub(crate) async fn fetch_sign_ins(&self, version: &str) -> Result<DownloadProgress, Refusal> {
        if self.wants_newer_list() {
            self.list.fetch_now(LIST_WAIT).await;
        }
        let target = self
            .listed_sign_ins(version)
            .map_err(|why| default_refusal(DiscoverableHarness::OpenCode, why))?;
        self.store
            .clear_damaged(SIGN_INS, &target)
            .and_then(|()| {
                self.store
                    .start_or_join(SIGN_INS, target, self.list.clone())
            })
            .map_err(|why| store_refusal(DiscoverableHarness::OpenCode, why))
    }

    /// Why nothing can be installed while no list is held.
    fn no_offers(&self) -> DefaultRefusal {
        self.list
            .read(|state, trust, now| state.offers(trust, now).err())
            .unwrap_or(DefaultRefusal::NoList)
    }

    fn listed_sign_ins(&self, version: &str) -> Result<InstallTarget, DefaultRefusal> {
        self.list.read(|state, trust, now| {
            state
                .sign_ins_for(version, trust, now)
                .map(|listed| InstallTarget::from(&listed))
        })
    }

    /// Start a download in the background when the sign-in plugins for a person's own OpenCode
    /// `version` are missing or damaged, or the list names newer ones. They're CortexKit's own
    /// parts, so nobody is asked.
    pub(crate) fn renew_sign_ins(&self, version: &str) {
        let Ok(target) = self.listed_sign_ins(version) else {
            return;
        };
        let present = match self.store.selected(SIGN_INS, SelectionMode::Status) {
            Ok(present) => present.map(|plugins| plugins.version),
            Err(why) if why.kind == ErrorCode::Conflict => None,
            Err(_) => return,
        };
        if present.as_deref() == Some(target.folder()) {
            return;
        }
        let wait = if present.is_some() {
            RENEW_AGAIN
        } else {
            FETCH_AGAIN
        };
        if !self.own_opencode.may_try(target.folder(), wait) {
            return;
        }
        let started = self.store.clear_damaged(SIGN_INS, &target).and_then(|()| {
            self.store
                .start_or_join(SIGN_INS, target, self.list.clone())
        });
        if let Err(error) = started {
            tracing::warn!(target: "opencode2", %error, "the sign-in plugins can't be downloaded");
        }
    }

    /// Fast, side-effect-free check before asking the operator to confirm a remove.
    pub fn check_remove(&self, params: &[u8]) -> Result<DiscoverableHarness, Refusal> {
        let harness = decode_mutation(params)?;
        self.check_unused(harness)?;
        Ok(harness)
    }

    fn check_unused(&self, harness: DiscoverableHarness) -> Result<(), Refusal> {
        if let Some(pi) = self
            .pi_set_up()
            .filter(|_| harness == DiscoverableHarness::Pi)
        {
            // Idle Pis stop for a removal, too.
            return pi.check_unused().map_err(|why| store_refusal(harness, why));
        }
        match self.servers(harness) {
            Some(host) if host.in_use() => Err(InstallError::in_use(harness)),
            // Idle servers stop for a removal, so what they hold doesn't count.
            Some(_) => stores(harness)
                .iter()
                .try_for_each(|store| self.store.check_no_job(*store)),
            None => stores(harness)
                .iter()
                .try_for_each(|store| self.store.check_remove_busy(*store)),
        }
        .map_err(|why| store_refusal(harness, why))
    }

    /// The host whose servers run `harness`'s program on between turns.
    pub(super) fn servers(
        &self,
        harness: DiscoverableHarness,
    ) -> Option<std::sync::Arc<crate::opencode2::Opencode2Host>> {
        (harness == DiscoverableHarness::OpenCode)
            .then(|| self.opencode.get()?.upgrade())
            .flatten()
    }

    /// Handle `harness.remove` after admission and confirmation. The store checks job
    /// activity, pins and paths again before removing any recorded version.
    pub async fn remove(&self, params: &[u8]) -> Result<Reply<StatusRow>, Refusal> {
        self.remove_with(params, &self.search_environment().paths())
            .await
            .map(|reply| self.marked(reply))
    }

    fn marked(&self, mut reply: Reply<StatusRow>) -> Reply<StatusRow> {
        self.mark_switched_off(&mut reply.result);
        reply
    }

    pub(super) async fn remove_with(
        &self,
        params: &[u8],
        paths: &SearchPaths<'_>,
    ) -> Result<Reply<StatusRow>, Refusal> {
        self.remove_harness(decode_mutation(params)?, paths).await
    }

    pub(super) async fn remove_harness(
        &self,
        harness: DiscoverableHarness,
        paths: &SearchPaths<'_>,
    ) -> Result<Reply<StatusRow>, Refusal> {
        if harness == DiscoverableHarness::Pi {
            if let Some(pi) = self.pi_set_up() {
                pi.remove()
                    .await
                    .map_err(|why| store_refusal(harness, why))?;
            }
            return Ok(Reply {
                result: self.pi_now(paths).await?,
            });
        }
        let config = self
            .config_paths()
            .map_err(|why| refusal("unavailable", &why))?;
        for store in stores(harness) {
            self.store.stop_background(*store).await;
        }
        // Kept until the files are gone or the removal failed: no server starts before.
        let _let_go = match self.servers(harness) {
            Some(host) => Some(
                host.let_go()
                    .await
                    .map_err(|_| store_refusal(harness, InstallError::in_use(harness)))?,
            ),
            None => None,
        };
        if harness == DiscoverableHarness::OpenCode {
            // First of all: without its plugins, the person's own would fetch them again.
            self.own_opencode
                .remove()
                .map_err(|why| refusal("install_failed", &why.to_string()))?;
        }
        for store in stores(harness) {
            self.store
                .remove(*store)
                .map_err(|why| store_refusal(harness, why))?;
        }
        let result = self
            .baseline(harness, explicit_path(&config, harness), paths)
            .await;
        Ok(Reply { result })
    }

    /// The job that a person's install of `harness` joins.
    fn running(&self, harness: DiscoverableHarness) -> Result<Option<DownloadProgress>, Refusal> {
        Ok(
            match self
                .store
                .job_state(harness)
                .map_err(|why| store_refusal(harness, why))?
            {
                Some(JobState::Running(progress)) => {
                    self.store.asked_for(harness);
                    self.installs_by_hand(harness);
                    Some(progress)
                }
                _ => None,
            },
        )
    }

    fn check_install_paths(&self, harness: DiscoverableHarness) -> Result<(), Refusal> {
        if let Err(why @ ListError::Damaged(_)) = self.revalidate() {
            return Err(caused_refusal(
                "list_damaged",
                &why.to_string(),
                Some(HarnessCause::VersionListDamaged),
            ));
        }
        self.store
            .check_paths(harness)
            .map_err(|why| store_refusal(harness, why))
    }

    async fn baseline(
        &self,
        harness: DiscoverableHarness,
        explicit: Option<&Path>,
        paths: &SearchPaths<'_>,
    ) -> StatusRow {
        loop {
            let (document, now) = self.snapshot();
            let list = CurrentList {
                document: document.as_ref(),
                now,
            };
            let row = self.discover(harness, explicit, paths, &list).await;
            if self.revalidate().ok().flatten() == document.as_ref().map(Document::seq) {
                return row;
            }
        }
    }
}

pub(super) fn explicit_path(config: &HarnessPaths, harness: DiscoverableHarness) -> Option<&Path> {
    match harness {
        DiscoverableHarness::ClaudeCode => config.claude_code.as_deref(),
        DiscoverableHarness::Antigravity => config.antigravity.as_deref(),
        DiscoverableHarness::OpenCode => config.opencode.as_deref(),
        DiscoverableHarness::OpenCodeSignIns | DiscoverableHarness::Pi => None,
    }
}

/// The parts of the install store that belong to `harness`.
fn stores(harness: DiscoverableHarness) -> &'static [DiscoverableHarness] {
    match harness {
        DiscoverableHarness::ClaudeCode => &[DiscoverableHarness::ClaudeCode],
        DiscoverableHarness::Antigravity => &[DiscoverableHarness::Antigravity],
        DiscoverableHarness::OpenCode | DiscoverableHarness::OpenCodeSignIns => &STORES,
        DiscoverableHarness::Pi => &[DiscoverableHarness::Pi],
    }
}

fn keeps_installed(installed: &str, target: &str) -> bool {
    installed == target
        || matches!(
            compare_versions(target, installed),
            Some(Ordering::Equal | Ordering::Less)
        )
}

fn parse_params<T: DeserializeOwned>(params: &[u8]) -> Result<T, Refusal> {
    if params
        .iter()
        .copied()
        .find(|byte| !byte.is_ascii_whitespace())
        != Some(b'{')
    {
        return Err(refusal("invalid_params", "params must be a JSON object"));
    }
    serde_json::from_slice(params).map_err(|why| refusal("invalid_params", &why.to_string()))
}

fn refusal(code: &str, message: &str) -> Refusal {
    Refusal::new(code, message, None)
}

fn with_causes(mut refusal: Refusal, causes: Option<serde_json::Value>) -> Refusal {
    if let Some(causes) = causes {
        let detail = refusal.detail.get_or_insert_with(|| serde_json::json!({}));
        if let Some(detail) = detail.as_object_mut() {
            detail.insert("causes".into(), causes);
        }
    }
    refusal
}

fn caused_refusal(code: &str, message: &str, cause: Option<HarnessCause>) -> Refusal {
    let causes = if causes::program_enabled() {
        cause.and_then(HarnessCause::list)
    } else {
        None
    };
    with_causes(refusal(code, message), causes)
}

fn default_refusal(harness: DiscoverableHarness, why: DefaultRefusal) -> Refusal {
    caused_refusal(
        why.code(),
        &why.to_string(),
        why.harness_cause(program(harness)),
    )
}

fn store_refusal(harness: DiscoverableHarness, why: InstallError) -> Refusal {
    let code = why.code();
    let cause = why
        .fact
        .or_else(|| why.cause.program_cause(program(harness)));
    caused_refusal(code, &why.reason, cause)
}
