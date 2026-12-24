use std::{cmp::Ordering, path::Path, time::Duration};

use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::{CurrentList, State, StatusReader, StatusRow, StatusRows};
use crate::{
    config::HarnessPaths,
    harness_discovery::{DiscoverableHarness, SearchPaths, SelectionMode, Unusable},
    harness_install::{
        ArtifactPlatform, DownloadProgress, ErrorCode, FailureCause, InstallError, InstallTarget,
        JobState,
    },
    harness_versions::{compare_versions, DefaultRefusal, Document, ListError},
    runner::Refusal,
};

/// How long an install waits for the version list when none is there.
const LIST_WAIT: Duration = Duration::from_secs(20);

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
        "pi" => Err(default_refusal(DefaultRefusal::UnsupportedHarness)),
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
        self.install_with(params, &self.search_environment().paths())
            .await
    }

    pub(super) async fn install_with(
        &self,
        params: &[u8],
        paths: &SearchPaths<'_>,
    ) -> Result<Reply<StatusRow>, Refusal> {
        let harness = decode_mutation(params)?;
        self.store.clear_failure(harness).map_err(store_refusal)?;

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
                            let unusable = Unusable::new(why.cause, why.reason.clone());
                            if matches!(
                                why.kind,
                                ErrorCode::UnsafePath | ErrorCode::InstallStateDamaged
                            ) {
                                private_refusal = Some(store_refusal(why));
                            }
                            unusable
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
                return Err(refusal(
                    cortexkit_role_llm_runner::errors::HARNESS_BROKEN,
                    row.reason
                        .as_deref()
                        .expect("broken explicit path has a reason"),
                ));
            }
            if explicit.is_some() || row.source == Some("person") && row.state == State::Ready {
                return Ok(Reply { result: row });
            }
            if let Err(why @ ListError::Damaged(_)) = latest {
                return Err(refusal("list_damaged", &why.to_string()));
            }
            if let Some(why) = private_refusal {
                return Err(why);
            }

            let default = document
                .as_ref()
                .ok_or(DefaultRefusal::NoList)
                .and_then(|doc| {
                    let platform = ArtifactPlatform::native().map_or("", ArtifactPlatform::as_str);
                    doc.eligible_default(harness.into(), platform, now)
                });
            // Right after the module's first start, or a start without a network, there is no
            // list yet. The person is waiting for this install, so ask for it now.
            if matches!(default, Err(DefaultRefusal::NoList)) && !fetched {
                fetched = true;
                self.list.fetch_now(LIST_WAIT).await;
                continue;
            }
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
            let target = InstallTarget::from(&default.map_err(default_refusal)?);
            let progress = self
                .store
                .start_or_join(harness, target, self.list.clone())
                .map_err(store_refusal)?;
            row.apply_job(JobState::Running(progress));
            return Ok(Reply { result: row });
        }
    }

    /// Fast, side-effect-free check before asking the operator to confirm a remove.
    pub fn check_remove(&self, params: &[u8]) -> Result<DiscoverableHarness, Refusal> {
        let harness = decode_mutation(params)?;
        self.check_unused(harness)?;
        Ok(harness)
    }

    fn check_unused(&self, harness: DiscoverableHarness) -> Result<(), Refusal> {
        match self.servers(harness) {
            Some(host) if host.in_use() => Err(InstallError::busy()),
            // Idle servers stop for a removal, so what they hold doesn't count.
            Some(_) => self.store.check_no_job(harness),
            None => self.store.check_remove_busy(harness),
        }
        .map_err(store_refusal)
    }

    /// The host whose servers run `harness`'s program on between turns.
    fn servers(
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
        let config = self
            .config_paths()
            .map_err(|why| refusal("unavailable", &why))?;
        // Kept until the files are gone or the removal failed: no server starts before.
        let _let_go = match self.servers(harness) {
            Some(host) => Some(
                host.let_go()
                    .await
                    .map_err(|_| store_refusal(InstallError::busy()))?,
            ),
            None => None,
        };
        self.store.remove(harness).map_err(store_refusal)?;
        let result = self
            .baseline(harness, explicit_path(&config, harness), paths)
            .await;
        Ok(Reply { result })
    }

    fn running(&self, harness: DiscoverableHarness) -> Result<Option<DownloadProgress>, Refusal> {
        Ok(
            match self.store.job_state(harness).map_err(store_refusal)? {
                Some(JobState::Running(progress)) => Some(progress),
                _ => None,
            },
        )
    }

    fn check_install_paths(&self, harness: DiscoverableHarness) -> Result<(), Refusal> {
        if let Err(why @ ListError::Damaged(_)) = self.revalidate() {
            return Err(refusal("list_damaged", &why.to_string()));
        }
        self.store.check_paths(harness).map_err(store_refusal)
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

fn explicit_path(config: &HarnessPaths, harness: DiscoverableHarness) -> Option<&Path> {
    match harness {
        DiscoverableHarness::ClaudeCode => config.claude_code.as_deref(),
        DiscoverableHarness::Antigravity => config.antigravity.as_deref(),
        DiscoverableHarness::OpenCode => config.opencode.as_deref(),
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

fn default_refusal(why: DefaultRefusal) -> Refusal {
    refusal(why.code(), &why.to_string())
}

fn store_refusal(why: InstallError) -> Refusal {
    refusal(why.code(), &why.reason)
}
