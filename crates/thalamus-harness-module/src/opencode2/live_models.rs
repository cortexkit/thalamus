//! Models that Model Catalog learns while a server runs.
//!
//! OpenCode asks the address in `OPENCODE_MODELS_URL` for its model list every five minutes.
//! When the answer has changed it takes over the file in `OPENCODE_MODELS_PATH` while it
//! runs, and has its plugins look at the models again. So each server has a list and a facts
//! file of its own ([`crate::model_facts::server`]), which the module keeps current, and its
//! holder serves that list ([`ModelList`]).

use super::*;
use crate::model_facts::{held, server, Paths};
use thalamus_holder::plugin::ModelList;

const MODELS_URL: &str = "OPENCODE_MODELS_URL";
const NO_FETCH: &str = "OPENCODE_DISABLE_MODELS_FETCH";

impl Opencode2Host {
    /// Give the server about to be launched with `env` files of its own instead of the shared
    /// `latest`. Answers what its holder serves. Should it fail, the server keeps the
    /// shared files, which never change.
    pub(super) async fn give_own_models(
        &self,
        env: &mut BTreeMap<String, String>,
        version: &str,
        latest: Option<&Paths>,
    ) -> Option<ModelList> {
        let own = self.write_own_models(latest?.clone()).await?;
        own.apply(env);
        let file = own.models?;
        if !launcher::follows_a_model_list(version) {
            return None;
        }
        env.remove(NO_FETCH);
        Some(ModelList {
            file,
            url_variable: MODELS_URL.into(),
        })
    }

    async fn write_own_models(&self, latest: Paths) -> Option<Paths> {
        let settings = self.catalog_settings();
        let folder = self.state_dir.clone();
        let paths = latest.clone();
        let written = tokio::task::spawn_blocking(move || {
            let settings = settings.map_err(std::io::Error::other)?;
            let enabled = settings["enabled_providers"].as_array().map(|providers| {
                let ids = providers.iter().filter_map(Value::as_str);
                ids.collect::<std::collections::BTreeSet<_>>()
            });
            server::write(&folder, &paths, enabled.as_ref())
        });
        let written = written.await.map_err(std::io::Error::other);
        written
            .and_then(|written| written)
            .inspect(|_| *self.own_models.lock().unwrap() = Some(latest))
            .inspect_err(|error| {
                tracing::warn!(target: "opencode2", %error, server = self.role.holder_id(),
                    "a server's own model list couldn't be updated");
            })
            .ok()
    }

    /// Bring the running server's files up to the catalog's newest. A server that an earlier
    /// version launched has none, and one launched in another trust period is replaced.
    pub(super) async fn follow_models(&self) -> bool {
        let Some(latest) = self.compat().model_paths() else {
            return true;
        };
        if self.own_models.lock().unwrap().as_ref() == Some(&latest) {
            return true;
        }
        match self.state_dir.join(server::MODELS).try_exists() {
            Ok(true) => {}
            Ok(false) => return true,
            Err(_) => return false,
        }
        let launched = match self.holder_record() {
            Ok(Some(record)) => held::read(&self.holders_dir, &record),
            Ok(None) => None,
            Err(_) => return false,
        };
        !launched.is_some_and(|launched| launched.trust_id == latest.trust_id)
            || self.write_own_models(latest).await.is_some()
    }

    /// Why the running server is worth a fresh start although it serves its chats: a version
    /// without live lists launched it, so it would show the models of that day for as long as
    /// it runs. Asked once in this process, so that a file which can't be written doesn't
    /// replace a server again and again.
    pub(super) fn keeps_an_old_list(&self) -> Option<String> {
        self.compat().model_paths()?.models?;
        let has_none = matches!(self.state_dir.join(server::MODELS).try_exists(), Ok(false));
        let tried = self
            .replaced_for_models
            .load(std::sync::atomic::Ordering::Relaxed);
        (has_none && !tried).then(|| {
            format!(
                "{}: an earlier version started it, and new models can't reach it",
                self.role.holder_id()
            )
        })
    }

    /// The files that a server started from the shared `latest` is given.
    #[cfg(test)]
    pub(crate) fn own_paths(&self, latest: &Paths) -> Paths {
        let models = latest.models.as_ref();
        Paths {
            facts: self.state_dir.join(server::FACTS),
            models: models.map(|_| self.state_dir.join(server::MODELS)),
            trust_id: latest.trust_id.clone(),
        }
    }

    /// Forget what was learned of the server's models when it lists others than at the last
    /// read: a limit can have changed, too.
    pub(super) fn note_listed(&self, rows: &[Value]) {
        use sha2::{Digest, Sha256};
        let rows = serde_json::to_vec(rows).unwrap_or_default();
        let digest: [u8; 32] = Sha256::digest(rows).into();
        let before = self.listed_digest.lock().unwrap().replace(digest);
        if before.is_some_and(|before| before != digest) {
            tracing::info!(target: "opencode2", "the running server's models have changed");
            self.forget_models();
        }
    }
}

#[tokio::test]
async fn an_opencode_model_version_counts_only_after_both_writes() {
    let root = tempfile::tempdir().unwrap();
    let host = super::prompt_tests::host(root.path(), false);
    let latest = crate::model_facts::publish_test_version(root.path(), 42, true);
    std::fs::create_dir_all(&host.state_dir).unwrap();
    std::fs::write(host.state_dir.join("opencode.json"), "{}").unwrap();
    let list = host.state_dir.join(server::MODELS);
    std::fs::create_dir(&list).unwrap();
    assert!(host.write_own_models(latest.clone()).await.is_none());
    assert!(host.state_dir.join(server::FACTS).is_file());
    assert!(host.own_models.lock().unwrap().is_none());
    std::fs::remove_dir(&list).unwrap();
    assert!(host.write_own_models(latest.clone()).await.is_some());
    assert!(list.is_file());
    assert_eq!(host.own_models.lock().unwrap().as_ref(), Some(&latest));
}
