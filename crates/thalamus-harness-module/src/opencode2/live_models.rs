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
        // One attempt per version of the list: the next comes with the catalog's next change.
        *self.own_models.lock().unwrap() = Some(latest);
        written
            .and_then(|written| written)
            .inspect_err(|error| {
                tracing::warn!(target: "opencode2", %error, server = self.role.holder_id(),
                    "a server's own model list couldn't be written; its models stay as they are");
            })
            .ok()
    }

    /// Bring the running server's files up to the catalog's newest. A server that an earlier
    /// version launched has none, and one launched in another trust period is replaced.
    pub(super) async fn follow_models(&self) {
        let Some(latest) = self.compat().model_paths() else {
            return;
        };
        if self.own_models.lock().unwrap().as_ref() == Some(&latest)
            || !self.state_dir.join(server::MODELS).exists()
        {
            return;
        }
        let launched = match self.holder_record() {
            Ok(Some(record)) => held::read(&self.holders_dir, &record),
            _ => None,
        };
        if launched.is_some_and(|launched| launched.trust_id == latest.trust_id) {
            self.write_own_models(latest).await;
        }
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
