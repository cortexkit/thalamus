use super::{append_page, cache, Snapshot, FACTS};
use crate::{config::LaunchConfig, holder_launch::compat::Compat, Error};
use serde_json::{json, Value};
use std::{collections::BTreeSet, path::PathBuf, sync::Arc, time::SystemTime};
use thalamus_harness_runner::runner::effort_catalog::{Catalog, PlaneRead, VersionObserver};

pub(crate) struct Refresh {
    root: PathBuf,
    base: Option<PathBuf>,
    config: Arc<LaunchConfig>,
    compat: Arc<Compat>,
    seen: Option<i64>,
}

impl Refresh {
    pub(crate) fn new(
        root: PathBuf,
        config: Arc<LaunchConfig>,
        compat: Arc<Compat>,
    ) -> Option<Self> {
        config.model_facts_enabled.then(|| {
            let base = config
                .opencode2
                .as_ref()
                .and_then(|host| host.hosts.env.get(cache::MODELS_PATH))
                .map(PathBuf::from);
            Self {
                root,
                base,
                config,
                compat,
                seen: None,
            }
        })
    }

    async fn prune(&self) {
        let Some(paths) = self.compat.model_paths() else {
            return;
        };
        let root = self.root.clone();
        if let Ok(Err(error)) =
            tokio::task::spawn_blocking(move || cache::prune(&root, &paths, SystemTime::now()))
                .await
        {
            tracing::warn!(target: "model_facts", %error, "could not remove old model facts");
        }
    }
}

#[async_trait::async_trait]
impl VersionObserver for Refresh {
    async fn check(&mut self, catalog: &Catalog, version: Option<i64>) {
        if self.seen.is_some() && self.seen == version {
            self.prune().await;
            return;
        }
        let Some(snapshot) = read_snapshot(catalog).await else {
            return;
        };
        if version
            .into_iter()
            .chain(self.seen)
            .any(|seen| seen > snapshot.facts.catalog_version)
        {
            return;
        }
        let version = snapshot.facts.catalog_version;
        let dir = cache::folder(&self.root);
        let old = self.compat.model_paths();
        let base = self.base.clone();
        let result = tokio::task::spawn_blocking(move || -> Result<_, Error> {
            let models = if let Some(base) = base {
                let bytes = std::fs::read(base)?;
                Some(snapshot.render_models(serde_json::from_slice(&bytes)?)?)
            } else {
                None
            };
            let dir = cache::prepare(&dir)?;
            cache::publish(&dir, &snapshot, models.as_ref(), old.as_ref())
        })
        .await;
        match result {
            Ok(Ok(paths)) => {
                if self.compat.model_paths().as_ref() != Some(&paths) {
                    let (root, config, compat) =
                        (self.root.clone(), self.config.clone(), self.compat.clone());
                    if let Err(error) = tokio::task::spawn_blocking(move || {
                        compat.update_model_paths(&root, config, paths)
                    })
                    .await
                    {
                        tracing::warn!(target: "model_facts", %error, "could not install refreshed model facts");
                        return;
                    }
                }
                self.seen = Some(version);
                self.prune().await;
            }
            Ok(Err(error)) => {
                tracing::warn!(target: "model_facts", %error, "could not publish refreshed model facts")
            }
            Err(error) => {
                tracing::warn!(target: "model_facts", %error, "model facts publisher stopped")
            }
        }
    }
}

fn args() -> Value {
    let prefixes = FACTS
        .iter()
        .map(|fact| fact.catalog)
        .chain([super::ROUTE_REASONING_DEFAULT]);
    json!({"fact_prefixes": prefixes.collect::<Vec<_>>()})
}

#[cfg(test)]
pub(super) fn tests_args() -> Value {
    args()
}

async fn read_snapshot(catalog: &Catalog) -> Option<Snapshot> {
    // Both a stale cursor refusal and a different plane version require a new
    // first page. Bound retries when the service is down or changing continually.
    'read: for _ in 0..3 {
        let mut arguments = args();
        arguments["paged"] = json!(true);
        let mut first = catalog.get(arguments.clone()).await?;
        let mut cursors = BTreeSet::new();
        while let Some(token) = first.next_page_token.clone() {
            if !cursors.insert(token.clone()) {
                continue 'read;
            }
            arguments["page_token"] = json!(token);
            let Some(page) = catalog.get(arguments.clone()).await else {
                continue 'read;
            };
            if append_page(&mut first, page).is_err() {
                continue 'read;
            }
        }
        if first.plane.is_some() {
            return None;
        }
        let mut snapshot = Snapshot::new(first);
        let planes: Vec<_> = snapshot.planes.keys().cloned().collect();
        for (provider, method) in planes {
            let mut arguments = args();
            arguments["provider_id"] = json!(provider);
            arguments["auth_method"] = json!(method);
            match catalog.get_plane(arguments).await? {
                PlaneRead::Covered(reply) => {
                    if snapshot.add_plane(&provider, &method, *reply).is_err() {
                        continue 'read;
                    }
                }
                PlaneRead::Uncovered => {}
            }
        }
        return Some(snapshot);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compaction::client::{Error as TransportError, Transport};
    use std::{collections::VecDeque, sync::Mutex, time::Duration};

    type Reply = (Value, Result<Value, TransportError>);
    struct Replies(Mutex<VecDeque<Reply>>);
    struct Unavailable;

    #[async_trait::async_trait]
    impl Transport for Unavailable {
        async fn request(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, TransportError> {
            Err(TransportError::Unavailable)
        }
    }

    #[async_trait::async_trait]
    impl Transport for Replies {
        async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, TransportError> {
            let (request, reply) = self
                .0
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected catalog request");
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"name":"catalog.get", "arguments":request})
            );
            reply.map(|reply| serde_json::to_vec(&reply).unwrap())
        }
    }

    #[tokio::test]
    async fn moving_catalog_version_discards_partial_pages_before_retrying() {
        let mut first = args();
        first["paged"] = json!(true);
        let mut continuation = first.clone();
        continuation["page_token"] = json!("stale");
        let page = |version, id: &str| {
            json!({
                "source":"models.dev", "catalog_version":version, "resolved_at_ms":100,
                "models":{(id):{"model.name":id}}
            })
        };
        let mut old = page(42, "openai/older");
        old["next_page_token"] = json!("stale");
        let replies = Arc::new(Replies(Mutex::new(VecDeque::from([
            (first.clone(), Ok(old)),
            (continuation, Ok(page(43, "openai/not-a-complete-answer"))),
            (first, Ok(page(43, "openai/current"))),
        ]))));
        let snapshot = read_snapshot(&Catalog::new(replies.clone())).await.unwrap();
        assert_eq!(snapshot.facts.catalog_version, 43);
        assert_eq!(
            snapshot.facts.models.into_keys().collect::<Vec<_>>(),
            ["openai/current"]
        );
        assert!(replies.0.lock().unwrap().is_empty());
    }

    fn plane_request(provider: &str, method: &str) -> Value {
        let mut request = args();
        request["provider_id"] = json!(provider);
        request["auth_method"] = json!(method);
        request
    }

    #[tokio::test]
    async fn changing_trust_with_the_same_catalog_version_discards_earlier_pages() {
        let mut first = args();
        first["paged"] = json!(true);
        let mut continuation = first.clone();
        continuation["page_token"] = json!("stale");
        let page = |period: &str, id: &str| {
            json!({
                "source":"models.dev", "catalog_version":42, "trust_id":period.repeat(32),
                "resolved_at_ms":100, "models":{(id):{"model.name":id}}
            })
        };
        let mut old = page("a", "openai/older");
        old["next_page_token"] = json!("stale");
        let replies = Arc::new(Replies(Mutex::new(VecDeque::from([
            (first.clone(), Ok(old)),
            (continuation, Ok(page("b", "openai/incomplete"))),
            (first, Ok(page("b", "openai/current"))),
        ]))));
        let snapshot = read_snapshot(&Catalog::new(replies.clone())).await.unwrap();
        assert_eq!(snapshot.facts.trust_id, Some("b".repeat(32)));
        assert_eq!(
            snapshot.facts.models.into_keys().collect::<Vec<_>>(),
            ["openai/current"]
        );
        assert!(replies.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn uncovered_antigravity_plane_does_not_prevent_publishing_chatgpt_overrides() {
        let (ordinary, chatgpt, _) = super::super::tests::recorded_login_planes();
        let mut first = args();
        first["paged"] = json!(true);
        let apikey = json!({
            "source": "models.dev", "catalog_version": ordinary["catalog_version"],
            "resolved_at_ms": ordinary["resolved_at_ms"],
            "plane": {"provider_id": "openai", "auth_method": "apikey", "kind": "upstream"},
            "models": {"openai/gpt-6.3-astra": ordinary["models"]["openai/gpt-6.3-astra"]}
        });
        let replies = Arc::new(Replies(Mutex::new(VecDeque::from([
            (first, Ok(ordinary)),
            (
                plane_request("google", "antigravity"),
                Err(TransportError::Refused {
                    code: "no_coverage".into(),
                    message: "no billing plane declared for (google, antigravity)".into(),
                }),
            ),
            (plane_request("openai", "apikey"), Ok(apikey)),
            (plane_request("openai", "chatgpt"), Ok(chatgpt)),
        ]))));
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(LaunchConfig {
            model_facts_enabled: true,
            ..Default::default()
        });
        let compat = Arc::new(crate::wire::start_compat(root.path(), config.clone()));
        let mut refresh = Refresh::new(root.path().to_path_buf(), config, compat.clone()).unwrap();
        refresh.check(&Catalog::new(replies.clone()), None).await;
        let paths = compat
            .model_paths()
            .expect("model facts were not published");
        let facts: Value = serde_json::from_slice(&std::fs::read(paths.facts).unwrap()).unwrap();
        assert_eq!(
            facts["sign_ins"],
            json!({
                "antigravity": {"google/antigravity-gemini-4-neon": {}},
                "apikey": {"openai/gpt-6.3-astra": {}},
                "chatgpt": {"openai/gpt-6.3-astra": {"limit": {"context": 872000}}}
            })
        );
        assert_eq!(
            facts["models"]["openai/gpt-6.3-astra"]["limit"]["context"],
            1050000
        );
        assert!(replies.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn plane_failures_other_than_no_coverage_abort_the_snapshot() {
        for error in [
            TransportError::Unavailable,
            TransportError::Refused {
                code: "invalid_params".into(),
                message: "invalid plane request".into(),
            },
        ] {
            let (ordinary, _, _) = super::super::tests::recorded_login_planes();
            let mut first = args();
            first["paged"] = json!(true);
            let replies = Arc::new(Replies(Mutex::new(VecDeque::from([
                (first, Ok(ordinary)),
                (plane_request("google", "antigravity"), Err(error)),
            ]))));
            assert!(read_snapshot(&Catalog::new(replies.clone()))
                .await
                .is_none());
            assert!(replies.0.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn catalog_outage_keeps_the_cached_launch_paths() {
        let root = tempfile::tempdir().unwrap();
        let dir = cache::prepare(&cache::folder(root.path())).unwrap();
        let ordinary = serde_json::from_value(json!({
            "source":"models.dev", "catalog_version":42, "resolved_at_ms":100,
            "models":{"openai/cached":{"model.name":"Cached model"}}
        }))
        .unwrap();
        let cached = cache::publish(&dir, &Snapshot::new(ordinary), None, None).unwrap();
        let config = Arc::new(LaunchConfig {
            model_facts_enabled: true,
            ..Default::default()
        });
        let compat = Arc::new(crate::wire::start_compat(root.path(), config.clone()));
        let mut refresh = Refresh::new(root.path().to_path_buf(), config, compat.clone()).unwrap();
        refresh
            .check(&Catalog::new(Arc::new(Unavailable)), None)
            .await;
        assert_eq!(compat.model_paths(), Some(cached));
        assert_eq!(std::fs::read_dir(dir).unwrap().count(), 1);
    }
}
