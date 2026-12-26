use super::{append_page, cache, Paths, Snapshot, FACTS};
use crate::{
    catalog_trust::{Checker, Held, State},
    config::LaunchConfig,
    holder_launch::compat::Compat,
    Error,
};
use fusiform_protocol::CatalogTrustState;
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::{Arc, Weak},
    time::{Duration, SystemTime},
};
use thalamus_harness_runner::runner::effort_catalog::{
    Catalog, PlaneRead, Status, VersionObserver,
};

/// The longest a launch waits for facts of the current trust period, when only older ones
/// are saved, and for the first read of a start.
const LAUNCH_WAIT: Duration = Duration::from_secs(5);
const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Published {
    version: Option<(i64, Option<String>)>,
    pi_pending: bool,
}

#[derive(Default)]
struct FirstRead {
    finished: bool,
    next: Option<tokio::time::Instant>,
    delay: Duration,
}

/// Reads the catalog's facts, publishes them as files and has launches use them.
pub(crate) struct Source {
    root: PathBuf,
    base: Option<PathBuf>,
    config: Arc<LaunchConfig>,
    // The compatibility names this source for launches, so a strong reference here would
    // keep both alive for good.
    compat: Weak<Compat>,
    trust: Arc<Checker>,
    catalog: Weak<Catalog>,
    /// The catalog version and trust id last published. Held while publishing, so a launch
    /// and a poll never do it at the same time.
    seen: tokio::sync::Mutex<Published>,
    first_read: tokio::sync::Mutex<FirstRead>,
}

/// Keeps the saved facts at the version each status poll reports.
pub(crate) struct Refresh(Arc<Source>);

impl Refresh {
    pub(crate) fn new(
        root: PathBuf,
        config: Arc<LaunchConfig>,
        compat: &Arc<Compat>,
        catalog: &Arc<Catalog>,
    ) -> Option<Self> {
        config.model_facts_enabled.then(|| {
            let base = config
                .opencode2
                .as_ref()
                .and_then(|host| host.hosts.env.get(cache::MODELS_PATH))
                .map(PathBuf::from);
            let source = Arc::new(Source {
                root,
                base,
                config,
                trust: compat.trust.clone(),
                compat: Arc::downgrade(compat),
                catalog: Arc::downgrade(catalog),
                seen: Default::default(),
                first_read: Default::default(),
            });
            compat.read_facts_from(&source);
            Self(source)
        })
    }
}

#[async_trait::async_trait]
impl VersionObserver for Refresh {
    async fn check(&mut self, catalog: &Catalog, status: Option<Status>) {
        self.0
            .refresh(catalog, status.map(|status| status.version))
            .await;
    }
}

impl Source {
    /// Facts of the current trust period for a program being launched, read now. `false`
    /// when they couldn't be read in time.
    pub(crate) async fn read_for_launch(&self) -> bool {
        let Some(catalog) = self.catalog.upgrade() else {
            return false;
        };
        tokio::time::timeout(LAUNCH_WAIT, self.refresh(&catalog, None))
            .await
            .unwrap_or(false)
    }

    /// Give the first read since this process started a moment to end. The saved facts can come
    /// from an earlier version of this module, which wrote less of a new model, and OpenCode
    /// doesn't offer a model that its list describes only in part. A server keeps the list it was
    /// launched with. After a failed read, use the saved facts and give the catalog time to
    /// recover before a later launch tries again.
    pub(crate) async fn finish_first_read(&self) {
        let Some(catalog) = self.catalog.upgrade() else {
            return;
        };
        let mut first = self.first_read.lock().await;
        if first.finished
            || first
                .next
                .is_some_and(|next| tokio::time::Instant::now() < next)
        {
            return;
        }
        let read = async {
            if self.seen.lock().await.version.is_some() {
                true
            } else {
                self.refresh(&catalog, None).await
            }
        };
        first.finished = tokio::time::timeout(LAUNCH_WAIT, read)
            .await
            .unwrap_or(false);
        if !first.finished {
            first.delay = (first.delay * 2).clamp(FIRST_RETRY, MAX_RETRY);
            first.next = Some(tokio::time::Instant::now() + first.delay);
        }
    }

    /// Read the first facts of this computer, after a read that already runs: within `within`.
    pub(crate) async fn read_first(&self, within: Duration) {
        let (Some(catalog), Some(compat)) = (self.catalog.upgrade(), self.compat.upgrade()) else {
            return;
        };
        let read = async {
            drop(self.seen.lock().await);
            if compat.model_paths().is_none() {
                self.refresh(&catalog, None).await;
            }
        };
        let _ = tokio::time::timeout(within, read).await;
    }

    /// The saved facts for the current trust period, installed for the next launches.
    pub(crate) async fn install_saved(&self) -> Option<Paths> {
        let (root, trust, config, compat) = (
            self.root.clone(),
            self.trust.clone(),
            self.config.clone(),
            self.compat.upgrade()?,
        );
        tokio::task::spawn_blocking(move || {
            let paths = cache::cached(&root, &trust)
                .filter(|paths| is_current(&trust, paths.trust_id.as_deref()))?;
            compat.update_model_paths(&root, config, paths.clone());
            Some(paths)
        })
        .await
        .ok()
        .flatten()
    }

    async fn prune(&self, compat: &Compat) {
        let Some(paths) = compat.model_paths() else {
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

    /// Publish the facts the catalog serves now, unless `version` says they are the ones
    /// published already. Answers whether the installed facts are current.
    async fn refresh(&self, catalog: &Catalog, version: Option<i64>) -> bool {
        let Some(compat) = self.compat.upgrade() else {
            return false;
        };
        let mut seen = self.seen.lock().await;
        // The same catalog version can come back under another trust id, and what was
        // published under the old one is then no longer used.
        let trust_id = match self.trust.state().await {
            State::NoTrustObject => None,
            State::Known(trust) if trust.state == CatalogTrustState::Verified => Some(trust.id),
            // Model Catalog serves no data in these states.
            State::Known(_) | State::Withdrawn | State::Unchecked => return false,
        };
        let published = seen.version.as_ref().is_some_and(|(seen, id)| {
            version == Some(*seen)
                && match (&trust_id, id) {
                    (Some(_), id) => is_current(&self.trust, id.as_deref()),
                    (None, id) => id.is_none(),
                }
        });
        if published {
            if seen.pi_pending {
                if let Some(paths) = compat.model_paths() {
                    seen.pi_pending = tokio::task::spawn_blocking(move || !update_pi(&paths))
                        .await
                        .unwrap_or(true);
                }
            }
            self.prune(&compat).await;
            return true;
        }
        let Some(snapshot) = read_snapshot(catalog).await else {
            return false;
        };
        let read_under = snapshot.facts.trust_id.clone();
        // The catalog can be withdrawn, or change, while its pages come in. Such a read
        // must not bring the old facts back.
        if self
            .trust
            .check(&Held::Data(read_under.clone()))
            .await
            .is_err()
        {
            tracing::info!(target: "model_facts", "threw away model facts read under a trust id that is no longer current");
            return false;
        }
        // Versions only grow within one trust period.
        let last = seen
            .version
            .as_ref()
            .filter(|(_, id)| *id == read_under)
            .map(|(version, _)| *version);
        if version
            .into_iter()
            .chain(last)
            .any(|seen| seen > snapshot.facts.catalog_version)
        {
            return false;
        }
        let version = snapshot.facts.catalog_version;
        let dir = cache::folder(&self.root);
        let old = compat.model_paths();
        let base = self.base.clone();
        let result = tokio::task::spawn_blocking(move || -> Result<_, Error> {
            let models = if let Some(base) = base {
                let bytes = std::fs::read(base)?;
                Some(snapshot.render_models(serde_json::from_slice(&bytes)?)?)
            } else {
                None
            };
            let dir = cache::prepare(&dir)?;
            let paths = cache::publish(&dir, &snapshot, models.as_ref(), old.as_ref())?;
            let pi_pending = !update_pi(&paths);
            Ok((paths, pi_pending))
        })
        .await;
        match result {
            Ok(Ok((paths, pi_pending))) => {
                if compat.model_paths().as_ref() != Some(&paths) {
                    let (root, config, installed) =
                        (self.root.clone(), self.config.clone(), compat.clone());
                    if let Err(error) = tokio::task::spawn_blocking(move || {
                        installed.update_model_paths(&root, config, paths)
                    })
                    .await
                    {
                        tracing::warn!(target: "model_facts", %error, "could not install refreshed model facts");
                        return false;
                    }
                }
                *seen = Published {
                    version: Some((version, read_under)),
                    pi_pending,
                };
                self.prune(&compat).await;
                true
            }
            Ok(Err(error)) => {
                tracing::warn!(target: "model_facts", %error, "could not publish refreshed model facts");
                false
            }
            Err(error) => {
                tracing::warn!(target: "model_facts", %error, "model facts publisher stopped");
                false
            }
        }
    }
}

fn update_pi(paths: &Paths) -> bool {
    if let Err(error) = super::server::follow_pi_facts(&paths.facts) {
        tracing::warn!(target: "model_facts", %error, "running Pis keep the model facts they have");
        false
    } else {
        true
    }
}

fn is_current(trust: &Checker, id: Option<&str>) -> bool {
    use crate::runner::catalog_trust::TrustState;
    trust.permits(id)
}

fn args() -> Value {
    let prefixes = FACTS
        .iter()
        .map(|fact| fact.catalog)
        .chain([super::ROUTE_REASONING_DEFAULT])
        .chain(super::NEW_MODEL_FACTS.iter().map(|(fact, _)| *fact))
        .chain(super::WIRE_FACTS.iter().copied());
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
                    detail: None,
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
        let catalog = Catalog::new(replies.clone());
        let mut refresh =
            Refresh::new(root.path().to_path_buf(), config, &compat, &catalog).unwrap();
        refresh.check(&catalog, None).await;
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
                detail: None,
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
        let catalog = Catalog::new(Arc::new(Unavailable));
        let mut refresh =
            Refresh::new(root.path().to_path_buf(), config, &compat, &catalog).unwrap();
        refresh.check(&catalog, None).await;
        assert_eq!(compat.model_paths(), Some(cached));
        assert_eq!(std::fs::read_dir(dir).unwrap().count(), 1);
    }

    /// A catalog without sign-in planes, served under the trust id a test sets.
    struct Served {
        id: Mutex<Option<String>>,
        down: std::sync::atomic::AtomicBool,
        reads: std::sync::atomic::AtomicUsize,
        /// Done while a read is under way, before it is answered.
        during_read: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl Served {
        fn under(id: &str) -> Arc<Self> {
            Arc::new(Self {
                id: Mutex::new(Some(id.into())),
                down: Default::default(),
                reads: Default::default(),
                during_read: Default::default(),
            })
        }

        fn reads(&self) -> usize {
            self.reads.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl Transport for Served {
        async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, TransportError> {
            use std::sync::atomic::Ordering::SeqCst;
            if self.down.load(SeqCst) {
                return Err(TransportError::Unavailable);
            }
            let request: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(request["name"], "catalog.get");
            self.reads.fetch_add(1, SeqCst);
            let id = self.id.lock().unwrap().clone();
            if let Some(during_read) = self.during_read.lock().unwrap().take() {
                during_read();
            }
            let mut reply = json!({
                "source":"models.dev", "catalog_version":42, "resolved_at_ms":100,
                "models":{"openai/current":{"model.name":"Current"}}
            });
            if let Some(id) = id {
                reply["trust_id"] = json!(id);
            }
            Ok(serde_json::to_vec(&reply).unwrap())
        }
    }

    use crate::catalog_trust::{
        tests::{trust, verified, withdrawn, write_trust},
        TrustRefusal, FILE_ENV, ID_ENV,
    };

    /// A start of the module on `root` with the catalog `served`.
    struct Started {
        root: tempfile::TempDir,
        compat: Arc<Compat>,
        catalog: Arc<Catalog>,
        refresh: Refresh,
    }

    impl Started {
        fn on(root: tempfile::TempDir, served: &Arc<Served>) -> Self {
            let config = Arc::new(LaunchConfig {
                model_facts_enabled: true,
                ..Default::default()
            });
            let compat = Arc::new(crate::wire::start_compat(root.path(), config.clone()));
            let catalog = Catalog::new(served.clone());
            let refresh = Refresh::new(root.path().to_owned(), config, &compat, &catalog).unwrap();
            Self {
                root,
                compat,
                catalog,
                refresh,
            }
        }

        async fn poll(&mut self) {
            let status = Status {
                version: 42,
                incomplete: false,
                trust: None,
            };
            self.compat.trust.expire();
            self.refresh.check(&self.catalog, Some(status)).await;
        }

        fn trust_id(&self) -> Option<Option<String>> {
            self.compat.model_paths().map(|paths| paths.trust_id)
        }

        fn write(&self, trust: &fusiform_protocol::CatalogTrust) {
            write_trust(self.root.path(), trust);
            self.compat.trust.expire();
        }
    }

    fn id(letter: &str) -> String {
        letter.repeat(32)
    }

    /// The version alone says nothing after a recovery: the same one is served again under
    /// a new trust id, and the facts saved before it are no longer used.
    #[tokio::test]
    async fn facts_are_read_again_when_only_the_trust_id_changed() {
        let served = Served::under(&id("a"));
        let mut started = Started::on(tempfile::tempdir().unwrap(), &served);
        started.write(&verified(&id("a")));
        started.poll().await;
        started.poll().await;
        assert_eq!(served.reads(), 1);
        assert_eq!(started.trust_id(), Some(Some(id("a"))));

        started.write(&withdrawn());
        started.poll().await;
        assert_eq!(
            served.reads(),
            1,
            "a withdrawn catalog is not asked for facts"
        );

        *served.id.lock().unwrap() = Some(id("b"));
        started.write(&verified(&id("b")));
        started.poll().await;
        assert_eq!(served.reads(), 2);
        assert_eq!(started.trust_id(), Some(Some(id("b"))));
    }

    /// A catalog that changed while it was read must not bring back the facts it no longer
    /// vouches for.
    #[tokio::test]
    async fn a_read_whose_trust_id_was_replaced_meanwhile_is_thrown_away() {
        let served = Served::under(&id("a"));
        let mut started = Started::on(tempfile::tempdir().unwrap(), &served);
        started.write(&verified(&id("a")));
        let (root, trust) = (started.root.path().to_owned(), started.compat.trust.clone());
        *served.during_read.lock().unwrap() = Some(Box::new(move || {
            write_trust(&root, &verified(&id("b")));
            trust.expire();
        }));
        started.poll().await;
        assert_eq!(served.reads(), 1);
        assert_eq!(started.trust_id(), None);
        assert!(!cache::folder(started.root.path())
            .join("model-facts-42")
            .exists());
    }

    /// What a program launched now gets, through a withdrawal and a recovery, with only
    /// facts from before saved.
    #[tokio::test]
    async fn a_launch_gets_facts_of_the_current_trust_period_or_none_is_made() {
        let root = tempfile::tempdir().unwrap();
        let old =
            crate::model_facts::publish_trusted_version(root.path(), 43, true, Some(&id("a")));
        write_trust(root.path(), &verified(&id("a")));
        let served = Served::under(&id("b"));
        let started = Started::on(root, &served);
        let file = started
            .compat
            .trust
            .file()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        let env = |launch: &crate::holder_launch::compat::LaunchCatalog| {
            // Whatever a card or a person set for these names must not reach the program.
            let mut env = std::collections::BTreeMap::from([
                (FILE_ENV.to_owned(), "elsewhere".to_owned()),
                (ID_ENV.to_owned(), "chosen".to_owned()),
            ]);
            launch.apply_trust(&mut env);
            (env.get(FILE_ENV).cloned(), env.get(ID_ENV).cloned())
        };
        let launch = started.compat.launch_catalog().await.unwrap();
        assert_eq!(launch.paths, Some(old));
        assert_eq!(env(&launch), (Some(file.clone()), Some(id("a"))));
        let reads = served.reads();

        started.write(&withdrawn());
        assert_eq!(
            started.compat.launch_catalog().await,
            Err(TrustRefusal::Withdrawn)
        );

        // Trusted again, but Model Catalog doesn't answer: the old facts aren't used.
        started.write(&verified(&id("b")));
        served.down.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            started.compat.launch_catalog().await,
            Err(TrustRefusal::RefreshFailed)
        );
        served
            .down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let launch = started.compat.launch_catalog().await.unwrap();
        assert_eq!(launch.paths.as_ref().unwrap().trust_id, Some(id("b")));
        assert_eq!(env(&launch), (Some(file.clone()), Some(id("b"))));
        assert_eq!(served.reads(), reads + 1);
        started.compat.launch_catalog().await.unwrap();
        let after = served.reads();
        assert_eq!(after, reads + 1, "the facts read for a launch are kept");
    }

    /// The module's first launch after its own update comes within seconds of its start.
    #[tokio::test]
    async fn the_first_launch_of_a_start_gets_the_facts_that_this_version_reads() {
        let start = || {
            let root = tempfile::tempdir().unwrap();
            // Saved by an earlier version, which knew less of the models.
            let saved =
                crate::model_facts::publish_trusted_version(root.path(), 41, true, Some(&id("a")));
            write_trust(root.path(), &verified(&id("a")));
            let served = Served::under(&id("a"));
            (Started::on(root, &served), served, saved)
        };
        let version = |launch: &crate::holder_launch::compat::LaunchCatalog| {
            let facts = std::fs::read(&launch.paths.as_ref().unwrap().facts).unwrap();
            serde_json::from_slice::<Value>(&facts).unwrap()["catalog_version"].clone()
        };
        let (started, served, _) = start();
        let (one, other) = tokio::join!(
            started.compat.launch_catalog(),
            started.compat.launch_catalog()
        );
        assert_eq!([version(&one.unwrap()), version(&other.unwrap())], [42, 42]);
        assert_eq!(
            served.reads(),
            1,
            "launches at the same time share the read"
        );
        started.compat.launch_catalog().await.unwrap();
        assert_eq!(served.reads(), 1, "a later launch reads nothing");

        // Launches use the saved facts until a fresh catalog read succeeds.
        let (started, served, saved) = start();
        served.down.store(true, std::sync::atomic::Ordering::SeqCst);
        let launch = started.compat.launch_catalog().await.unwrap();
        assert_eq!(launch.paths, Some(saved.clone()));
        served
            .down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let launch = started.compat.launch_catalog().await.unwrap();
        assert_eq!((launch.paths, served.reads()), (Some(saved), 0));
        tokio::time::sleep(FIRST_RETRY).await;
        let launch = started.compat.launch_catalog().await.unwrap();
        assert_eq!((version(&launch), served.reads()), (json!(42), 1));
    }

    /// A Model Catalog from before trust objects took over: facts read under an id are not
    /// from the catalog it serves, so they are read again, and the program gets no id.
    #[tokio::test]
    async fn facts_with_an_id_are_not_used_under_an_older_model_catalog() {
        let root = tempfile::tempdir().unwrap();
        crate::model_facts::publish_trusted_version(root.path(), 43, true, Some(&id("a")));
        let served = Served::under(&id("a"));
        *served.id.lock().unwrap() = None;
        let started = Started::on(root, &served);
        assert!(started.compat.facts_stale());
        let launch = started.compat.launch_catalog().await.unwrap();
        assert_eq!(launch.paths.as_ref().unwrap().trust_id, None);
        assert!(!started.compat.facts_stale());
        let mut env = std::collections::BTreeMap::new();
        launch.apply_trust(&mut env);
        assert_eq!(env, Default::default());
    }

    /// Before the first signed release there is no catalog: a program starts without facts,
    /// and is told where to look but no id. Without a trust object it is told neither.
    #[tokio::test]
    async fn a_launch_names_the_trust_file_only_when_there_is_a_trust_object() {
        use fusiform_protocol::CatalogTrustState::FirstReleasePending;
        let root = tempfile::tempdir().unwrap();
        let saved = crate::model_facts::publish_test_version(root.path(), 43, true);
        let started = Started::on(root, &Served::under(&id("a")));
        let launch = started.compat.launch_catalog().await.unwrap();
        assert_eq!(launch.paths, Some(saved));
        let chosen = || {
            [FILE_ENV, ID_ENV]
                .map(|name| (name.to_owned(), "chosen".to_owned()))
                .into()
        };
        let mut env = chosen();
        launch.apply_trust(&mut env);
        assert_eq!(env, Default::default());

        started.write(&trust(FirstReleasePending, &id("c"), 0));
        let launch = started.compat.launch_catalog().await.unwrap();
        assert_eq!(launch.paths, None);
        // Nor do facts that are saved with an id hold up a launch.
        let config = started.compat.source.as_ref().unwrap().config.clone();
        crate::catalog_trust::tests::recover(
            started.root.path(),
            &started.compat,
            config,
            44,
            &id("a"),
        );
        started.write(&trust(FirstReleasePending, &id("c"), 0));
        assert!(!started.compat.facts_stale());
        assert_eq!(started.compat.launch_catalog().await.unwrap().paths, None);
        let mut env = chosen();
        launch.apply_trust(&mut env);
        assert_eq!(env.into_keys().collect::<Vec<_>>(), [FILE_ENV]);
    }
}
