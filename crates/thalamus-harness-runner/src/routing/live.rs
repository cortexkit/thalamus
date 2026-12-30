use super::*;
use crate::runner::daemon_upgrade::{Budget, Upgrade};
use std::path::PathBuf;
use subc_client_rs::{
    CallError, CallOptions, CapabilityProvider, CatalogEntry, CatalogState, ConsumerOptions,
    SubcConsumer,
};
use subc_protocol::{BindIdentity, RouteTarget};

/// Only a router that lists this gets [`ENDS_ON_FINAL_REFUSAL`]. While AI Model Routing 0.1.2 starts,
/// it can price a step wrongly and answer an unchanged question with a final refusal, which would
/// end the run. No version with that fault lists this group.
use cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE_BILLING as PRICES_FROM_THE_START;
/// Tells routing that a run which comes back from a pause ends on a refusal that no later answer
/// can change. Routing sends such a refusal only on a route that names it.
use cortexkit_role_routing::ACCOUNT_FINAL_ON_RESUME_CONSUMER as ENDS_ON_FINAL_REFUSAL;
/// How long account questions wait to learn what the router lists. It's read once for each
/// connection. A router that doesn't say it in time counts as an older one.
const LISTING_WAIT: std::time::Duration = std::time::Duration::from_millis(500);

/// A trial names a file here and removes it to run as an older runner that can't end a run on
/// such a refusal.
#[cfg(feature = "test-support")]
fn trial_names_final_refusals() -> bool {
    std::env::var_os("THALAMUS_TEST_ROUTING_FINAL_REFUSALS")
        .is_none_or(|path| PathBuf::from(path).is_file())
}

#[cfg(not(feature = "test-support"))]
fn trial_names_final_refusals() -> bool {
    true
}

#[derive(Debug)]
enum Failure {
    Transport,
    /// No installed module provides the capability asked for ([`offering`]).
    Unprovided,
    /// The target module's own refusal of the call: an error it answered on the route.
    Refusal(Value),
    /// A refusal to open the route, including a refusal to bind, or an answer with
    /// one of [`DAEMON_ROUTE_CODES`]. The latter does not prove the handler never ran.
    Daemon(Value),
}

/// The codes the daemon itself answers with on an open route (subconscious
/// `RouterError::to_error_frame` and its request forwarding): the route ended or went
/// stale, the target is draining for a reload, the target's reply was too large to
/// deliver, or the daemon's own backend failed. This client classifies these codes
/// as daemon errors even if the frame doesn't mark their source.
pub(super) const DAEMON_ROUTE_CODES: &[&str] = &[
    "unknown_channel",
    "stale_route_epoch",
    "module_reloading",
    "frame_too_large",
    "backend_error",
];

fn failure(error: CallError) -> Failure {
    if let Some(body) = error.route_open_refusal() {
        return Failure::Daemon(json!({"code":body.code,"detail":body.detail}));
    }
    match error {
        CallError::Module(body) if DAEMON_ROUTE_CODES.contains(&body.code.as_str()) => {
            Failure::Daemon(json!({"code":body.code,"detail":body.detail}))
        }
        CallError::Module(body) => Failure::Refusal(json!({"code":body.code,"detail":body.detail})),
        CallError::CapabilityUnprovided { .. } => Failure::Unprovided,
        CallError::CapabilityAmbiguous { .. } | CallError::InvalidCapabilityIdentifier { .. } => {
            Failure::Refusal(Value::Null)
        }
        _ => Failure::Transport,
    }
}

/// The one running module among `modules` that offers `role`. Without one,
/// [`Failure::Unprovided`] says that nobody here offers it, and that is only true when no
/// installed module does. One that restarts, or that has stopped by itself, offers it still and
/// can't be asked now. A module that somebody switched off counts as not there. `complete` is
/// `false` while the daemon still adds or removes modules, so that one can be missing for a
/// moment.
fn offering(modules: &[CatalogEntry], complete: bool, role: &str) -> Result<String, Failure> {
    let offers = |entry: &&CatalogEntry| {
        let capabilities = entry.capabilities.as_ref();
        capabilities.is_some_and(|list| list.provides.iter().any(|claim| claim == role))
    };
    let mut running = modules
        .iter()
        .filter(offers)
        .filter(|entry| entry.is_running());
    match (running.next(), running.next()) {
        (Some(module), None) => Ok(module.module_id.clone()),
        (Some(_), Some(_)) => Err(Failure::Refusal(Value::Null)),
        (None, _) => {
            let away = |entry: &CatalogEntry| entry.state != Some(CatalogState::Disabled);
            Err(if !complete || modules.iter().filter(offers).any(away) {
                Failure::Daemon(json!({"code": "target_unavailable"}))
            } else {
                Failure::Unprovided
            })
        }
    }
}

// Tests replace the consumer API boundary, including the route arguments, rather
// than maintaining another implementation of the daemon's framing protocol.
#[async_trait]
trait Connection: Send + Sync {
    async fn resolve_provider(&self, role: &str) -> Result<String, Failure>;
    async fn budget_catalog(&self) -> BudgetCatalog {
        BudgetCatalog::Unknown
    }
    async fn watch_budget_catalog(&self, _updates: &tokio::sync::mpsc::Sender<()>) {}
    async fn call(
        &self,
        target: RouteTarget,
        binding: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, Failure>;
}

#[async_trait]
impl Connection for DaemonConnection {
    async fn budget_catalog(&self) -> BudgetCatalog {
        match self.consumer.find_provider(limits_word::KNOWN).await {
            Ok(CapabilityProvider::Running(_)) => BudgetCatalog::Running,
            Ok(CapabilityProvider::Away(_)) => BudgetCatalog::Away,
            Ok(CapabilityProvider::NotOffered) => BudgetCatalog::NotOffered,
            Ok(CapabilityProvider::Unknown)
                if self
                    .consumer
                    .catalog_snapshot(None)
                    .await
                    .is_ok_and(|list| list.catalog_complete.is_none()) =>
            {
                BudgetCatalog::NotOffered
            }
            _ => BudgetCatalog::Unknown,
        }
    }

    async fn watch_budget_catalog(&self, updates: &tokio::sync::mpsc::Sender<()>) {
        if let Ok(mut subscription) = self.consumer.catalog_watch().await {
            while let Ok(Some(_)) = subscription.next().await {
                if updates.send(()).await.is_err() {
                    break;
                }
            }
        }
    }

    async fn resolve_provider(&self, role: &str) -> Result<String, Failure> {
        let known = {
            let offered = self.offered.lock().unwrap_or_else(|p| p.into_inner());
            offered.get(role).cloned()
        };
        // The complete list is half a megabyte, and this is asked before every paid step. The
        // module that offered the role last is asked for alone; it counts only while its own
        // row still says so. When that question fails, the complete list answers: a daemon can
        // be too old to be asked for one module.
        if let Some(module) = known {
            let row = self
                .upgrade
                .replay(Budget::Attempt(TIMEOUT), true, |_| {
                    self.consumer.catalog_snapshot(Some(&module))
                })
                .await;
            let rows = row.map(|row| row.modules).unwrap_or_default();
            let offers = rows.iter().any(|entry| {
                entry.module_id == module
                    && entry.is_running()
                    && entry
                        .capabilities
                        .as_ref()
                        .is_some_and(|list| list.provides.iter().any(|claim| claim == role))
            });
            if offers {
                return Ok(module);
            }
        }
        let found = self
            .upgrade
            .replay(Budget::Attempt(TIMEOUT), true, |_| {
                self.consumer.catalog_snapshot(None)
            })
            .await
            .map_err(failure)
            .and_then(|list| {
                // Without a word on it, nobody can say whether a module is missing.
                let complete = list.catalog_complete == Some(true);
                offering(&list.modules, complete, role)
            });
        let mut offered = self.offered.lock().unwrap_or_else(|p| p.into_inner());
        match &found {
            Ok(module) => offered.insert(role.to_owned(), module.clone()),
            Err(_) => offered.remove(role),
        };
        found
    }
    async fn call(
        &self,
        target: RouteTarget,
        binding: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, Failure> {
        let idempotent = serde_json::from_slice::<Value>(&body)
            .is_ok_and(|body| body["method"] == "route.account_for");
        #[cfg(feature = "test-support")]
        let budget_trace = trace_budget_question(&target, &body);
        #[cfg(feature = "test-support")]
        let safe_to_trace = idempotent
            && !options
                .consumer_capabilities()
                .iter()
                .any(|name| name == cortexkit_role_budget::SPENDING_UNSETTLED_CONSUMER)
            && serde_json::from_slice::<Value>(&body).is_ok_and(|body| {
                body["params"]
                    .get(crate::runner::spend_wait::ROUTING_CHOICE)
                    .is_none()
            });
        let result = self
            .upgrade
            .replay(Budget::Attempt(options.timeout), idempotent, |remaining| {
                let mut options = options.clone();
                options.timeout = remaining;
                self.consumer
                    .call(target.clone(), binding.clone(), body.clone(), options)
            })
            .await;
        #[cfg(feature = "test-support")]
        if safe_to_trace {
            trace_account_question(&body, &options.consumer_capabilities(), &result);
        }
        #[cfg(feature = "test-support")]
        if let Some((path, seq)) = budget_trace {
            append_test_trace(
                &path,
                json!({"pid":std::process::id(), "seq":seq,
                "reply":test_trace_reply(&result)}),
            );
        }
        result.map_err(failure)
    }
}

#[async_trait]
trait Connect: Send + Sync {
    async fn connect(&self) -> Result<Arc<dyn Connection>, Failure>;
}

/// Keep the routing answer before the relay reduces it to a choice or refusal, so a
/// private integration test can distinguish an unanswered question from a new wire shape.
#[cfg(feature = "test-support")]
fn trace_account_question(
    body: &[u8],
    consumer_capabilities: &[String],
    result: &Result<Vec<u8>, CallError>,
) {
    let Some(path) = std::env::var_os("THALAMUS_TEST_ROUTING_TRACE") else {
        return;
    };
    let reply = test_trace_reply(result);
    // Routing's `choice` in this refusal stays between it and the runner.
    if reply
        .to_string()
        .contains(crate::runner::spend_wait::UNSETTLED)
    {
        return;
    }
    append_test_trace(
        path.as_ref(),
        json!({"request":String::from_utf8_lossy(body), "consumer_capabilities":consumer_capabilities,
            "reply":reply}),
    );
}

/// Record the ask before it can finish, so concurrent calls and restarts can be
/// compared in send order. A reply is paired by process and sequence number.
#[cfg(feature = "test-support")]
fn trace_budget_question(target: &RouteTarget, body: &[u8]) -> Option<(PathBuf, u64)> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);

    let path = PathBuf::from(std::env::var_os("THALAMUS_TEST_BUDGET_TRACE")?);
    let RouteTarget::ManagementSurface { module_id } = target else {
        return None;
    };
    let request = serde_json::from_slice::<Value>(body).ok()?;
    if !matches!(
        request["method"].as_str(),
        Some("budget.verdict" | "budget.release")
    ) {
        return None;
    }
    let seq = NEXT.fetch_add(1, Ordering::Relaxed);
    append_test_trace(
        &path,
        json!({"pid":std::process::id(), "seq":seq, "module_id":module_id,
        "request":request}),
    );
    Some((path, seq))
}

#[cfg(feature = "test-support")]
fn test_trace_reply(result: &Result<Vec<u8>, CallError>) -> Value {
    match result {
        Ok(bytes) => json!({"response": String::from_utf8_lossy(bytes)}),
        Err(CallError::Module(error)) => json!({"error": error}),
        Err(error) => json!({"call_error": error.to_string()}),
    }
}

#[cfg(feature = "test-support")]
fn append_test_trace(path: &std::path::Path, line: Value) {
    use std::io::Write;
    let written = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut file| file.write_all(format!("{line}\n").as_bytes()));
    if let Err(error) = written {
        tracing::warn!(%error, "could not record the private routing test trace");
    }
}

struct DaemonConnection {
    consumer: SubcConsumer,
    upgrade: Arc<Upgrade>,
    /// The module that offered each role when the complete list was read last.
    offered: Mutex<BTreeMap<String, String>>,
}

struct DaemonConnector(PathBuf, Arc<Upgrade>);
#[async_trait]
impl Connect for DaemonConnector {
    async fn connect(&self) -> Result<Arc<dyn Connection>, Failure> {
        if !self.1.ready().await {
            return Err(Failure::Transport);
        }
        let consumer = SubcConsumer::connect(
            &self.0,
            ConsumerOptions {
                handshake_timeout: TIMEOUT,
                call_timeout: TIMEOUT,
                ..ConsumerOptions::default()
            },
        )
        .await
        .map_err(|_| Failure::Transport)?;
        Ok(Arc::new(DaemonConnection {
            consumer,
            upgrade: self.1.clone(),
            offered: Mutex::default(),
        }))
    }
}

#[derive(Default)]
struct Cached {
    connection: Option<Arc<dyn Connection>>,
    provider: Option<String>,
    advertisement: advertisement::Advertisement,
}

pub(super) struct Live {
    /// The module this relay speaks as: the consumer identity it attests and the
    /// harness name on the bind.
    module_id: &'static str,
    attested: bool,
    /// Whether a route to a router that lists [`PRICES_FROM_THE_START`] names
    /// [`ENDS_ON_FINAL_REFUSAL`]. Only tests switch it off.
    names_final_refusals: bool,
    spend_check_waits: AtomicBool,
    spending_unsettled: AtomicBool,
    other_key_at_limit: AtomicBool,
    connector: Box<dyn Connect>,
    cached: Arc<Mutex<Cached>>,
    connecting: tokio::sync::Mutex<()>,
    discovering: tokio::sync::Mutex<()>,
    scoped: pool::Pool,
    scopes: Arc<crate::scope_epochs::ScopeEpochs>,
}

/// The consumer capabilities that depend on the router and on the kind of question.
#[derive(Clone, Copy, Default)]
struct AccountWords {
    final_refusals: bool,
    waits: bool,
    unsettled: bool,
}

// The relay's whole-call timeout cancels discovery or the call future. Treat
// cancellation like a transport failure so a timed-out consumer is not reused.
struct InFlight<'a> {
    live: &'a Live,
    connection: Arc<dyn Connection>,
    armed: bool,
}
impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.live.evict(&self.connection);
        }
    }
}

impl Live {
    pub(super) fn new(
        connection: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
        module_id: &'static str,
        upgrade: Arc<Upgrade>,
    ) -> Self {
        Self {
            module_id,
            attested: nonce.is_some() || subc_os::registration_channel::supervised(),
            names_final_refusals: true,
            spend_check_waits: Default::default(),
            spending_unsettled: Default::default(),
            other_key_at_limit: Default::default(),
            scopes: upgrade.scopes.clone(),
            connector: Box::new(DaemonConnector(connection, upgrade)),
            cached: Arc::new(Mutex::new(Cached::default())),
            connecting: tokio::sync::Mutex::new(()),
            discovering: tokio::sync::Mutex::new(()),
            scoped: pool::Pool::default(),
        }
    }

    fn names_final_refusals(&self, listed: Option<&BTreeSet<String>>) -> bool {
        self.names_final_refusals
            && trial_names_final_refusals()
            && listed.is_some_and(|names| names.contains(PRICES_FROM_THE_START))
    }

    /// What an account question names on its route to the router `module`.
    async fn account_words(&self, module: &str, can_wait: bool) -> AccountWords {
        if !self.names_final_refusals {
            return AccountWords::default();
        }
        let listed = advertisement::listed_within(self, module, LISTING_WAIT).await;
        let final_refusals = self.names_final_refusals(listed.as_ref());
        // The account's paid credential can change during a wait. Only a reader of final
        // refusals can act on the router's answer when that happens.
        let waits = final_refusals && self.spend_check_waits.load(Ordering::Relaxed);
        AccountWords {
            final_refusals,
            waits,
            unsettled: waits && can_wait && self.spending_unsettled.load(Ordering::Relaxed),
        }
    }

    async fn connection(&self) -> Result<Arc<dyn Connection>, Failure> {
        if let Some(connection) = self
            .cached
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .connection
            .clone()
        {
            return Ok(connection);
        }
        let _connecting = self.connecting.lock().await;
        if let Some(connection) = self
            .cached
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .connection
            .clone()
        {
            return Ok(connection);
        }
        let connection = self.connector.connect().await?;
        let mut cached = self.cached.lock().unwrap_or_else(|p| p.into_inner());
        cached.connection = Some(connection.clone());
        cached.provider = None;
        Ok(connection)
    }

    fn evict(&self, connection: &Arc<dyn Connection>) {
        let mut cached = self.cached.lock().unwrap_or_else(|p| p.into_inner());
        // An old in-flight failure must not discard a consumer connected later.
        if cached
            .connection
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, connection))
        {
            cached.connection = None;
            cached.provider = None;
            cached.advertisement.disconnect();
        }
    }

    fn forget_provider(&self, module: &str) {
        let mut cached = self.cached.lock().unwrap_or_else(|p| p.into_inner());
        if cached.provider.as_deref() == Some(module) {
            cached.provider = None;
            cached.advertisement.disconnect();
        }
    }
}

impl Live {
    async fn target_for(
        &self,
        account_question: bool,
    ) -> Result<(String, Option<BTreeSet<String>>), Undiscovered> {
        // Without the launch identity routing can't be asked at all: the module wasn't
        // started by a daemon that routes its accounts.
        if !self.attested {
            return Err(Undiscovered::NoRouter);
        }
        let _discovering = self.discovering.lock().await;
        let connection = self
            .connection()
            .await
            .map_err(|_| Undiscovered::Unavailable)?;
        let known = self
            .cached
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .provider
            .clone();
        if let Some(module) = known {
            let names = if account_question {
                self.capabilities(&module)
            } else {
                self.cached
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .advertisement
                    .known
                    .clone()
            };
            return Ok((module, names));
        }
        let mut flight = InFlight {
            live: self,
            connection: connection.clone(),
            armed: true,
        };
        let result = connection.resolve_provider("routing/v1").await;
        flight.armed = matches!(&result, Err(Failure::Transport));
        // Only a computer without a module that provides routing has no router; any other
        // failure, also a router that is just restarting, leaves routing unanswered.
        let module = result.map_err(|failure| match failure {
            Failure::Unprovided => Undiscovered::NoRouter,
            Failure::Transport | Failure::Refusal(_) | Failure::Daemon(_) => {
                Undiscovered::Unavailable
            }
        })?;
        let mut cached = self.cached.lock().unwrap_or_else(|p| p.into_inner());
        if cached
            .connection
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &connection))
        {
            cached.provider = Some(module.clone());
        }
        drop(cached);
        let names = self.capabilities(&module);
        Ok((module, names))
    }
}

#[async_trait]
impl Provider for Live {
    fn scope_epochs(&self) -> Option<Arc<crate::scope_epochs::ScopeEpochs>> {
        Some(self.scopes.clone())
    }

    async fn discover_budget(&self) -> Result<String, CallFailure> {
        self.resolve(cortexkit_role_budget::CONTRACT)
            .await
            .map_err(|_| CallFailure::Unreachable)
    }

    async fn budget_catalog(&self) -> BudgetCatalog {
        match self.connection().await {
            Ok(connection) if self.attested => connection.budget_catalog().await,
            _ => BudgetCatalog::Unknown,
        }
    }

    async fn watch_budget_catalog(&self, updates: &tokio::sync::mpsc::Sender<()>) {
        if self.attested {
            if let Ok(connection) = self.connection().await {
                connection.watch_budget_catalog(updates).await;
            }
        }
    }

    fn set_spend_check_waits(&self, enabled: bool) {
        self.spend_check_waits.store(enabled, Ordering::Relaxed);
    }

    fn names_spend_check_waits(&self) -> bool {
        let cached = self.cached.lock().unwrap_or_else(|p| p.into_inner());
        let provider = cached.provider.as_deref();
        let listed = provider.and_then(|module| cached.advertisement.cached_for(module));
        self.spend_check_waits.load(Ordering::Relaxed) && self.names_final_refusals(listed.as_ref())
    }

    fn set_spending_unsettled(&self, enabled: bool) {
        self.spending_unsettled.store(enabled, Ordering::Relaxed);
    }

    fn set_other_key_at_limit(&self, enabled: bool) {
        self.other_key_at_limit.store(enabled, Ordering::Relaxed);
    }

    async fn lists_capability(&self, module: &str, capability: &str) -> Result<bool, CallFailure> {
        if capability == super::account_release::KIND {
            return self
                .capabilities(module)
                .or(advertisement::wait(self, module).await)
                .map(|listed| listed.contains(capability))
                .ok_or(CallFailure::Unreachable);
        }
        match self.resolve(capability).await {
            Ok(provider) => Ok(provider == module),
            // No module lists it, or several do: not `module` alone either way.
            Err(Failure::Unprovided | Failure::Refusal(_)) => Ok(false),
            Err(Failure::Transport | Failure::Daemon(_)) => Err(CallFailure::Unreachable),
        }
    }

    fn capabilities(&self, module: &str) -> Option<BTreeSet<String>> {
        advertisement::read(self, module, std::time::Instant::now())
    }

    fn cached_capabilities(&self, module: &str) -> Option<BTreeSet<String>> {
        let cached = self.cached.lock().unwrap_or_else(|p| p.into_inner());
        cached.advertisement.cached_for(module)
    }

    async fn discover(&self) -> Result<String, Undiscovered> {
        self.target_for(false).await.map(|(module, _)| module)
    }

    async fn target(&self) -> Result<(String, Option<BTreeSet<String>>), Undiscovered> {
        self.target_for(true).await
    }

    async fn wait_capabilities(&self, module: &str) -> Option<BTreeSet<String>> {
        advertisement::wait(self, module).await
    }

    async fn card_capabilities(&self, module: &str) -> Option<BTreeSet<String>> {
        advertisement::card_capabilities(self, module).await
    }

    async fn call(&self, module: &str, method: &str, params: Value) -> Result<Value, CallFailure> {
        self.call_unscoped_request(module, method, params, AccountWords::default())
            .await
    }

    async fn call_scoped(
        &self,
        scope: &SessionScope,
        module: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, CallFailure> {
        self.call_scoped_request(scope, module, method, params, AccountWords::default())
            .await
    }

    async fn call_account(
        &self,
        scope: Option<&SessionScope>,
        module: &str,
        params: Value,
        can_wait: bool,
    ) -> Result<Value, CallFailure> {
        let method = "route.account_for";
        let words = self.account_words(module, can_wait).await;
        match scope {
            Some(scope) => {
                self.call_scoped_request(scope, module, method, params, words)
                    .await
            }
            None => {
                self.call_unscoped_request(module, method, params, words)
                    .await
            }
        }
    }
}

impl Live {
    async fn call_unscoped_request(
        &self,
        module: &str,
        method: &str,
        params: Value,
        words: AccountWords,
    ) -> Result<Value, CallFailure> {
        if !self.attested {
            return Err(CallFailure::Unreachable);
        }
        let connection = self
            .connection()
            .await
            .map_err(|_| CallFailure::Unreachable)?;
        let mut flight = InFlight {
            live: self,
            connection: connection.clone(),
            armed: true,
        };
        let result = self
            .request(connection.as_ref(), None, module, method, params, words)
            .await;
        flight.armed = matches!(&result, Err(Failure::Transport));
        self.answer(None, module, result)
    }

    async fn call_scoped_request(
        &self,
        scope: &SessionScope,
        module: &str,
        method: &str,
        params: Value,
        words: AccountWords,
    ) -> Result<Value, CallFailure> {
        if !self.attested {
            return Err(CallFailure::Unreachable);
        }
        tokio::time::timeout(TIMEOUT, async {
            let mut lease = self
                .scoped
                .acquire(self.connector.as_ref(), scope)
                .await
                .map_err(|_| CallFailure::ScopeUnavailable)?;
            let result = self
                .request(
                    lease.connection(),
                    Some(scope),
                    module,
                    method,
                    params,
                    words,
                )
                .await;
            if !matches!(&result, Err(Failure::Transport)) {
                lease.keep();
            }
            self.answer(Some(scope), module, result)
        })
        .await
        .unwrap_or(Err(CallFailure::Unreachable))
    }
    /// The one running module that lists `capability`, from the daemon's current catalog.
    async fn resolve(&self, capability: &str) -> Result<String, Failure> {
        if !self.attested {
            return Err(Failure::Transport);
        }
        let connection = self.connection().await?;
        let mut flight = InFlight {
            live: self,
            connection: connection.clone(),
            armed: true,
        };
        let result = connection.resolve_provider(capability).await;
        flight.armed = matches!(&result, Err(Failure::Transport));
        result
    }

    async fn request(
        &self,
        connection: &dyn Connection,
        scope: Option<&SessionScope>,
        module: &str,
        method: &str,
        params: Value,
        words: AccountWords,
    ) -> Result<Vec<u8>, Failure> {
        let mut options = CallOptions {
            scope: scope.map(SessionScope::selector),
            timeout: TIMEOUT,
            ..CallOptions::default()
        };
        if method == "route.account_for" && crate::runner::causes::enabled() {
            options = options
                .with_consumer_capability("causes/v1")
                .expect("a static capability");
        }
        let verdict_waits = method == cortexkit_role_budget::VERDICT
            && self.spend_check_waits.load(Ordering::Relaxed);
        let unsettled =
            words.unsettled || verdict_waits && self.spending_unsettled.load(Ordering::Relaxed);
        for (named, capability) in [
            (verdict_waits, cortexkit_role_budget::LIMITS_KNOWN_CONSUMER),
            (words.waits, crate::runner::spend_wait::ROUTING_CAPABILITY),
            (
                unsettled,
                cortexkit_role_budget::SPENDING_UNSETTLED_CONSUMER,
            ),
            (words.final_refusals, ENDS_ON_FINAL_REFUSAL),
            // Routing can report exhausted keys at first admission too; only the reader envelope changes.
            (
                method == "route.account_for" && self.other_key_at_limit.load(Ordering::Relaxed),
                cortexkit_role_budget::SPEND_KEYS_EXHAUSTED_CONSUMER,
            ),
        ] {
            if named {
                options = options
                    .with_consumer_capability(capability)
                    .expect("a static capability");
            }
        }
        connection
            .call(
                RouteTarget::ManagementSurface {
                    module_id: module.into(),
                },
                BindIdentity::new(self.module_id, "account-routing"),
                json!({"method":method,"params":params})
                    .to_string()
                    .into_bytes(),
                options,
            )
            .await
    }

    fn answer(
        &self,
        scope: Option<&SessionScope>,
        module: &str,
        result: Result<Vec<u8>, Failure>,
    ) -> Result<Value, CallFailure> {
        let reply = result.map_err(|error| match error {
            // A refusal naming a code is routing's own.
            Failure::Refusal(body) if body["code"].is_string() => CallFailure::Refused(body),
            Failure::Daemon(body) if body["code"].is_string() => {
                let code = body["code"].as_str().unwrap_or_default();
                if scope.is_some() && crate::scope_epochs::refused_for_epoch(code) {
                    return CallFailure::ScopeEnded;
                }
                if scope.is_some()
                    && body["code"].as_str().is_some_and(|code| {
                        code.starts_with("scope_") || code == "stale_route_epoch"
                    })
                {
                    return CallFailure::Unreachable;
                }
                // No module of that id is registered any more, it was removed, or it isn't
                // running: routing may be back under another id (a renamed module runs
                // under its new id while the old entry stays stopped), so the next
                // discovery asks again. Asking again costs one lookup when it is the same
                // module after all.
                if body["code"] == "unknown_module"
                    || body["code"] == "module_removed"
                    || body["code"] == "target_unavailable"
                {
                    self.forget_provider(module);
                }
                CallFailure::Daemon(body)
            }
            // No usable answer was obtained. A transport failure may leave the call's
            // outcome unknown.
            Failure::Refusal(_) | Failure::Daemon(_) | Failure::Transport | Failure::Unprovided => {
                CallFailure::Unreachable
            }
        })?;
        // From here an answer came back, so one that can't be read is unreadable, not
        // unanswered.
        let body: Value = serde_json::from_slice(&reply).map_err(|_| CallFailure::Unreadable)?;
        if body.as_object().is_none_or(|o| o.len() != 1) {
            return Err(CallFailure::Unreadable);
        }
        body.get("result").cloned().ok_or(CallFailure::Unreadable)
    }
}

#[cfg(test)]
mod tests;

mod advertisement;
mod pool;
