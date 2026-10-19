use super::*;
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialErrorClass, CredentialGetTarget, CredentialResolver,
    CredentialResolverError, CredentialResolverFuture, ResolvedCredential, ScopedCredentialListing,
    ScopedWatch, ScopedWatchKind, WatchNotice,
};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};

const TOKEN: &str = "e30.eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJhIn0.synthetic-token-signature";
const REFRESH: &str = "synthetic-refresh-token-never-retain";

struct Target;
impl CredentialGetTarget for Target {
    fn credential_get<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async { panic!("handle access is forbidden") })
    }

    fn credential_list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<Value, CredentialResolverError>> {
        Box::pin(async {
            Ok(json!({"result": {
                "credentials": [{
                    "id": "chatgpt-a", "account_id": "a", "categories": ["openai-native"],
                    "type": "oauth", "serves": ["openai"], "provider_ids": ["openai"],
                    "auth_method": "chatgpt", "state": "active", "record_version": 1,
                    "operations": ["read"], "plan_tier": "pro_200", "plan_tier_source": "operator",
                    "payload": TOKEN, "access_token": TOKEN, "refresh_token": REFRESH,
                    "secret_extra": REFRESH
                }],
                "view": "typed-view", "grant_tuples": []
            }}))
        })
    }

    fn credential_get_scoped_with_min_ttl<'a>(
        &'a self,
        _: &'a str,
        _: u64,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async {
            Ok(json!({"result": {
                "payload": TOKEN.as_bytes(), "record_version": 1,
                "account_id": "a", "expires_at_ms": 600_001
            }}))
        })
    }
}

struct ZeroClock;
impl Clock for ZeroClock {
    fn now_ms(&self) -> u64 {
        0
    }
}

#[tokio::test]
async fn typed_codex_roster_and_cached_credentials_debug_never_show_tokens() {
    let resolver = Arc::new(ClaustrumCredentialResolver::with_target(
        Arc::new(Target),
        0,
    ));
    let listing = resolver.list_scoped().await.unwrap();
    assert_eq!(listing.credentials.len(), 1);
    assert!(listing.undecodable_credentials.is_empty());
    assert_eq!(listing.credentials[0].plan_tier.as_deref(), Some("pro_200"));
    assert_eq!(
        listing.credentials[0].plan_tier_source.as_deref(),
        Some("operator")
    );

    let vault = VaultClient::new(resolver, Arc::new(ZeroClock), false, 120_000);
    let (rows, _) = vault.codex_roster(false).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].plan_tier.as_deref(), Some("pro_200"));
    let lease = vault.codex_read("chatgpt-a", false).await.unwrap();
    let roster = vault.codex_roster.lock().await;
    let slots = vault.codex_leases.lock().await;
    let cached = slots.get("chatgpt-a").unwrap().lock().await;
    assert_eq!(
        cached.as_ref().unwrap().credential.expose(),
        TOKEN.as_bytes()
    );
    for debug in [
        format!("{listing:?}"),
        format!("{rows:?}"),
        format!("{roster:?}"),
        format!("{cached:?}"),
        format!("{lease:?}"),
    ] {
        assert!(!debug.contains(TOKEN), "access token leaked in Debug");
        assert!(!debug.contains(REFRESH), "refresh token leaked in Debug");
    }
}

struct FakeResolver {
    watch_calls: AtomicUsize,
    list_calls: AtomicUsize,
    view: Mutex<String>,
    watch_class: CredentialErrorClass,
    list_not_found: bool,
    watch_pending: bool,
}

impl FakeResolver {
    fn new(watch_class: CredentialErrorClass, list_not_found: bool) -> Self {
        Self {
            watch_calls: AtomicUsize::new(0),
            list_calls: AtomicUsize::new(0),
            view: Mutex::new("view-1".to_owned()),
            watch_class,
            list_not_found,
            watch_pending: false,
        }
    }

    fn with_pending_watch() -> Self {
        let mut resolver = Self::new(CredentialErrorClass::Unclassified, false);
        resolver.watch_pending = true;
        resolver
    }
}

impl CredentialResolver for FakeResolver {
    fn resolve<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async { panic!("credential resolution is not used by roster tests") })
    }

    fn get_scoped<'a>(
        &'a self,
        _: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async { panic!("credential reads are not used by roster tests") })
    }

    fn list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<ScopedCredentialListing, CredentialResolverError>>
    {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.list_not_found {
                return Err(CredentialResolverError::new(
                    CredentialErrorClass::CredentialAbsent,
                    "fake enrollment is absent",
                ));
            }
            Ok(ScopedCredentialListing {
                view: self.view.lock().await.clone(),
                ..ScopedCredentialListing::default()
            })
        })
    }

    fn watch_scoped<'a>(
        &'a self,
        _: Option<&'a str>,
    ) -> CredentialResolverFuture<'a, Result<ScopedWatch, CredentialResolverError>> {
        self.watch_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.watch_pending {
                std::future::pending::<()>().await;
            }
            tokio::task::yield_now().await;
            Err(CredentialResolverError::new(
                self.watch_class,
                "fake watch refusal",
            ))
        })
    }
}

fn notice(view: &str, seq: u64) -> WatchNotice {
    WatchNotice {
        kind: ScopedWatchKind::Changed,
        epoch: "epoch-1".to_owned(),
        seq,
        view: view.to_owned(),
        keys: String::new(),
    }
}

#[tokio::test]
async fn first_watch_fingerprint_lists_inventory_once() {
    let resolver = Arc::new(FakeResolver::new(CredentialErrorClass::Unclassified, false));
    let vault = VaultClient::new(resolver.clone(), Arc::new(ZeroClock), false, 0);
    let mut tracker = WatchTracker::default();
    tracker.opened();

    let first = vault
        .handle_watch_notice(&mut tracker, &notice("view-1", 1), true)
        .await;
    assert!(matches!(
        first,
        WatchAction::Reread {
            inventory: true,
            ..
        }
    ));
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 1);
    assert!(vault.watch_healthy.load(Ordering::SeqCst));
}

#[tokio::test]
async fn unchanged_fingerprint_does_not_reread_inventory() {
    let resolver = Arc::new(FakeResolver::new(CredentialErrorClass::Unclassified, false));
    let vault = VaultClient::new(resolver.clone(), Arc::new(ZeroClock), false, 0);
    let mut tracker = WatchTracker::default();
    tracker.opened();

    vault
        .handle_watch_notice(&mut tracker, &notice("view-1", 1), true)
        .await;
    let unchanged = vault
        .handle_watch_notice(&mut tracker, &notice("view-1", 2), false)
        .await;
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        unchanged,
        WatchAction::Reread {
            inventory: false,
            ..
        }
    ));
}

#[tokio::test]
async fn changed_fingerprint_relists_both_rosters() {
    let resolver = Arc::new(FakeResolver::new(CredentialErrorClass::Unclassified, false));
    let vault = VaultClient::new(resolver.clone(), Arc::new(ZeroClock), false, 0);
    let mut tracker = WatchTracker::default();
    tracker.opened();

    vault
        .handle_watch_notice(&mut tracker, &notice("view-1", 1), true)
        .await;
    *resolver.view.lock().await = "view-2".to_owned();
    let changed = vault
        .handle_watch_notice(&mut tracker, &notice("view-2", 2), false)
        .await;
    assert!(matches!(
        changed,
        WatchAction::Reread {
            inventory: true,
            ..
        }
    ));
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 2);
    assert_eq!(vault.roster.lock().await.as_ref().unwrap().view, "view-2");
    assert_eq!(
        vault.codex_roster.lock().await.as_ref().unwrap().view,
        "view-2"
    );
}

#[tokio::test]
async fn reopened_watch_rereads_even_when_fingerprint_is_unchanged() {
    let resolver = Arc::new(FakeResolver::new(CredentialErrorClass::Unclassified, false));
    let vault = VaultClient::new(resolver.clone(), Arc::new(ZeroClock), false, 0);
    let mut tracker = WatchTracker::default();
    tracker.opened();
    vault
        .handle_watch_notice(&mut tracker, &notice("view-1", 1), true)
        .await;

    tracker.opened();
    vault
        .handle_watch_notice(&mut tracker, &notice("view-1", 1), true)
        .await;
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn accepted_watch_without_first_fingerprint_releases_waiting_request() {
    let resolver = Arc::new(FakeResolver::new(CredentialErrorClass::Unclassified, false));
    let vault = Arc::new(VaultClient::new(
        resolver.clone(),
        Arc::new(ZeroClock),
        false,
        0,
    ));
    vault.watch_started.store(true, Ordering::SeqCst);

    let request_vault = vault.clone();
    let request = tokio::spawn(async move { request_vault.roster().await });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(VAULT_BUDGET_MS / 2)).await;

    let watch_vault = vault.clone();
    let watcher = tokio::spawn(async move {
        let mut tracker = WatchTracker::default();
        tracker.opened();
        watch_vault
            .initial_watch_notice(&mut tracker, std::future::pending::<Option<WatchNotice>>())
            .await
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(VAULT_BUDGET_MS / 2)).await;

    let roster = tokio::time::timeout(Duration::from_millis(1), request)
        .await
        .expect("roster request must not wait past the watch budget")
        .unwrap()
        .unwrap();
    assert!(roster.is_empty());
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 1);
    assert!(vault.watch_ready.load(Ordering::SeqCst));
    assert!(vault.polling.load(Ordering::SeqCst));

    tokio::time::advance(Duration::from_millis(VAULT_BUDGET_MS / 2)).await;
    let watch_result = tokio::time::timeout(Duration::from_millis(1), watcher)
        .await
        .expect("watch must fall back when its initial fingerprint misses the budget")
        .unwrap();
    assert!(watch_result.is_err());
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn request_after_watch_task_abort_falls_back_to_direct_list() {
    let resolver = Arc::new(FakeResolver::with_pending_watch());
    let vault = Arc::new(VaultClient::new(
        resolver.clone(),
        Arc::new(ZeroClock),
        false,
        0,
    ));
    vault.watch_started.store(true, Ordering::SeqCst);

    let watch_vault = vault.clone();
    let watcher = tokio::spawn(async move { watch_vault.watch_rosters().await });
    tokio::task::yield_now().await;
    assert_eq!(resolver.watch_calls.load(Ordering::SeqCst), 1);

    let request_vault = vault.clone();
    let request = tokio::spawn(async move { request_vault.roster().await });
    tokio::task::yield_now().await;
    watcher.abort();
    let _ = watcher.await;
    tokio::time::advance(Duration::from_millis(VAULT_BUDGET_MS)).await;

    let roster = tokio::time::timeout(Duration::from_millis(1), request)
        .await
        .expect("aborted watcher must not hold roster readiness")
        .unwrap()
        .unwrap();
    assert!(roster.is_empty());
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 1);
    assert!(vault.watch_ready.load(Ordering::SeqCst));
    assert!(vault.polling.load(Ordering::SeqCst));
}

#[tokio::test]
async fn refused_watch_lists_once_then_polls_without_reopening() {
    let resolver = Arc::new(FakeResolver::new(CredentialErrorClass::Unclassified, false));
    let vault = VaultClient::new(resolver.clone(), Arc::new(ZeroClock), false, 0);
    tokio::time::timeout(Duration::from_millis(100), vault.watch_rosters())
        .await
        .expect("refused watch must not be reopened");
    assert_eq!(resolver.watch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 1);
    assert!(!vault.watch_healthy.load(Ordering::SeqCst));
    assert!(vault.polling.load(Ordering::SeqCst));

    vault.refresh_rosters(true).await.unwrap();
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 2);
    assert_eq!(resolver.watch_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unknown_watch_method_falls_back_to_polling() {
    let resolver = Arc::new(FakeResolver::new(CredentialErrorClass::Unclassified, false));
    let vault = VaultClient::new(resolver.clone(), Arc::new(ZeroClock), false, 0);
    vault.watch_rosters().await;
    assert_eq!(resolver.watch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 1);
    assert!(!vault.watch_healthy.load(Ordering::SeqCst));
    assert!(vault.polling.load(Ordering::SeqCst));
}

#[tokio::test]
async fn watch_fallback_preserves_list_scoped_not_found() {
    let resolver = Arc::new(FakeResolver::new(
        CredentialErrorClass::CredentialAbsent,
        true,
    ));
    let vault = VaultClient::new(resolver.clone(), Arc::new(ZeroClock), false, 0);
    vault.watch_rosters().await;
    assert_eq!(resolver.watch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(resolver.list_calls.load(Ordering::SeqCst), 1);
    assert_eq!(vault.roster().await.unwrap_err(), CredentialError::NotFound);
}
