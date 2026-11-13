use super::*;
use std::time::{Duration, Instant};

/// Capabilities are fetched in the background, so account questions never wait for
/// a describe response. Failed lookups retry only on later account questions, never
/// periodically while the relay is idle.
#[derive(Default)]
pub(super) struct Advertisement {
    pub(super) known: Option<BTreeSet<String>>,
    pub(super) attempted: Option<Instant>,
    pub(super) fetching: Option<tokio::task::AbortHandle>,
    warned: BTreeSet<String>,
}

impl Advertisement {
    pub(super) fn reset(&mut self) {
        self.known = None;
        self.attempted = None;
        if let Some(task) = self.fetching.take() {
            task.abort();
        }
    }
}

impl Drop for Advertisement {
    fn drop(&mut self) {
        if let Some(task) = self.fetching.take() {
            task.abort();
        }
    }
}

pub(super) fn read(live: &Live, module: &str, now: Instant) -> Option<BTreeSet<String>> {
    let mut cached = live.cached.lock().unwrap_or_else(|p| p.into_inner());
    if cached.provider.as_deref() != Some(module) {
        return None;
    }
    let snapshot = cached.advertisement.known.clone();
    if snapshot.is_some()
        || cached.advertisement.fetching.is_some()
        || cached
            .advertisement
            .attempted
            .is_some_and(|last| now.saturating_duration_since(last) < Duration::from_secs(30))
    {
        return snapshot;
    }
    let connection = cached.connection.clone()?;
    let identity = live.identity.clone()?;
    let module = module.to_owned();
    let module_id = live.module_id;
    let shared = live.cached.clone();
    cached.advertisement.attempted = Some(now);
    let task = tokio::spawn(async move {
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let bytes = connection
                .call(
                    RouteTarget::ManagementSurface {
                        module_id: module.clone(),
                    },
                    BindIdentity::new(module_id, "account-routing"),
                    json!({"method":"role.describe","params":{}})
                        .to_string()
                        .into_bytes(),
                    CallOptions {
                        consumer_identity: Some(identity),
                        timeout: Duration::from_secs(5),
                        ..CallOptions::default()
                    },
                )
                .await
                .map_err(|_| ())?;
            decode(&bytes).ok_or(())
        })
        .await
        .ok()
        .and_then(Result::ok);
        let mut cached = shared.lock().unwrap_or_else(|p| p.into_inner());
        if cached.provider.as_deref() != Some(&module)
            || !cached
                .connection
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &connection))
        {
            return;
        }
        let advertisement = &mut cached.advertisement;
        advertisement.fetching = None;
        if let Some(names) = result {
            tracing::info!(target: "routing", module, capabilities = ?names, "routing capabilities learned");
            advertisement.known = Some(names);
        } else if advertisement.warned.insert(module.clone()) {
            tracing::warn!(target: "routing", module, "routing capabilities could not be read; optional groups remain unknown");
        }
    });
    cached.advertisement.fetching = Some(task.abort_handle());
    snapshot
}

pub(super) fn decode(bytes: &[u8]) -> Option<BTreeSet<String>> {
    let envelope: Value = serde_json::from_slice(bytes).ok()?;
    if envelope.as_object()?.len() != 1 {
        return None;
    }
    let describe: cortexkit_role_routing::describe::RoleDescribe =
        serde_json::from_value(envelope.get("result")?.clone()).ok()?;
    if describe.role != "routing" || describe.version != 1 {
        return None;
    }
    Some(describe.capabilities.into_iter().collect())
}
