use super::*;
use std::time::{Duration, Instant};

/// What routing's `role.describe` says it supports. `attempted` spaces failed reads,
/// `fetching` prevents duplicate in-flight reads and cancels obsolete ones, and
/// `warned` limits failure logs to one per module identity. `changed` wakes hinted
/// questions when a read finishes or its routing identity becomes obsolete.
pub(super) struct Advertisement {
    pub(super) known: Option<BTreeSet<String>>,
    current: bool,
    module: Option<String>,
    pub(super) attempted: Option<Instant>,
    pub(super) fetching: Option<tokio::task::AbortHandle>,
    warned: BTreeSet<String>,
    changed: tokio::sync::watch::Sender<()>,
}

impl Default for Advertisement {
    fn default() -> Self {
        Self {
            known: None,
            current: false,
            module: None,
            attempted: None,
            fetching: None,
            warned: BTreeSet::new(),
            changed: tokio::sync::watch::channel(()).0,
        }
    }
}

impl Advertisement {
    #[cfg(test)]
    pub(super) fn learn(&mut self, module: &str, names: &[&str]) {
        self.module = Some(module.to_owned());
        self.known = Some(names.iter().map(|name| name.to_string()).collect());
        self.current = true;
    }

    pub(super) fn cached_for(&self, module: &str) -> Option<BTreeSet<String>> {
        (self.module.as_deref() == Some(module))
            .then(|| self.known.clone())
            .flatten()
    }

    pub(super) fn disconnect(&mut self) {
        // Keep ordinary hints, not authority to omit the spending card policy.
        self.current = false;
        if let Some(task) = self.fetching.take() {
            task.abort();
        }
        self.changed.send_replace(());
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
    read_for(live, module, now, false)
}

fn read_for(
    live: &Live,
    module: &str,
    now: Instant,
    require_current: bool,
) -> Option<BTreeSet<String>> {
    let mut cached = live.cached.lock().unwrap_or_else(|p| p.into_inner());
    if cached.provider.as_deref() != Some(module) {
        if require_current {
            return None;
        }
        return cached.advertisement.cached_for(module);
    }
    if cached.advertisement.module.as_deref() != Some(module) {
        cached.advertisement.disconnect();
        cached.advertisement.known = None;
        cached.advertisement.attempted = None;
        cached.advertisement.module = Some(module.to_owned());
    }
    let needs_answer = require_current && !cached.advertisement.current;
    let snapshot = if needs_answer {
        None
    } else {
        cached.advertisement.known.clone()
    };
    if cached.advertisement.fetching.is_some()
        || (!needs_answer
            && cached
                .advertisement
                .attempted
                .is_some_and(|last| now.saturating_duration_since(last) < Duration::from_secs(60)))
    {
        return snapshot;
    }
    let connection = cached.connection.clone()?;
    if !live.attested {
        return snapshot;
    }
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
            if advertisement.known.as_ref() != Some(&names) {
                tracing::info!(target: "routing", module, capabilities = ?names, "routing capabilities learned");
            }
            advertisement.known = Some(names);
            advertisement.current = true;
        } else if advertisement.warned.insert(module.clone()) {
            tracing::warn!(target: "routing", module, "routing capabilities could not be read; keeping the last answer, if any");
        }
        advertisement.changed.send_replace(());
    });
    cached.advertisement.fetching = Some(task.abort_handle());
    snapshot
}

pub(super) async fn wait(live: &Live, module: &str) -> Option<BTreeSet<String>> {
    wait_for(live, module, false).await
}

pub(super) async fn card_capabilities(live: &Live, module: &str) -> Option<BTreeSet<String>> {
    if let Some(names) = read_for(live, module, Instant::now(), true) {
        return Some(names);
    }
    wait_for(live, module, true).await
}

/// What the router lists on this connection. A read that is under way is waited for until `limit`
/// after its start, so one that hangs delays the questions of that time and no later ones.
pub(super) async fn listed_within(
    live: &Live,
    module: &str,
    limit: Duration,
) -> Option<BTreeSet<String>> {
    if let Some(names) = read_for(live, module, Instant::now(), true) {
        return Some(names);
    }
    let started = {
        let cached = live.cached.lock().unwrap_or_else(|p| p.into_inner());
        cached.advertisement.attempted?
    };
    let left = limit.saturating_sub(started.elapsed());
    let listed = tokio::time::timeout(left, wait_for(live, module, true)).await;
    listed.ok().flatten()
}

async fn wait_for(live: &Live, module: &str, require_current: bool) -> Option<BTreeSet<String>> {
    // Subscribe before checking the snapshot so a completion cannot be missed
    // between the state check and the await.
    let mut changed = live
        .cached
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .advertisement
        .changed
        .subscribe();
    loop {
        {
            let cached = live.cached.lock().unwrap_or_else(|p| p.into_inner());
            if cached.provider.as_deref() != Some(module) {
                return None;
            }
            if let Some(names) = cached
                .advertisement
                .known
                .as_ref()
                .filter(|_| !require_current || cached.advertisement.current)
            {
                return Some(names.clone());
            }
            cached.advertisement.fetching.as_ref()?;
        }
        changed.changed().await.ok()?;
    }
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
